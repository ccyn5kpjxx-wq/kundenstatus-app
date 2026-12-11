"""Public-facing TEST flow; explicit configuration, isolated portal DB, no live mode."""
from base64 import b64encode
from calendar import monthrange
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import time
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from flask import Blueprint, abort, current_app, has_request_context, redirect, render_template, request, session, url_for
from itsdangerous import URLSafeTimedSerializer, BadSignature
from mos_public_contract import LESSOR_ADDRESS, LEGACY_LESSOR_ADDRESS, LESSOR_NAME, init_schema as init_contract_schema
from mos_public_contract import finalize as finalize_contract, presign_quote, read as read_contract, signature_png
from mos_public_contract import signed_payload
from mos_handover import init_schema as init_handover_schema, existing as existing_handover, record as record_handover
from mos_return import (init_schema as init_return_schema, deposit_release_eligible,
                        record as record_return, record_clearance,
                        record_vehicle_readiness, record_onsite_repayment,
                        release_review_deadline)
from mos_order_receipt import init_schema as init_order_receipt_schema, enqueue as enqueue_order_receipt
from mos_contract_delivery import _single_address
import mos_site_handoff
from mietwagen_checkout import deferred_deposit_quote, deposit_authorization_opens, deposit_authorization_due
from werkstatt_kontakt import BUSINESS_ADDRESS as WORKSHOP_ADDRESS, public_workshop_contact
from mos_customer_contact import CONTACT_POLICY, validate_customer_contact, latest_birthdate
from mos_mileage import parse_quote_odometer, settlement as mileage_settlement
from uuid import uuid4
import mos_vehicle_damage as vehicle_damage
from mos_admin_records import customer_contact, archive_state, archive_booking, save_contact

from mos_booking.fleet import LISTINGS, is_trailer_quote, matches_listing_model, public_vehicle_identifier, valid_booking_fleet

BERLIN = ZoneInfo('Europe/Berlin')
WEEKLY_HANDOVER = {'timezone':'Europe/Berlin', 'weekdays':[0,1,2,3,4,5],
                   'first_hour':8, 'last_hour':20, 'step_minutes':60}
# The booking window rolls forward on every request without opening database
# rows in bulk. Explicit database closures still override these defaults.
WEEKLY_SLOT_HORIZON_MONTHS = 12
PICKUP_PAYMENT_NOTE = "Mietpreis und Kaution können bei der Abholung mit Karte oder bar bezahlt werden."


class RentalSelectionError(ValueError):
    def __init__(self, reason, message):
        super().__init__(message)
        self.reason = reason


def station_inquiry_status(hold, quote):
    if (not isinstance(quote, dict) or hold['mietvorgang_id'] is not None or quote.get('test_only') is not False
            or quote.get('payment_method', 'online') != 'online'
            or not quote.get('signed_at') or not quote.get('signed_contract_hash')):
        return None
    return {
        'pending': 'Zahlungsbestätigung ausstehend',
        'review': 'Zahlungsstatus prüfen',
        'released': 'Ohne Buchungsbestätigung beendet',
    }.get(hold['status'])


def station_inquiries(portal):
    """Signed online requests, including recently ended attempts for station callbacks."""
    cutoff = int((datetime.now(timezone.utc) - timedelta(days=7)).timestamp())
    db = portal.get_db()
    try:
        rows = db.execute("""SELECT id, status, mietvorgang_id, payload FROM miet_checkout_holds
            WHERE mietvorgang_id IS NULL AND
                (status IN ('pending', 'review') OR (status='released' AND expires_at>=?))""",
            (cutoff,)).fetchall()
    finally:
        db.close()
    inquiries = []
    for row in rows:
        try:
            payload = json.loads(row['payload'])
            quote = payload['quote']
            status = station_inquiry_status(row, quote)
            if status:
                inquiries.append({
                    'id': row['id'], 'status': status, 'signed_at': quote['signed_at'],
                    'vehicle_name': quote['vehicle_name'], 'start_slot': quote['start_slot'],
                    'end_slot': quote['end_slot'], 'customer_name': payload['customer']['name'],
                })
        except (KeyError, TypeError, ValueError):
            continue  # Older attempts can lack the signed booking snapshot.
    return sorted(inquiries, key=lambda item: item['signed_at'], reverse=True)


def weekly_handover_enabled(cfg):
    schedule=cfg.get('weekly_handover')
    if schedule is None:return False
    if schedule != WEEKLY_HANDOVER:
        raise ValueError('Übergabezeiten müssen Montag bis Samstag stündlich von 08 bis 20 Uhr in Berlin sein.')
    return True


def weekly_handover_end_date(now=None):
    """Last local booking date, twelve calendar months from Berlin's today."""
    now=now or datetime.now(timezone.utc)
    if now.tzinfo is None:raise ValueError('Zeitzone für Übergabezeiten fehlt.')
    today=now.astimezone(BERLIN).date()
    year,month=divmod(today.year*12+today.month-1+WEEKLY_SLOT_HORIZON_MONTHS,12)
    month+=1
    return today.replace(year=year,month=month,day=min(today.day,monthrange(year,month)[1]))


def weekly_handover_slots(now=None):
    """Future Berlin hours through the same local date twelve months ahead."""
    now=now or datetime.now(timezone.utc)
    if now.tzinfo is None:raise ValueError('Zeitzone für Übergabezeiten fehlt.')
    today=now.astimezone(BERLIN).date()
    end_date=weekly_handover_end_date(now)
    for offset in range((end_date-today).days+1):
        day=today+timedelta(days=offset)
        if day.weekday()==6:continue
        for hour in range(8,21):
            local=datetime(day.year,day.month,day.day,hour,tzinfo=BERLIN)
            utc=local.astimezone(timezone.utc)
            # Defensive if the business hours are changed across a DST fold.
            if utc<=now or utc.astimezone(BERLIN).replace(tzinfo=None)!=local.replace(tzinfo=None):
                continue
            yield local.isoformat()


def isolated_postgres_stripe_test(portal, cfg):
    """Allow only a fresh, explicitly named database on the dedicated local test cluster."""
    if (cfg.get('mode') != 'stripe_test' or cfg.get('test_configuration') is not True
            or cfg.get('origin') != 'http://127.0.0.1:5087'
            or not getattr(portal, 'USE_POSTGRES', False)
            or portal.app.config.get('MOS_PUBLIC_STRIPE_LIVE_KEY')):
        return False
    name = cfg.get('postgres_test_database')
    if not isinstance(name, str) or not re.fullmatch(r'mos_stripe_acceptance_[0-9a-f]{32}', name):
        return False
    try:
        db_url = urlsplit(getattr(portal, 'DATABASE_URL', ''))
        return (db_url.scheme in {'postgres', 'postgresql'}
                and db_url.hostname == '127.0.0.1' and db_url.port == 55439
                and db_url.username == 'mos_test_admin' and db_url.path == '/' + name
                and not db_url.query and not db_url.fragment)
    except ValueError:
        return False


def local_slot_to_iso(value, *, require_future=True):
    """Accept a Berlin wall-clock minute only when its UTC offset is unambiguous."""
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}T\d{2}:\d{2}',value or ''):
        raise ValueError('Bitte einen gültigen Abhol- oder Rückgabetermin eingeben.')
    try: local=datetime.strptime(value,'%Y-%m-%dT%H:%M')
    except ValueError:raise ValueError('Bitte einen gültigen Abhol- oder Rückgabetermin eingeben.') from None
    possible=[]
    for fold in (0,1):
        aware=local.replace(tzinfo=BERLIN,fold=fold)
        if aware.astimezone(timezone.utc).astimezone(BERLIN).replace(tzinfo=None)==local:
            possible.append(aware)
    if len({d.utcoffset() for d in possible})!=1:
        raise ValueError('Dieser Termin liegt in einer mehrdeutigen oder nicht vorhandenen Zeitumstellung.')
    slot=possible[0]
    if require_future and slot.astimezone(timezone.utc)<=datetime.now(timezone.utc):
        raise ValueError('Nur künftige Übergabetermine können geöffnet werden.')
    return slot.isoformat()


def init_slot_schema(db, configured_slots):
    """The portal database is authoritative; config dates seed only previously unseen rows."""
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_slots (
        slot TEXT PRIMARY KEY, active INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL, updated_at TEXT NOT NULL)''')
    now=datetime.now(timezone.utc).isoformat()
    for slot in configured_slots:
        db.execute('''INSERT INTO miet_checkout_slots (slot,active,created_at,updated_at)
            VALUES (?,1,?,?) ON CONFLICT (slot) DO NOTHING RETURNING slot''',(slot,now,now))


def listed_slots(db, active=True, weekly=False, now=None):
    rows=db.execute('SELECT slot,active FROM miet_checkout_slots').fetchall()
    now=now or datetime.now(timezone.utc)
    # Database rows override the recurring default, including active=0. No
    # automatically generated opening is persisted or revived on page load.
    available={slot:{'slot':slot,'active':1} for slot in weekly_handover_slots(now)} if weekly else {}
    available.update({r['slot']:dict(r) for r in rows})
    slots=[r for r in available.values() if datetime.fromisoformat(r['slot']).astimezone(timezone.utc)>now
           and (active is None or bool(r['active']) is active)]
    return sorted(slots,key=lambda row:datetime.fromisoformat(row['slot']).astimezone(timezone.utc))


def default_end_slot(slots, max_days):
    """Prefer one elapsed day after the first pickup, within the rental limit."""
    if not slots:return None
    start=datetime.fromisoformat(slots[0]).astimezone(timezone.utc)
    later=[]
    for slot in slots:
        end=datetime.fromisoformat(slot).astimezone(timezone.utc)
        if start<end<=start+timedelta(days=max_days):later.append((end,slot))
    later.sort()
    target=start+timedelta(days=1)
    return next((slot for end,slot in later if end>=target),later[-1][1] if later else None)


def booking_selection(values):
    """Keep only public booking fields when redisplaying a failed selection."""
    selected={key:str(values.get(key,'') or '').strip()[:40]
              for key in ('vehicle','start_date','start_time','end_date','end_time','payment_method') if key in values}
    for name in ('start','end'):
        if name+'_date' not in selected and values.get(name):
            try:
                slot=datetime.fromisoformat(values[name])
                selected[name+'_date']=slot.strftime('%Y-%m-%d')
                selected[name+'_time']=slot.strftime('%H:%M')
            except (TypeError,ValueError):pass
    return selected


def booking_slot(fields, name):
    if name + '_date' in fields or name + '_time' in fields:
        return local_slot_to_iso(fields.get(name + '_date', '') + 'T' + fields.get(name + '_time', ''),
                                 require_future=False)
    return fields.get(name)


def checked_rental_window(start,end,max_days,now):
    """Explain invalid elapsed-time windows before checking opened slots."""
    try:
        a,b=datetime.fromisoformat(start),datetime.fromisoformat(end)
        if a.tzinfo is None or b.tzinfo is None:raise ValueError
    except (TypeError,ValueError):
        raise ValueError('Bitte ein gültiges Abhol- und Rückgabedatum mit Uhrzeit wählen.') from None
    start_utc=a.astimezone(timezone.utc)
    end_utc=b.astimezone(timezone.utc)
    if start_utc<=now:
        raise ValueError('Der Abholtermin liegt bereits in der Vergangenheit. Bitte einen künftigen Termin wählen.')
    if end_utc<=start_utc:
        raise ValueError('Die Rückgabe muss nach der Abholung liegen. Bitte Datum und Uhrzeit prüfen.')
    days=math.ceil((end_utc-start_utc).total_seconds()/86400)
    if days>max_days:
        raise ValueError(f'Dein gewählter Zeitraum umfasst {days} berechnete Miettage. '
                         f'Die Online-Direktbuchung ist auf {max_days} Miettage begrenzt. '
                         'Ein Miettag umfasst 24 Stunden; ein angefangener weiterer Tag zählt mit. '
                         'Bitte einen kürzeren Zeitraum wählen oder eine längere Miete direkt bei uns anfragen.')
    return a,b,days


def slot_page_view(open_slots, weekly, closed_slots):
    """Keep a year's recurring appointments manageable in the staff view."""
    selected_day=request.args.get('day')
    if selected_day:
        try:datetime.strptime(selected_day,'%Y-%m-%d')
        except ValueError:abort(400)
    else:
        selected_day=open_slots[0]['slot'][:10] if open_slots else datetime.now(BERLIN).date().isoformat()
    return {'open_slots':[row for row in open_slots if row['slot'][:10]==selected_day],
            'closed_slots':[row for row in closed_slots if row['slot'][:10]==selected_day],
            'slot_day':selected_day,'open_slot_count':len(open_slots),
            'weekly_schedule':weekly,'slot_horizon_end':weekly_handover_end_date().isoformat()}


def selected_slots_open(db,start,end,weekly=False,now=None):
    now=now or datetime.now(timezone.utc)
    try:
        a,b=datetime.fromisoformat(start),datetime.fromisoformat(end)
        if (a.tzinfo is None or b.tzinfo is None or a.astimezone(timezone.utc)<=now
                or b.astimezone(timezone.utc)<=a.astimezone(timezone.utc)):
            return False
    except (TypeError,ValueError):return False
    overrides={row['slot']:bool(row['active']) for row in db.execute(
        'SELECT slot,active FROM miet_checkout_slots WHERE slot IN (?,?)',(start,end)).fetchall()}
    for text, slot in ((start, a), (end, b)):
        if text in overrides:
            if not overrides[text]:
                return False
            continue
        local = slot.astimezone(BERLIN)
        if (not weekly or text != local.isoformat() or local.date() > weekly_handover_end_date(now)
                or local.weekday() == 6 or not 8 <= local.hour <= 20 or local.minute or local.second or local.microsecond):
            return False
    return True


def materialize_selected_weekly_slots(db,start,end,now):
    """Persist only chosen recurring hours so payment checks can lock their rows."""
    recurring=set(weekly_handover_slots(now))
    stamp=now.isoformat()
    for slot in (start,end):
        if slot in recurring:
            db.execute('''INSERT INTO miet_checkout_slots (slot,active,created_at,updated_at)
                VALUES (?,1,?,?) ON CONFLICT (slot) DO NOTHING RETURNING slot''',
                (slot,stamp,stamp))


def website_response(response, test_url=None, live=False):
    """Only an explicitly configured test deployment adds an entry; otherwise unchanged."""
    if not test_url:
        return response
    from markupsafe import escape
    parsed = urlsplit(test_url)
    if (not parsed.hostname or parsed.username or parsed.password or
        not (parsed.scheme == 'https' or parsed.scheme == 'http' and parsed.hostname in {'localhost','127.0.0.1'})):
        raise ValueError('Testlink benötigt HTTPS oder Loopback.')
    response.direct_passthrough = False
    label='Mietwagen online buchen' if live else 'Testbuchung für Mietwagen öffnen'
    banner = ('<aside style="position:fixed;bottom:0;left:0;right:0;padding:12px;background:#fff0cf;z-index:9999;text-align:center">'
              +('' if live else '<strong>Nur Testumgebung:</strong> ')+'<a href="'+str(escape(test_url))+'">'+label+'</a></aside>')
    response.set_data(response.get_data(as_text=True).replace('</body>',banner+'</body>'))
    response.headers['Cache-Control']='no-store'
    response.headers.pop('ETag',None)
    return response


def register(portal):
    app=portal.app
    app.jinja_env.filters['mos_slot'] = lambda value: datetime.fromisoformat(value).strftime('%d.%m.%Y · %H:%M Uhr')
    app.config.setdefault('MOS_PUBLIC_BOOKING', {'enabled':False})
    config_path=os.environ.get('MOS_BOOKING_CONFIG_FILE')
    if config_path:
        app.config['MOS_PUBLIC_BOOKING']=json.loads(Path(config_path).read_text(encoding='utf-8'))
    # Secrets are read only in an explicitly configured runtime, never committed or logged.
    if config_path:
        app.config['MOS_PUBLIC_STRIPE_TEST_KEY']=os.environ.get('MOS_STRIPE_TEST_KEY','')
        app.config['MOS_PUBLIC_STRIPE_LIVE_KEY']=os.environ.get('MOS_STRIPE_LIVE_KEY','')
        app.config['MOS_PUBLIC_WEBHOOK_SECRET']=os.environ.get('MOS_STRIPE_WEBHOOK_SECRET','')
        app.config['MOS_PUBLIC_STRIPE_PUBLISHABLE_KEY']=os.environ.get('MOS_STRIPE_PUBLISHABLE_KEY','')
    prefix='/mieten' if app.config['MOS_PUBLIC_BOOKING'].get('mode')=='live' else '/mietwagen-test'
    bp=Blueprint('mos_public',__name__,url_prefix=prefix)

    def setup():
        cfg=app.config['MOS_PUBLIC_BOOKING']
        if (has_request_context() and cfg.get('mode')=='live' and cfg.get('enabled') is True
                and cfg.get('launch',{}).get('termination_review',{}).get('applies') is True
                and not app.config.get('MOS_TERMINATION_ENABLED')):
            raise ValueError('Öffentlicher Kündigungsweg muss vor Livebuchungen aktiviert sein.')
        existing=app.extensions.get('mos_public_booking')
        if existing:
            return existing
        live=cfg.get('mode')=='live'
        # No accidental production inventory edits with a test Stripe key.
        pg_test = isolated_postgres_stripe_test(portal, cfg) if portal.USE_POSTGRES else False
        if not live and not (pg_test or not portal.USE_POSTGRES and
                             str(portal.DB).endswith('.mos-public-test.sqlite3')):
            raise ValueError('Getrennte *.mos-public-test.sqlite3 Portal-Testdatenbank erforderlich.')
        if cfg.get('mode') not in {'offline','stripe_test','live'} or (not live and cfg.get('test_configuration') is not True):
            raise ValueError('Explizite Testkonfiguration erforderlich.')
        origin=urlsplit(cfg['origin'])
        if (origin.path or origin.query or origin.fragment or origin.username or origin.password or not origin.hostname
            or not (origin.scheme=='https' or origin.scheme=='http' and origin.hostname in {'127.0.0.1','localhost'})):
            raise ValueError('Ungültige Test-Origin.')
        cfg=json.loads(json.dumps(cfg))
        if not live:cfg['fleet']={k:v for k,v in cfg['fleet'].items() if k in LISTINGS}
        if not valid_booking_fleet(cfg['fleet']):
            raise ValueError('Die Buchungsflotte benötigt eindeutige, freigegebene Fahrzeugzuordnungen.')
        for slug,v in cfg['fleet'].items():
            if type(v['id']) is not int or type(v['daily_cents']) is not int or v['daily_cents']<=0:
                raise ValueError('Ungültige Test-Flotte/Preis.')
            if 'discount_after_days' in v and (type(v['discount_after_days']) is not int or v['discount_after_days']<1
                or type(v.get('discount_cents')) is not int or v['discount_cents']<=0):
                raise ValueError('Ungültiger Test-Rabatt.')
            if slug == 'eduard-4020' and (v['daily_cents'] != 7000 or 'discount_after_days' in v):
                raise ValueError('Der Eduard-Anhänger kostet 70 EUR je berechnetem Miettag, ohne Mehrtagesrabatt.')
        if (not live and not cfg['terms_version'].startswith('draft:')) or not cfg['terms_text'] or cfg.get('vat_included') is not True:
            raise ValueError('Entwurfsversion und Bruttopreise erforderlich.')
        if cfg.get('day_rule') != 'elapsed_24h_ceil' or cfg.get('deposit_cents')!=50000 or cfg.get('deductible_cents')!=100000:
            raise ValueError('Explizite Test-Zeitregel und beschlossene Beträge erforderlich.')
        if cfg.get('cancellation_policy') not in (None,'free_48h_then_10pct_rent'):
            raise ValueError('Unbekannte Stornoregel in der Buchungskonfiguration.')
        for key in ('included_km_day','extra_km_cents','max_days'):
            if type(cfg[key]) is not int or cfg[key]<1:raise ValueError('Test-Tarif unvollständig.')
        if not isinstance(cfg.get('slots'),list) or len(set(cfg['slots'])) != len(cfg['slots']):
            raise ValueError('Übergabetermine müssen eine Liste eindeutiger Zeitpunkte sein.')
        weekly_handover_enabled(cfg)
        if cfg.get('deposit_timing') not in (None,'before_pickup'):
            raise ValueError('Unbekannter Zeitpunkt für die Kautionsreservierung.')
        if cfg.get('deposit_timing')=='before_pickup' and cfg.get('deposit_method')!='card_authorization_at_booking':
            raise ValueError('Spätere Kaution benötigt eine separate Kreditkartenautorisierung.')
        if cfg.get('deposit_authorization_mode') not in (None,'extended_if_available'):
            raise ValueError('Unbekannte Gültigkeitsregel für die Kreditkartenreservierung.')
        if cfg.get('deposit_authorization_mode')=='extended_if_available' and (cfg['max_days']>28
                or cfg.get('deposit_timing')!='before_pickup'):
            raise ValueError('Längere Online-Mieten benötigen die spätere erweiterte Kreditkartenreservierung und sind auf 28 Miettage begrenzt.')
        if cfg.get('long_rental_deposit_method') not in (None,'charge_with_rent_refund_after_return'):
            raise ValueError('Unbekanntes Kautionsverfahren für längere Mieten.')
        if cfg.get('long_rental_deposit_method') and (cfg['max_days']>30
                or cfg.get('deposit_method')!='card_authorization_at_booking'
                or cfg.get('deposit_timing')!='before_pickup'
                or cfg.get('deposit_authorization_mode')):
            raise ValueError('Die kombinierte Kautionsregel benötigt bis zu 30 Miettage und die spätere Kartenreservierung für kurze Mieten.')
        for slot in cfg['slots']:
            dt=datetime.fromisoformat(slot)
            if dt.tzinfo is None or dt.astimezone(BERLIN).isoformat()!=slot:
                raise ValueError('Slots müssen eindeutige Europe/Berlin-Zeitpunkte mit Offset sein.')
        from mos_booking.gateway import OfflineGateway, StripeTestGateway
        from mietwagen_checkout import SharedCheckout
        from mos_booking.production import (StripeLiveGateway, RefundLedger, init_refund_schema,
                                            launch_errors, settlement_errors)
        if live:
            problems=launch_errors(cfg) if cfg.get('enabled') is True else settlement_errors(cfg)
            if problems:raise ValueError('Buchung noch nicht freigegeben: '+'; '.join(problems))
            if not portal.USE_POSTGRES:
                raise ValueError('Livebetrieb benötigt den autoritativen PostgreSQL-Portalbestand, keine lokale Kopie.')
            if getattr(portal,'USING_EPHEMERAL_SECRET_KEY',True) or getattr(portal,'USING_GENERATED_FLASK_SECRET_KEY',True):
                raise ValueError('Persistenter sicherer Flask-Schlüssel erforderlich.')
            app.config.update(SESSION_COOKIE_SECURE=True,SESSION_COOKIE_SAMESITE='Lax')
        if cfg['mode']=='offline':
            secret=secrets.token_urlsafe(32)
            gateway=OfflineGateway(Path(portal.DB).with_suffix('.provider.sqlite3'),cfg['origin']+prefix,secret)
        else:
            secret=app.config.get('MOS_PUBLIC_WEBHOOK_SECRET','')
            if not secret.startswith('whsec_'):raise ValueError('Test-Webhook-Secret fehlt.')
            gateway=(StripeLiveGateway(app.config.get('MOS_PUBLIC_STRIPE_LIVE_KEY',''),cfg,
                                       settlement_only=cfg.get('enabled') is False) if live else
                     StripeTestGateway(app.config.get('MOS_PUBLIC_STRIPE_TEST_KEY','')))
            if cfg.get('enabled') is True and cfg.get('deposit_method')=='card_authorization_at_booking':
                publishable=app.config.get('MOS_PUBLIC_STRIPE_PUBLISHABLE_KEY','')
                if not publishable.startswith('pk_live_' if live else 'pk_test_'):
                    raise ValueError('Passender Stripe-Schlüssel für das sichere Kartenformular fehlt.')
        service=SharedCheckout(portal,gateway,cfg['origin']+prefix+'/status')
        app.config['MOS_SHARED_CHECKOUT_ENABLED']=bool(app.config['MOS_PUBLIC_BOOKING'].get('enabled'))
        db=portal.get_db()
        try:
            init_refund_schema(db);init_contract_schema(db);init_handover_schema(db);init_return_schema(db);init_order_receipt_schema(db)
            vehicle_damage.init_schema(db)
            init_slot_schema(db,cfg['slots']);db.commit()
        finally:db.close()
        existing={'cfg':cfg,'service':service,'gateway':gateway,'secret':secret,'ledger':RefundLedger(service)}
        app.extensions['mos_public_booking']=existing
        return existing

    @bp.before_request
    def guard():
        cfg=app.config.get('MOS_PUBLIC_BOOKING',{})
        if request.endpoint in {'mos_public.admin_slot_page','mos_public.admin_slots'}:
            # Operators can configure appointments before payment/insurance launch gates pass.
            # Both views still require the portal's admin session and global POST-CSRF check.
            if request.content_length and request.content_length>65536:abort(413)
            return
        settling={'mos_public.status','mos_public.retry','mos_public.cancel','mos_public.webhook','mos_public.receipt',
                  'mos_public.deposit_access','mos_public.booking_access','mos_public.deposit_page','mos_public.retry_deposit','mos_public.simulate_deposit',
                  'mos_public.cancel_paid','mos_public.admin_bookings','mos_public.admin_action',
                  'mos_public.signed_contract_pdf','mos_public.admin_contract_pdf',
                  'mos_public.admin_handover','mos_public.admin_return','mos_public.admin_damage_pdf',
                  'mos_public.admin_return_clearance','mos_public.admin_vehicle_readiness'}
        if not cfg.get('enabled') and not (request.endpoint in settling and cfg.get('mode') in {'offline','stripe_test','live'}):
            abort(404)
        state=setup()
        if request.host != urlsplit(state['cfg']['origin']).netloc:abort(403)
        if request.content_length and request.content_length>65536:abort(413)
        if request.endpoint not in {'mos_public.webhook', 'mos_public.availability'}:
            session.setdefault('mos_public_owner',secrets.token_urlsafe(32))
        if state['cfg']['mode']=='live' and request.method=='POST' and request.endpoint in {'mos_public.preview','mos_public.checkout'}:
            # Persisted across workers; never trust an unconfigured X-Forwarded-For header.
            bucket=int(time.time()//600)
            digest=hashlib.sha256((app.secret_key+str(request.remote_addr)).encode()).hexdigest()
            key=digest+':'+str(bucket);db=portal.get_db()
            try:
                if not portal.USE_POSTGRES:db.execute('BEGIN IMMEDIATE')
                db.execute('INSERT INTO miet_checkout_limits (id,attempts) VALUES (?,0) ON CONFLICT (id) DO NOTHING',(key,))
                row=db.execute('SELECT attempts FROM miet_checkout_limits WHERE id=?'+(' FOR UPDATE' if portal.USE_POSTGRES else ''),(key,)).fetchone()
                if row['attempts']>=30:db.rollback();abort(429)
                db.execute('UPDATE miet_checkout_limits SET attempts=attempts+1 WHERE id=?',(key,));db.commit()
            finally:db.close()

    @bp.context_processor
    def mode_context():
        state=app.extensions.get('mos_public_booking',{})
        cfg=state.get('cfg') or app.config.get('MOS_PUBLIC_BOOKING',{})
        return {'live':cfg.get('mode')=='live','booking_config':cfg,
                'werkstatt_oeffentlich':public_workshop_contact()}

    @bp.after_request
    def headers(response):
        response.headers.update({'Cache-Control':'no-store','X-Robots-Tag':'noindex, nofollow',
                                 'Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff',
                                 'X-Frame-Options':'DENY'})
        if request.endpoint == 'mos_public.availability':
            response.vary.add('Origin')
            if request.headers.get('Origin') in mos_site_handoff.SITE_ORIGINS:
                response.headers['Access-Control-Allow-Origin'] = request.headers['Origin']
        if request.endpoint=='mos_public.deposit_page':
            response.headers['Content-Security-Policy']=(
                "default-src 'self'; base-uri 'self'; object-src 'none'; frame-ancestors 'none'; "
                "form-action 'self' https://hooks.stripe.com; "
                "script-src 'self' 'unsafe-inline' https://js.stripe.com; "
                "style-src 'self' 'unsafe-inline' https://js.stripe.com; "
                "font-src 'self' data:; img-src 'self' data: https://*.stripe.com; "
                "frame-src https://js.stripe.com https://hooks.stripe.com; "
                "connect-src 'self' https://api.stripe.com https://r.stripe.com https://m.stripe.network")
        return response

    @bp.errorhandler(ValueError)
    def invalid(error):
        return render_template('mos_public/error.html',message=str(error)),409

    def owner():
        return hashlib.sha256(session['mos_public_owner'].encode()).hexdigest()

    def serializer():return URLSafeTimedSerializer(app.secret_key,salt='mos-public-quote-v1')

    def quote_slots_open(q):
        db=portal.get_db()
        # A quoted recurring time has already been materialized; the database
        # row is authoritative for all subsequent payment and admin-close races.
        try:return selected_slots_open(db,q['start_slot'],q['end_slot'])
        finally:db.close()

    def closed_slot_response(hold_id,q):
        if quote_slots_open(q):return None
        try:setup()['service'].cancel_or_reconcile(hold_id,cancel=True)
        except Exception:
            app.logger.exception('MOS Kartenreservierung/Checkout nach Terminschließung muss geprüft werden')
        return render_status(hold_id,'Der Übergabetermin ist nicht mehr geöffnet. Bitte neu buchen.'),409

    def rental_inventory(db, cfg, slug, start, end, now):
        if slug not in cfg['fleet']:
            raise RentalSelectionError('unavailable', 'Bitte ein verfügbares Fahrzeug und freigegebene Termine wählen.')
        a, b, days = checked_rental_window(start, end, cfg['max_days'], now)
        if not selected_slots_open(db, start, end, weekly_handover_enabled(cfg), now):
            raise RentalSelectionError('closed', 'Für einen der gewählten Übergabetermine ist keine Abholung oder Rückgabe geöffnet. '
                                       'Bitte die angebotenen Tage und Uhrzeiten wählen.')
        fleet_entry = cfg['fleet'][slug]
        vehicle = db.execute('SELECT id,bezeichnung,kennzeichen,fin_nummer,aktiv,status,verfuegbar_ab FROM mietfahrzeuge WHERE id=?',
                             (fleet_entry['id'],)).fetchone()
        if not vehicle or not int(vehicle['aktiv'] or 0) or portal.normalize_mietfahrzeug_status(vehicle['status']) in {'bald','wartung','inaktiv'}:
            raise RentalSelectionError('unavailable', 'Das zugeordnete Fahrzeug ist nicht verfügbar.')
        if (not matches_listing_model(slug, vehicle['bezeichnung'])
                or (cfg['mode'] == 'live' and vehicle['bezeichnung'] != fleet_entry['expected_name'])):
            raise RentalSelectionError('unavailable', 'Fahrzeugzuordnung muss von der Werkstatt geprüft werden.')
        release_hint = portal.mietfahrzeug_freigabe_hinweis(vehicle, a.date())
        if release_hint:
            raise RentalSelectionError('not_released', release_hint)
        if not portal.mietfahrzeug_zeitraum_frei_db(db, vehicle['id'], a.date(), b.date()):
            raise RentalSelectionError('occupied', 'Der Zeitraum ist bereits belegt. Bitte andere Termine wählen.')
        return vehicle, days

    @bp.get('/availability')
    def availability():
        cfg = setup()['cfg']
        db = portal.get_db()
        try:
            start, end = (booking_slot(request.args, name) for name in ('start', 'end'))
            rental_inventory(db, cfg, request.args.get('vehicle'), start, end, datetime.now(timezone.utc))
        except ValueError as error:
            return {'available': False, 'reason': getattr(error, 'reason', 'invalid'), 'message': str(error)}
        finally:
            db.close()
        return {'available': True}

    def quote(slug,start,end,payment_method='online', *, materialize=True):
        state=setup();cfg=state['cfg']
        if payment_method not in ('online','onsite'):
            raise ValueError('Bitte Onlinezahlung oder Zahlung vor Ort wählen.')
        db=portal.get_db()
        try:
            if materialize and not portal.USE_POSTGRES:db.execute('BEGIN IMMEDIATE')
            now=datetime.now(timezone.utc)
            vehicle, days = rental_inventory(db, cfg, slug, start, end, now)
            previous_damage_snapshot = vehicle_damage.open_damages(db, vehicle['id'])
            f=cfg['fleet'][slug];rate=f['daily_cents']
            if days>=f.get('discount_after_days',cfg['max_days']+1):rate=f['discount_cents']
            if materialize and weekly_handover_enabled(cfg):
                materialize_selected_weekly_slots(db,start,end,now)
                if not selected_slots_open(db,start,end):
                    raise ValueError('Ein Übergabetermin ist nicht mehr freigegeben. Bitte neu buchen.')
            db.commit()
        except Exception:
            db.rollback();raise
        finally:db.close()
        onsite=payment_method=='onsite'
        long_deposit=not onsite and days>5 and cfg.get('long_rental_deposit_method')
        if onsite:
            deposit_method='pay_at_pickup'
        else:
            deposit_method=long_deposit or cfg.get('deposit_method','')
        authorization=deposit_method=='card_authorization_at_booking'
        charged=not onsite and (deposit_method=='charge_with_rent_refund_after_return'
                                or (cfg['mode'] in {'live','stripe_test'} and not authorization))
        quoted={'slug':slug,'vehicle_id':f['id'],'vehicle_name':LISTINGS[slug],
            'customer_contact_policy': CONTACT_POLICY,
            'vehicle_damage_policy': vehicle_damage.POLICY,
            'previous_damage_snapshot': previous_damage_snapshot,
            'portal_vehicle_name':vehicle['bezeichnung'],
            'vehicle_plate':public_vehicle_identifier(vehicle['kennzeichen']),
            'vehicle_vin':public_vehicle_identifier(vehicle['fin_nummer']),
            'start_slot':start,'end_slot':end,
            'slot_policy':'db_open_slots_v1',
            'days':days,'daily_cents':rate,'rental_cents':days*rate,
            'amount_cents':0 if onsite else days*rate+(50000 if charged else 0),'currency':'eur',
            'deposit_charged_cents':50000 if charged else 0,
            'deposit_authorized_cents':50000 if authorization else 0,
            'deposit_method':deposit_method,
            'checkout_deposit':charged,
            'included_km':days*cfg['included_km_day'],'extra_km_cents':cfg['extra_km_cents'],
            'deposit_cents':cfg['deposit_cents'],'deductible_cents':cfg['deductible_cents'],
            'rules_version':cfg['terms_version'],'terms_text':cfg['terms_text'],'owner_hash':owner(),
            'test_only':cfg['mode']!='live','vat_included':True,
            'lessor_name':LESSOR_NAME,'lessor_address':LESSOR_ADDRESS,
            'lessor_email':cfg.get('merchant_email',''),'lessor_phone':cfg.get('merchant_phone','')}
        if slug == 'eduard-4020':
            quoted.update(vehicle_kind='trailer', mileage_policy='not_applicable',
                          included_km=None, extra_km_cents=None,
                          trailer_early_performance_required=True,
                          trailer_early_performance=False,
                          trailer_spec={'gross_weight_kg': 3000, 'bed_length_m': '4.06',
                                        'bed_width_m': '2.00', 'axles': 2, 'ramps': True})
            quoted['rules_version'] += ' + Anhängermiete v1'
            from mos_booking.trailer_terms import terms_for_trailer
            quoted['terms_text'] = terms_for_trailer(cfg['terms_text'])
        if cfg.get('cancellation_policy'):
            quoted['cancellation_policy']=cfg['cancellation_policy']
        if long_deposit:
            quoted['long_rental_deposit_policy']='paid_at_booking_v1'
        if authorization and cfg.get('deposit_timing')=='before_pickup':
            quoted['deposit_timing']='before_pickup'
            if cfg.get('deposit_authorization_mode')=='extended_if_available':
                quoted['deposit_authorization_mode']='extended_if_available'
        if onsite:
            quoted['payment_method']='onsite'
            quoted['pickup_payment_note'] = PICKUP_PAYMENT_NOTE
            quoted['rules_version']=cfg['terms_version']+' + Vor-Ort-Zahlung v4'
            quoted['terms_text'] = (
                'Zusatzvereinbarung zur Vor-Ort-Zahlung (Fassung 4)\n'
                'Für diese Buchung gelten folgende vorrangige Regelungen: Mit der Schaltfläche '
                'zur zahlungspflichtigen Bestellung gibst du eine verbindliche Bestellung ab. '
                'Wir nehmen sie mit der Buchungsbestätigung an. Online werden weder eine Zahlung '
                'noch eine Kartenautorisierung verlangt. Den vereinbarten Mietpreis und die '
                'rückzahlbare Kaution von 500 € bezahlst du bei Abholung vor der Fahrzeugübergabe. '
                f'{PICKUP_PAYMENT_NOTE} '
                'Nach ordnungsgemäßer Rückgabe wird die Kaution nach den vereinbarten Bedingungen '
                'zurückgezahlt. Diese Vereinbarung geht entgegenstehenden Regelungen zum '
                'Vertragsschluss, zur Onlinezahlung und zur Kartenreservierung vor. '
                'Im Übrigen gelten die folgenden Mietbedingungen.\n\n' + quoted['terms_text'])
        return quoted

    def owned(hold_id,deposit_access=False):
        try:h=setup()['service'].read(hold_id)
        except ValueError:abort(404)
        payload=json.loads(h['payload'])
        if payload['quote'].get('owner_hash')!=owner():
            from mos_booking_access import session_access_valid
            management=session.get('mos_booking_access',{}).get(hold_id,{})
            if session_access_valid(h,management):
                return h,payload
            access=session.get('mos_deposit_access',{}).get(hold_id,{})
            if (not deposit_access or access.get('scope')!='deposit'
                    or access.get('owner_hash')!=payload['quote'].get('owner_hash')
                    or access.get('payload_sha256')!=hashlib.sha256(h['payload'].encode()).hexdigest()
                    or access.get('expires_at',0)<=int(time.time())):
                abort(404)
        return h,payload

    @bp.route('/buchung-oeffnen',methods=['GET','POST'])
    def deposit_access():
        # The bearer token arrives in a URL fragment, then a CSRF-protected
        # POST. It never appears in a request URL, referrer, or access log.
        if request.method=='POST':
            from mos_deposit_reminder import validate_access_token
            try:access=validate_access_token(portal,request.form.get('token',''))
            except (ValueError,TypeError,KeyError):
                return render_template('mos_public/error.html',message='Dieser Kautionslink ist ungültig oder abgelaufen. Bitte die Werkstatt kontaktieren.'),404
            allowed={key:value for key,value in session.get('mos_deposit_access',{}).items()
                     if value.get('expires_at',0)>int(time.time())}
            allowed[access['hold_id']]={key:access[key] for key in ('scope','owner_hash','payload_sha256','expires_at')}
            # Keep the signed session cookie bounded even after many bookings.
            session['mos_deposit_access']=dict(list(allowed.items())[-5:])
            response=redirect(url_for('mos_public.status',hold_id=access['hold_id']),code=303)
        else:
            response=app.make_response(render_template('mos_public/access.html'))
        response.headers['Referrer-Policy']='no-referrer'
        response.headers['Cache-Control']='no-store'
        return response

    @bp.route('/buchung-verwalten',methods=['GET','POST'])
    def booking_access():
        # URL fragments never reach access logs. GET only presents a generic
        # confirmation; global CSRF protection authenticates the following POST.
        if request.method=='POST':
            from mos_booking_access import validate_access_token
            try:access=validate_access_token(portal,request.form.get('token',''))
            except (ValueError,TypeError,KeyError):
                return render_template('mos_public/error.html',message='Dieser Buchungslink ist ungültig oder abgelaufen. Bitte die Werkstatt kontaktieren.'),404
            allowed={key:value for key,value in session.get('mos_booking_access',{}).items()
                     if isinstance(value,dict) and value.get('expires_at',0)>int(time.time())}
            allowed[access['hold_id']]={key:access[key] for key in ('hold_id','scope','owner_hash','payload_sha256','expires_at')}
            session['mos_booking_access']=dict(list(allowed.items())[-5:])
            response=redirect(url_for('mos_public.status',hold_id=access['hold_id']),code=303)
        else:
            response=app.make_response(render_template('mos_public/access.html',management_access=True))
        response.headers['Referrer-Policy']='no-referrer'
        response.headers['Cache-Control']='no-store'
        return response

    def retry_existing_checkout(request_key,customer,signature_data):
        """Replayed form submissions may reuse only the original signed hold."""
        db=portal.get_db()
        try:old=db.execute('SELECT id FROM miet_checkout_holds WHERE request_key=?',(request_key,)).fetchone()
        finally:db.close()
        if not old:return None
        h,p=owned(old['id'])
        if p['customer']!=customer:
            raise ValueError('Kundendaten nach der Unterschrift geändert. Bitte neue Preisübersicht öffnen.')
        if is_trailer_quote(p['quote']) and p['quote'].get('trailer_early_performance') != (request.form.get('trailer_early_performance') == 'yes'):
            raise ValueError('Die Erklärung zum vereinbarten Mietbeginn wurde geändert. Bitte die ursprüngliche Buchung prüfen.')
        signed_payload(p)
        submitted=b64encode(signature_png(signature_data)).decode('ascii')
        if submitted!=p['quote']['signature_png_base64']:
            raise ValueError('Unterschrift nach der Reservierung geändert. Bitte neue Preisübersicht öffnen.')
        return retry(h['id'])

    def account(hold_id, *, onsite=False):
        db=portal.get_db()
        try:
            c=db.execute('SELECT * FROM miet_checkout_cancellations WHERE id=?',(hold_id,)).fetchone()
            if onsite:
                payment=db.execute('SELECT * FROM miet_checkout_onsite_payments WHERE hold_id=?',(hold_id,)).fetchone()
                repayment=db.execute('SELECT * FROM miet_checkout_onsite_repayments WHERE hold_id=?',(hold_id,)).fetchone()
                refunds,review=[],None
            else:
                refunds=db.execute('SELECT * FROM miet_checkout_refunds WHERE hold_id=? ORDER BY created_at',(hold_id,)).fetchall()
                review=db.execute('SELECT * FROM miet_checkout_review_refunds WHERE hold_id=?',(hold_id,)).fetchone()
                payment=repayment=None
            return {'cancellation':dict(c) if c else None,'refunds':[dict(r) for r in refunds],
                    'onsite_payment':dict(payment) if payment else None,
                    'onsite_repayment':dict(repayment) if repayment else None,
                    'review_refund':dict(review) if review else None}
        finally:db.close()

    @bp.get('/status/<hold_id>/bestaetigung.txt')
    def receipt(hold_id):
        h,p=owned(hold_id)
        if not h['mietvorgang_id']:abort(409)
        finalize_contract(portal,hold_id)
        q=p['quote'];cfg=setup()['cfg']
        text=('BUCHUNGSBESTÄTIGUNG' if cfg['mode']=='live' else 'TESTBESTÄTIGUNG – KEIN MIETVERTRAG')
        text+='\nReferenz: '+h['id']+'\n'+q['vehicle_name']+'\n'+q['start_slot']+' bis '+q['end_slot']
        text+='\nMieter: '+p['customer']['name']+'\nE-Mail: '+p['customer']['email']
        text+=f"\nMiete: {q.get('rental_cents',q['amount_cents'])/100:.2f} EUR inkl. MwSt."
        if q.get('payment_method') == 'onsite':
            text+='\nZahlungsart: vor Ort bei Abholung.\nBei der Onlinebuchung gezahlt: 0,00 EUR.'
            if q.get('pickup_payment_note'):
                text += '\n' + q['pickup_payment_note']
            elif q.get('cash_at_pickup') is True:
                text+='\nMietpreis und Kaution kannst du vor Ort bar bezahlen.'
            text+=f"\nRückzahlbare Kaution: {q['deposit_cents']/100:.2f} EUR."
            text+=f"\nBei Übergabe vereinbarter Gesamtbetrag: {(q['rental_cents']+q['deposit_cents'])/100:.2f} EUR."
        elif q.get('deposit_authorized_cents'):
            if deferred_deposit_quote(q):
                text+=f"\nKaution separat vor Abholung auf Kreditkarte zu reservieren, nicht abgebucht: {q['deposit_authorized_cents']/100:.2f} EUR"
            else:
                text+=f"\nKaution bei Buchung auf Kreditkarte autorisiert, nicht abgebucht: {q['deposit_authorized_cents']/100:.2f} EUR"
            text+=f"\nGezahlter Mietpreis: {q['amount_cents']/100:.2f} EUR"
        else:
            text+=f"\nKaution eingezogen: {q.get('deposit_charged_cents',0)/100:.2f} EUR\nGesamtzahlung: {q['amount_cents']/100:.2f} EUR"
            if q.get('long_rental_deposit_policy')=='paid_at_booking_v1':
                text+='\nDie bezahlte Kaution wird nach dokumentierter unbeanstandeter Rückgabe vollständig auf das ursprünglich verwendete Zahlungsmittel erstattet. Den Bearbeitungsstatus findest du im Buchungsstatus.'
        text+='\nAktuelle Abholadresse (persönliche Schlüsselübergabe): Gärtner, '+WORKSHOP_ADDRESS+'.'
        text+='\nVermieter und Vertragspartner: '+q.get('lessor_name',LESSOR_NAME)+', '+q.get('lessor_address',LEGACY_LESSOR_ADDRESS)
        if q.get('lessor_email') or q.get('lessor_phone'):
            text+='\nKontakt Vermieter: '+', '.join(filter(None,(q.get('lessor_email'),q.get('lessor_phone'))))
        text+='\nAutovermietung MOS ist nur die Bezeichnung des Angebots, keine eigene Vertragspartei.'
        text+='\nBedingungsversion: '+q['rules_version']+'\n\n'+q['terms_text']
        db=portal.get_db()
        try:contract=read_contract(db,hold_id)
        finally:db.close()
        text+='\n\nDigitale Unterschrift: '+('am '+contract['signed_at']+' UTC gespeichert.' if contract else 'noch ausstehend.')
        if account(hold_id)['cancellation']:text+='\n\nACHTUNG: Diese Buchung wurde inzwischen storniert. Abrechnung siehe Statusseite.'
        return text,200,{'Content-Type':'text/plain; charset=utf-8','Content-Disposition':'attachment; filename="MOS-Buchungsbestaetigung.txt"'}

    def deposit_state(hold_id):
        db=portal.get_db()
        try:
            row=db.execute('SELECT status FROM miet_checkout_deposit_auths WHERE hold_id=?',
                           (hold_id,)).fetchone()
            return row['status'] if row else None
        finally:db.close()

    @bp.post('/status/<hold_id>/stornieren')
    def cancel_paid(hold_id):
        h,p=owned(hold_id)
        if request.form.get('confirm')!='yes':raise ValueError('Stornierung bitte ausdrücklich bestätigen.')
        rid=setup()['ledger'].cancel(hold_id)
        if rid:
            try:setup()['ledger'].process(rid)
            except Exception:pass  # Durable queued operation remains visible to admin/customer.
        if p['quote'].get('deposit_authorized_cents'):
            try:setup()['service'].release_deposit(hold_id,'Kundenstorno')
            except Exception:app.logger.exception('MOS Kartenreservierung nach Storno noch offen')
        return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)

    @bp.get('/admin')
    @portal.admin_required
    def admin_bookings():
        selected=request.args.get('hold_id','').strip()
        if len(selected)>100:abort(400)
        archive_view=request.args.get('view')=='archive'
        db=portal.get_db()
        try:
            sql='''SELECT h.*,c.signed_at,d.status AS deposit_status,
                order_receipt.status AS order_receipt_status,
                order_receipt.enqueued_at AS order_receipt_enqueued_at,
                order_receipt.accepted_at AS order_receipt_accepted_at,
                delivery.status AS contract_delivery_status,delivery.enqueued_at AS contract_enqueued_at,
                delivery.accepted_at AS contract_accepted_at,
                handover.handed_at AS handed_at, handover.operator_name AS handover_operator,
                handover.odometer_km AS handover_odometer_km,
                rental.status AS rental_status,
                ret.returned_at AS returned_at,ret.no_objection AS return_no_objection,
                ret.odometer_km AS return_odometer_km,
                EXISTS (SELECT 1 FROM miet_checkout_invoices invoice
                    WHERE invoice.hold_id=h.id OR invoice.mietvorgang_id=h.mietvorgang_id) AS invoice_existing,
                ret.late_review_cents AS late_review_cents,
                ret.extra_km_review_cents AS extra_km_review_cents,
                clearance.cleared_at AS return_cleared_at,
                clearance.operator_name AS return_clearance_operator,
                readiness.released_at AS vehicle_released_at,
                readiness.operator_name AS vehicle_release_operator
                FROM miet_checkout_holds h
                LEFT JOIN miet_checkout_contracts c ON c.hold_id=h.id
                LEFT JOIN miet_checkout_deposit_auths d ON d.hold_id=h.id
                LEFT JOIN miet_checkout_order_receipts order_receipt ON order_receipt.hold_id=h.id
                LEFT JOIN miet_checkout_contract_delivery delivery ON delivery.hold_id=h.id
                LEFT JOIN miet_checkout_handovers handover ON handover.hold_id=h.id
                LEFT JOIN mietvorgaenge rental ON rental.id=h.mietvorgang_id
                LEFT JOIN miet_checkout_returns ret ON ret.hold_id=h.id
                LEFT JOIN miet_checkout_return_clearances clearance ON clearance.hold_id=h.id
                LEFT JOIN miet_checkout_vehicle_readiness readiness ON readiness.hold_id=h.id
                LEFT JOIN miet_checkout_booking_archives archive ON archive.hold_id=h.id
                '''
            if selected:
                holds=[dict(r) for r in db.execute(sql+' WHERE h.id=?',(selected,)).fetchall()]
            else:
                archive_filter=('archive.archived_at IS NOT NULL AND archive.restored_at IS NULL' if archive_view
                                else '(archive.hold_id IS NULL OR archive.restored_at IS NOT NULL)')
                holds=[dict(r) for r in db.execute(sql+' WHERE '+archive_filter+' ORDER BY h.expires_at DESC LIMIT 100').fetchall()]
            archive_count=db.execute('SELECT COUNT(*) AS n FROM miet_checkout_booking_archives WHERE restored_at IS NULL').fetchone()['n']
            for h in holds:
                payload=json.loads(h['payload'])
                h['customer']=customer_contact(db,h,payload)
                h['mileage']=None
                h['mileage_error']=''
                try:h['mileage']=mileage_settlement(db,h['id'],payload['quote'],h['mietvorgang_id'])
                except ValueError as exc:h['mileage_error']=str(exc)
                h['damage_context']=None
                h['damage_error']=''
                try:h['damage_context']=vehicle_damage.handover_context(db,h,payload['quote'])
                except ValueError as exc:h['damage_error']=str(exc)
                try:h['damage_document']=vehicle_damage.read_handover_damage(db,h['id'])
                except ValueError as exc:
                    h['damage_document']=None
                    h['damage_error']=str(exc)
                h['damage_form_key']=str(uuid4())
                h.update(archive_state(db,h))
                h['rental_id']=h.get('mietvorgang_id')
                h['rental_reference']='M-'+str(h['rental_id']) if h['rental_id'] else ''
            weekly=weekly_handover_enabled(app.config.get('MOS_PUBLIC_BOOKING',{}))
            open_slots=listed_slots(db,True,weekly)
            closed_slots=listed_slots(db,False)
        finally:db.close()
        for h in holds:
            payload=json.loads(h['payload'])
            h['q']=payload['quote']
            h['station_inquiry_status']=station_inquiry_status(h, h['q'])
            h['account']=account(h['id'], onsite=h['q'].get('payment_method')=='onsite')
            h['order_receipt_open_minutes']=None
            h['order_receipt_delay_seconds']=None
            if h['order_receipt_enqueued_at']:
                try:
                    queued=datetime.fromisoformat(h['order_receipt_enqueued_at'])
                    accepted=(datetime.fromisoformat(h['order_receipt_accepted_at'])
                              if h['order_receipt_status']=='sent' and h['order_receipt_accepted_at'] else None)
                    endpoint=accepted or datetime.now(timezone.utc)
                    if queued.tzinfo and endpoint.tzinfo and endpoint>=queued:
                        elapsed=int((endpoint-queued).total_seconds())
                        if accepted:
                            h['order_receipt_delay_seconds']=elapsed
                        else:
                            h['order_receipt_open_minutes']=elapsed//60
                except ValueError:
                    pass
            if h['signed_at']:
                h['signed_at']=datetime.fromisoformat(h['signed_at']).astimezone(ZoneInfo('Europe/Berlin')).strftime('%d.%m.%Y um %H:%M Uhr')
            if h['handed_at']:
                h['handed_at']=datetime.fromisoformat(h['handed_at']).astimezone(BERLIN).strftime('%d.%m.%Y um %H:%M Uhr')
            h['deposit_release_review_by']=None
            if h['returned_at']:
                returned_at=datetime.fromisoformat(h['returned_at'])
                if (h['return_no_objection'] or h['return_cleared_at']) and h['deposit_status'] not in (None,'released'):
                    h['deposit_release_review_by']=release_review_deadline(
                        (datetime.fromisoformat(h['return_cleared_at'])
                         if h['return_cleared_at'] else returned_at),
                        portal.bw_feiertage).strftime('%d.%m.%Y')
                h['returned_at']=datetime.fromisoformat(h['returned_at']).astimezone(BERLIN).strftime('%d.%m.%Y um %H:%M Uhr')
            if h['return_cleared_at']:
                h['return_cleared_at']=datetime.fromisoformat(h['return_cleared_at']).astimezone(BERLIN).strftime('%d.%m.%Y um %H:%M Uhr')
            if h['vehicle_released_at']:
                h['vehicle_released_at']=datetime.fromisoformat(h['vehicle_released_at']).astimezone(BERLIN).strftime('%d.%m.%Y um %H:%M Uhr')
            h['contract_delivery_delay_seconds']=None
            if h['contract_accepted_at'] and h['contract_enqueued_at']:
                try:
                    accepted=datetime.fromisoformat(h['contract_accepted_at'])
                    queued=datetime.fromisoformat(h['contract_enqueued_at'])
                    if accepted.tzinfo and queued.tzinfo and accepted>=queued:
                        h['contract_delivery_delay_seconds']=round((accepted-queued).total_seconds())
                except ValueError:
                    pass
        return render_template('mos_public/admin.html',holds=holds,
                               archive_view=archive_view,archive_count=archive_count,
                               request_id=secrets.token_urlsafe(24),
                               **slot_page_view(open_slots,weekly,closed_slots))

    @bp.post('/admin/<hold_id>/archiv')
    @portal.admin_required
    def admin_archive(hold_id):
        state=setup()
        h=state['service'].read(hold_id)
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            archive_booking(db,hold_id,action=request.form.get('action'),
                            operator_name=request.form.get('operator_name',''),
                            reason=request.form.get('reason',''),
                            returned_confirmed=request.form.get('returned_confirmed')=='1')
        portal.flash('Buchung wieder eingeblendet. Zurückgegebene Mieten bleiben abgeschlossen.' if request.form.get('action')=='restore'
                     else 'Buchung archiviert. Vertrags- und Zahlungsnachweise bleiben erhalten.','success')
        return redirect(url_for('mos_public.admin_bookings',view='archive' if request.form.get('action')=='archive' else None),code=303)

    @bp.post('/admin/<hold_id>/kontakt')
    @portal.admin_required
    def admin_contact(hold_id):
        state=setup()
        h=state['service'].read(hold_id)
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            save_contact(db,hold_id,telefon=request.form.get('telefon',''),
                         geburtsdatum=request.form.get('geburtsdatum',''),
                         operator_name=request.form.get('operator_name',''))
        portal.flash('Kontaktdaten und Mindestalter geprüft. Der signierte Originalvertrag bleibt unverändert.','success')
        return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id,step='handover')+'#hold-'+hold_id,code=303)

    @bp.get('/admin/termine')
    @portal.admin_required
    def admin_slot_page():
        db=portal.get_db()
        try:
            configured=app.config.get('MOS_PUBLIC_BOOKING',{}).get('slots',[])
            init_slot_schema(db,configured if isinstance(configured,list) else [])
            db.commit()
            weekly=weekly_handover_enabled(app.config.get('MOS_PUBLIC_BOOKING',{}))
            open_slots=listed_slots(db,True,weekly)
            closed_slots=listed_slots(db,False)
        finally:db.close()
        return render_template('mos_public/admin.html',holds=[],slot_only=True,
                               **slot_page_view(open_slots,weekly,closed_slots))

    @bp.post('/admin/termine')
    @portal.admin_required
    def admin_slots():
        action=request.form.get('action')
        affected=[]
        db=portal.get_db()
        try:
            configured=app.config.get('MOS_PUBLIC_BOOKING',{}).get('slots',[])
            init_slot_schema(db,configured if isinstance(configured,list) else [])
            weekly=weekly_handover_enabled(app.config.get('MOS_PUBLIC_BOOKING',{}))
            now=datetime.now(timezone.utc).isoformat()
            if action=='add':
                slot=local_slot_to_iso(request.form.get('local_slot',''))
                db.execute('''INSERT INTO miet_checkout_slots (slot,active,created_at,updated_at)
                    VALUES (?,1,?,?) ON CONFLICT (slot) DO UPDATE SET active=1,updated_at=excluded.updated_at
                    RETURNING slot''',
                    (slot,now,now))
            elif action in {'close','reopen'}:
                slot=request.form.get('slot','')
                row=db.execute('SELECT slot FROM miet_checkout_slots WHERE slot=?',(slot,)).fetchone()
                if not row and not (action=='close' and weekly and slot in set(weekly_handover_slots())):
                    raise ValueError('Übergabetermin nicht gefunden.')
                if action=='reopen' and datetime.fromisoformat(slot).astimezone(timezone.utc)<=datetime.now(timezone.utc):
                    raise ValueError('Nur künftige Übergabetermine können geöffnet werden.')
                if row:
                    db.execute('UPDATE miet_checkout_slots SET active=?,updated_at=? WHERE slot=?',
                               (1 if action=='reopen' else 0,now,slot))
                else:
                    db.execute('''INSERT INTO miet_checkout_slots (slot,active,created_at,updated_at)
                        VALUES (?,0,?,?) ON CONFLICT (slot) DO UPDATE SET active=0,updated_at=excluded.updated_at
                        RETURNING slot''',(slot,now,now))
                if action=='close':
                    rows=db.execute("SELECT id,payload FROM miet_checkout_holds WHERE status='pending'").fetchall()
                    for pending in rows:
                        q=json.loads(pending['payload'])['quote']
                        if slot in (q.get('start_slot'),q.get('end_slot')):affected.append(pending['id'])
            else:abort(400)
            db.commit()
        except Exception:
            db.rollback();raise
        finally:db.close()
        if affected:
            try:state=app.extensions.get('mos_public_booking') or setup()
            except Exception:
                state=None
                app.logger.exception('MOS Zahlungsdienst beim Schließen eines Übergabetermins nicht erreichbar')
            for hold_id in affected:
                try:
                    if state:state['service'].cancel_or_reconcile(hold_id,cancel=True)
                except Exception:
                    app.logger.exception('MOS offener Checkout nach Terminschließung muss geprüft werden')
                # A paid/uncertain provider race remains blocked for manual review;
                # already confirmed rentals are never changed by slot management.
                review_db=portal.get_db()
                try:
                    if not portal.USE_POSTGRES:review_db.execute('BEGIN IMMEDIATE')
                    suffix=' FOR UPDATE' if portal.USE_POSTGRES else ''
                    current=review_db.execute('SELECT status FROM miet_checkout_holds WHERE id=?'+suffix,
                                              (hold_id,)).fetchone()
                    if current and current['status']=='pending':
                        review_db.execute("UPDATE miet_checkout_holds SET status='review',grund='slot_closed_review' WHERE id=?",
                                          (hold_id,))
                        portal.flash('Ein offener Checkout ist wegen der Terminschließung in manueller Prüfung. Zahlungs- und Kartenstatus prüfen.','warning')
                    review_db.commit()
                except Exception:
                    review_db.rollback();raise
                finally:review_db.close()
        return redirect(url_for('mos_public.admin_slot_page',day=slot[:10]),code=303)

    @bp.get('/admin/<hold_id>/vertrag.pdf')
    @portal.admin_required
    def admin_contract_pdf(hold_id):
        return contract_pdf_response(hold_id)

    @bp.post('/admin/<hold_id>/uebergabe')
    @portal.admin_required
    def admin_handover(hold_id):
        state=setup()
        if state['cfg']['mode']!='live' or not portal.USE_POSTGRES:
            raise ValueError('Schlüsselübergabe ist ausschließlich für echte Live-Buchungen verfügbar.')
        h=state['service'].read(hold_id)
        q=json.loads(h['payload'])['quote']
        if q.get('test_only') is not False or h['status']!='confirmed':
            raise ValueError('Nur bestätigte echte MOS-Buchungen können übergeben werden.')
        db=portal.get_db()
        try:
            if existing_handover(db,hold_id):
                return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)
            from mos_withdrawal import declarations_for_hold
            if declarations_for_hold(db, h):
                raise ValueError('Ein Widerruf liegt zur Prüfung vor. Bitte diesen vor der Übergabe klären.')
            current_contact=customer_contact(db,h,json.loads(h['payload']))
        finally:db.close()
        validate_customer_contact(current_contact.get('phone'),current_contact.get('geburtsdatum'),q['start_slot'])
        odometer=parse_quote_odometer(q,request.form.get('odometer_km'),label='Übergabe')
        damage_fields = {'reviewed':request.form.get('damage_reviewed')=='yes',
                         'expected_hash':request.form.get('damage_hash',''),
                         'signature_data':request.form.get('damage_signature_data',''),
                         'handover_odometer_km':odometer,
                         'operator_name':request.form.get('operator_name','')}
        db=portal.get_db()
        try:vehicle_damage.prepare_handover_damage(db,h,q,**damage_fields)
        finally:db.close()
        attestations={name:request.form.get(name)=='yes' for name in
                      ('receipt_confirmed','license_checked','fuel_full','condition_recorded')}
        if is_trailer_quote(q):
            attestations['fuel_full'] = False  # No tank check was performed.
        if not all(value for name, value in attestations.items() if name != 'fuel_full' or not is_trailer_quote(q)):
            raise ValueError('Alle Übergabeprüfungen müssen ausdrücklich bestätigt werden.')
        from mietwagen_checkout import is_long_rental_paid_deposit, is_onsite_quote
        paid_deposit=is_long_rental_paid_deposit(q)
        payment_evidence=(state['service'].verify_charged_deposit(hold_id) if paid_deposit else None)
        intent=(None if paid_deposit or is_onsite_quote(q) else state['service'].reconcile_deposit(hold_id))
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            if declarations_for_hold(db, h):
                raise ValueError('Ein Widerruf liegt zur Prüfung vor. Bitte diesen vor der Übergabe klären.')
            damage_payload=vehicle_damage.prepare_handover_damage(db,h,q,**damage_fields)
            record_handover(db,state['service'],hold_id,intent,
                            damage_handover=damage_payload,
                            payment_evidence=payment_evidence,
                            onsite_rent_received=request.form.get('onsite_rent_received')=='yes',
                            onsite_deposit_received=request.form.get('onsite_deposit_received')=='yes',
                            onsite_receipt_ref=request.form.get('onsite_receipt_ref',''),
                            operator_name=request.form.get('operator_name',''),
                            odometer_km=odometer,protocol_ref=request.form.get('protocol_ref',''),
                            **attestations)
        portal.flash('MOS-Schlüsselübergabe mit Vertrags-, Zustell- und Kautionsprüfung dokumentiert.','success')
        return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)

    @bp.get('/admin/<hold_id>/uebergabeprotokoll.pdf')
    @portal.admin_required
    def admin_damage_pdf(hold_id):
        db=portal.get_db()
        try:document=vehicle_damage.read_handover_damage(db,hold_id)
        finally:db.close()
        if not document:abort(404)
        from flask import send_file
        from io import BytesIO
        response=send_file(BytesIO(document['pdf_bytes']),mimetype='application/pdf',
                           as_attachment=False,download_name='MOS-Uebergabeprotokoll.pdf')
        response.headers['Cache-Control']='private, no-store, max-age=0'
        response.headers['X-Robots-Tag']='noindex, nofollow'
        return response

    @bp.post('/admin/<hold_id>/rueckgabe')
    @portal.admin_required
    def admin_return(hold_id):
        state=setup()
        if state['cfg']['mode']!='live' or not portal.USE_POSTGRES:
            raise ValueError('MOS-Rückgabeprotokoll ist nur für echte Live-Buchungen verfügbar.')
        h=state['service'].read(hold_id)
        q=json.loads(h['payload'])['quote']
        if q.get('test_only') is not False or h['status']!='confirmed':
            raise ValueError('Nur bestätigte echte MOS-Buchungen können zurückgegeben werden.')
        returned_at=datetime.fromisoformat(local_slot_to_iso(
            request.form.get('returned_at',''),require_future=False))
        odometer=parse_quote_odometer(q,request.form.get('odometer_km'),label='Rückgabe')
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            record_return(db,hold_id,returned_at=returned_at,
                          operator_name=request.form.get('operator_name',''),
                          odometer_km=odometer,
                          fuel_full=False if is_trailer_quote(q) else request.form.get('fuel_full')=='yes',
                          condition_recorded=request.form.get('condition_recorded')=='yes',
                          damage_free=request.form.get('damage_free')=='yes',
                          charges_resolved=request.form.get('charges_resolved')=='yes',
                          no_objection=request.form.get('no_objection')=='yes',
                          protocol_ref=request.form.get('protocol_ref',''),
                          note=request.form.get('note',''))
        portal.flash('Tatsächliche MOS-Rückgabe mit Uhrzeit und Prüfprotokoll dokumentiert. Offene Forderungen getrennt prüfen; keine automatische Kartenbelastung.','success')
        return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)

    @bp.post('/admin/<hold_id>/rueckgabe-klaeren')
    @portal.admin_required
    def admin_return_clearance(hold_id):
        state=setup()
        if state['cfg']['mode']!='live' or not portal.USE_POSTGRES:
            raise ValueError('MOS-Rückgabeklärung ist nur für echte Live-Buchungen verfügbar.')
        h=state['service'].read(hold_id)
        q=json.loads(h['payload'])['quote']
        if q.get('test_only') is not False or h['status']!='confirmed':
            raise ValueError('Nur bestätigte echte MOS-Rückgaben können geklärt werden.')
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            record_clearance(db,hold_id,
                operator_name=request.form.get('operator_name',''),
                evidence_ref=request.form.get('evidence_ref',''),
                note=request.form.get('note',''),
                fuel_resolved=request.form.get('fuel_resolved')=='yes',
                damage_resolved=request.form.get('damage_resolved')=='yes',
                time_km_resolved=request.form.get('time_km_resolved')=='yes')
        portal.flash('Nachträgliche Klärung getrennt vom ursprünglichen Rückgabeprotokoll dokumentiert. Kaution gemäß vereinbarter Zahlungsart abwickeln.','success')
        return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)

    @bp.post('/admin/<hold_id>/fahrzeug-freigeben')
    @portal.admin_required
    def admin_vehicle_readiness(hold_id):
        state=setup()
        if state['cfg']['mode']!='live' or not portal.USE_POSTGRES:
            raise ValueError('Fahrzeug-Betriebsfreigabe ist nur für echte Live-MOS-Mieten verfügbar.')
        h=state['service'].read(hold_id)
        q=json.loads(h['payload'])['quote']
        if q.get('test_only') is not False or h['status']!='confirmed':
            raise ValueError('Nur beanstandet zurückgegebene echte MOS-Fahrzeuge können freigegeben werden.')
        with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
            record_vehicle_readiness(db,hold_id,
                operator_name=request.form.get('operator_name',''),
                evidence_ref=request.form.get('evidence_ref',''),
                note=request.form.get('note',''),
                fuel_ready=request.form.get('fuel_ready')=='yes',
                damage_ready=request.form.get('damage_ready')=='yes',
                cleaned=request.form.get('cleaned')=='yes',
                safe_to_rent=request.form.get('safe_to_rent')=='yes')
        portal.flash('Fahrzeug nach separater Werkstattprüfung wieder betrieblich freigegeben. Zahlung/Kaution bleiben unabhängig zu klären.','success')
        return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)

    @bp.post('/admin/<hold_id>')
    @portal.admin_required
    def admin_action(hold_id):
        state=setup();action=request.form.get('action');reason=request.form.get('reason','').strip()
        h=state['service'].read(hold_id)
        q=json.loads(h['payload'])['quote']
        if not reason:raise ValueError('Begründung/Prüfvermerk erforderlich.')
        from mietwagen_checkout import is_onsite_quote
        onsite=is_onsite_quote(q)
        if onsite and action not in ('cancel','credit','onsite_repayment'):
            raise ValueError('Für diese Vor-Ort-Buchung ist keine Online-Zahlungsaktion vorgesehen.')
        if action=='onsite_repayment':
            if not onsite or state['cfg']['mode']!='live' or not portal.USE_POSTGRES:
                raise ValueError('Auszahlungen nur bei echten Vor-Ort-Buchungen dokumentieren.')
            with state['service'].locked(h['mietfahrzeug_id']) as (db,_):
                record_onsite_repayment(db,hold_id,
                    confirmed=request.form.get('repaid')=='yes',
                    operator_name=request.form.get('operator_name',''),receipt_ref=reason)
            portal.flash('Auszahlung der Kaution dokumentiert.','success')
            return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)
        if action=='cancel':
            no_show=request.form.get('no_show')=='yes'
            contact_time=(datetime.fromisoformat(local_slot_to_iso(
                request.form.get('contact_attempt_at',''),require_future=False))
                if no_show else None)
            rid=state['ledger'].cancel(hold_id,admin=True,
                no_show=no_show,
                staffed_check=request.form.get('staffed_check')=='yes',
                contact_attempt=request.form.get('contact_attempt',''),
                contact_attempt_at=contact_time,
                operator_name=request.form.get('operator_name',''),
                review_note=reason)
        elif action=='credit':
            key=request.form.get('request_id','')
            if not 20<=len(key)<=100:raise ValueError('Erstattungsreferenz fehlt.')
            rid=state['ledger'].credit(hold_id,int(request.form.get('cents','')),reason,key)
        elif action=='review_full_refund':
            if request.form.get('confirm_review_refund')!='yes':
                raise ValueError('Vollerstattung des geprüften, nicht bestätigten Falls ausdrücklich bestätigen.')
            rid=state['ledger'].review_full_refund(
                hold_id,request.form.get('operator_name',''),reason)
        elif action=='deposit':
            if q.get('deposit_authorized_cents'):
                db=portal.get_db()
                try:
                    rental=(db.execute('SELECT status FROM mietvorgaenge WHERE id=?',(h['mietvorgang_id'],)).fetchone()
                            if h['mietvorgang_id'] else None)
                finally:db.close()
                if not rental or rental['status']!='zurueck':
                    raise ValueError('Kartenreservierung erst nach protokollierter Rückgabe freigeben.')
                if q.get('test_only') is False:
                    db=portal.get_db()
                    try:eligible=deposit_release_eligible(db,hold_id,h['mietvorgang_id'])
                    finally:db.close()
                    if not eligible:
                        raise ValueError('Kartenreservierung erst nach dokumentierter unbeanstandeter oder vollständig geklärter MOS-Rückgabe freigeben.')
                state['service'].release_deposit(hold_id,reason)
                return redirect(url_for('mos_public.admin_bookings'),code=303)
            rid=state['ledger'].deposit(hold_id,reason)
        elif action=='retry_refund':
            rid=request.form.get('refund_id','')
            if rid not in {r['id'] for r in account(hold_id)['refunds']}:abort(404)
        elif action=='reconcile':
            state['service'].cancel_or_reconcile(hold_id)
            return redirect(url_for('mos_public.admin_bookings'),code=303)
        else:abort(400)
        if rid is None:
            return redirect(url_for('mos_public.admin_bookings',hold_id=hold_id)+'#hold-'+hold_id,code=303)
        try:state['ledger'].process(rid)
        except Exception:
            portal.flash('Erstattungsauftrag gespeichert; Providerstatus unklar. Dieselbe Referenz erneut prüfen, keinen neuen Auftrag erzeugen.','warning')
        if action=='cancel' and q.get('deposit_authorized_cents'):
            try:state['service'].release_deposit(hold_id,reason)
            except Exception:
                portal.flash('Kartenreservierung noch offen; Providerstatus prüfen und Freigabe erneut ausführen.','warning')
        if action=='review_full_refund':
            try:state['service'].release_deposit(hold_id,'Vollerstattung einer bezahlten, nicht bestätigten Buchung')
            except Exception:
                portal.flash('Kartenreservierung noch offen oder unklar; separat mit Stripe abgleichen.','warning')
            try:state['ledger'].close_review_refund(hold_id)
            except ValueError:
                portal.flash('Prüffall bleibt gesperrt, bis Vollerstattung und Kartenfreigabe bestätigt sind.','warning')
        return redirect(url_for('mos_public.admin_bookings'),code=303)

    @bp.get('/')
    def index():
        return render_index(booking_selection(request.args))

    def render_index(selection=None,error=None,status=200):
        db=portal.get_db()
        try:
            cfg=setup()['cfg']
            slots=[row['slot'] for row in listed_slots(db,True,weekly_handover_enabled(cfg))]
        finally:db.close()
        listings = {slug: name for slug, name in LISTINGS.items() if slug in cfg['fleet']}
        if selection and selection.get('vehicle') in LISTINGS and selection['vehicle'] not in listings and not error:
            error = 'Dieses Fahrzeug ist aktuell nicht für die Onlinebuchung freigegeben.'
            status = 409
        return render_template('mos_public/index.html',listings=listings,slots=slots,
                               default_end=default_end_slot(slots,cfg['max_days']),
                               weekly_schedule=weekly_handover_enabled(cfg),max_days=cfg['max_days'],
                               selection=selection or {},error=error),status

    @app.cli.command('mos-contract-delivery')
    def deliver_contracts():
        """Send order receipts first, then frozen contracts, from an enabled live worker."""
        import click
        from mos_contract_delivery import deliver_one, pending_ids, unfinished_live_ids, unresolved_count
        from mos_order_receipt import deliver_one as deliver_order_receipt
        from mos_order_receipt import pending_ids as order_receipt_pending_ids
        from mos_order_receipt import unresolved_count as order_receipt_unresolved_count
        cfg=app.config.get('MOS_PUBLIC_BOOKING',{})
        if (cfg.get('mode')!='live' or not portal.USE_POSTGRES
                or os.environ.get('MOS_CONTRACT_EMAIL_ENABLED')!='1'):
            raise click.ClickException('MOS-Vertragsversand ist nicht für den Livebetrieb aktiviert.')
        mail_cfg=portal.get_werkstatt_smtp_config()
        if not mail_cfg.get('smtp_configured') or not (mail_cfg.get('smtp_ssl') or mail_cfg.get('smtp_tls')):
            raise click.ClickException('Verschlüsselter Werkstatt-Mailversand ist nicht eingerichtet.')
        # The same monitored worker sends due deposit links. No card is
        # authorized or charged by this background job.
        # Do not call setup(): the mail-only starter deliberately removes all
        # Stripe credentials. Initialize database tables without a gateway.
        from mietwagen_checkout import init_schema as init_checkout_schema
        from mos_booking.production import init_refund_schema
        db=portal.get_db()
        try:
            init_checkout_schema(db);init_refund_schema(db)
            init_contract_schema(db);init_order_receipt_schema(db);db.commit()
        finally:db.close()
        from mos_deposit_reminder import run_cycle as deposit_reminder_cycle
        reminders=deposit_reminder_cycle(portal,mail_cfg,live=True,enabled=True)
        errors=0
        for hold_id in order_receipt_pending_ids(portal):
            try:
                result=deliver_order_receipt(portal,hold_id,mail_cfg,live=True,enabled=True)
                if result!='sent':errors+=1
            except Exception:
                errors+=1
                app.logger.exception('MOS Bestelleingangsbestätigung muss geprüft werden')
        for hold_id in unfinished_live_ids(portal,limit=100):
            try:
                if not finalize_contract(portal,hold_id):errors+=1
            except Exception:
                errors+=1
                app.logger.exception('MOS Vertrags-PDF oder Versandauftrag muss geprüft werden')
        for hold_id in pending_ids(portal):
            try:
                result=deliver_one(portal,hold_id,mail_cfg,live=True,enabled=True)
                if result!='sent':errors+=1
            except Exception:
                errors+=1
                app.logger.exception('MOS Vertragszustellung muss geprüft werden')
        from mos_operator_notice import run_cycle as deliver_operator_notices
        station_errors = deliver_operator_notices(portal, mail_cfg, cfg['origin'])
        from mos_withdrawal import run_cycle as deliver_withdrawals
        withdrawals = deliver_withdrawals(portal, mail_cfg, enabled=True)
        unresolved=unresolved_count(portal)
        unresolved_receipts=order_receipt_unresolved_count(portal)
        missing=len(unfinished_live_ids(portal))
        click.echo(f'MOS Bestelleingangsbestätigungen offen oder zu prüfen: {unresolved_receipts}; '
                   f'Stationsmeldungen zu prüfen: {station_errors}; '
                   f'Vertragszustellungen offen oder zu prüfen: {unresolved}; ohne PDF/Versandauftrag: {missing}; '
                   f'Kautionserinnerungen versandt: {reminders["sent"]}; offen oder zu prüfen: {reminders["unresolved"]}; '
                   f'Kautionserinnerungen verspätet: {reminders["overdue"]}; '
                   f'Kaution nach Abholzeit noch offen: {reminders["missing_deposit_overdue"]}; '
                   f'Widerrufsbestätigungen versandt/offen: {withdrawals["sent"]}/{withdrawals["unresolved"]}; '
                   f'Widerrufe fachlich zu prüfen: {withdrawals["pending_review"]}')
        # An outstanding deposit is monitored by mos-booking-reconcile and does not prevent further mail delivery.
        if (errors or station_errors or unresolved_receipts or unresolved or missing or reminders['errors']
                or reminders['unresolved'] or reminders['overdue']
                or withdrawals['errors'] or withdrawals['unresolved'] > withdrawals['in_progress']):
            raise click.ClickException('MOS Bestell- oder Vertragszustellung ist noch nicht abgeschlossen.')

    @app.cli.command('mos-booking-reconcile')
    def reconcile_jobs():
        """Provider-only reconciliation; no confirmation without signed Checkout event."""
        state=setup()
        from mos_return import queue_qualified_charged_deposit_refunds, charged_deposit_refund_status
        charged_refund_queue=queue_qualified_charged_deposit_refunds(portal,state['ledger'])
        db=portal.get_db()
        try:
            holds=[r['id'] for r in db.execute("SELECT id FROM miet_checkout_holds WHERE status='pending'").fetchall()]
            refunds=[r['id'] for r in db.execute("SELECT id FROM miet_checkout_refunds WHERE status IN ('queued','submitted')").fetchall()]
        finally:db.close()
        errors=charged_refund_queue['errors']+int(charged_refund_queue['capped'])
        for hid in holds:
            try:state['service'].cancel_or_reconcile(hid)
            except Exception:errors+=1
        db=portal.get_db()
        try:
            release_ids=[r['id'] for r in db.execute('''SELECT h.id FROM miet_checkout_holds h
                JOIN miet_checkout_cancellations c ON c.id=h.id
                JOIN miet_checkout_deposit_auths d ON d.hold_id=h.id
                WHERE d.status!='released' ''').fetchall()]
            active_ids=[r['id'] for r in db.execute('''SELECT h.id FROM miet_checkout_holds h
                JOIN miet_checkout_deposit_auths d ON d.hold_id=h.id
                WHERE ((h.status='confirmed' AND d.status!='released')
                    OR (h.status='pending' AND h.session_id IS NOT NULL))
                AND NOT EXISTS (SELECT 1 FROM miet_checkout_cancellations c WHERE c.id=h.id)''').fetchall()]
        finally:db.close()
        for hid in release_ids:
            try:state['service'].release_deposit(hid,'Stornierung erneut abgleichen')
            except Exception:errors+=1
        for hid in active_ids:
            try:state['service'].reconcile_deposit(hid)
            except Exception:errors+=1
        for rid in refunds:
            try:state['ledger'].process(rid)
            except Exception:errors+=1
        # A provider-paid Checkout must remain unconfirmed until its signed
        # webhook arrives. Surface missing delivery to the operator instead of
        # letting a successful reconciliation run conceal the paid hold.
        db=portal.get_db()
        try:
            stale_before=int(time.time())-300
            pending_sessions=[dict(r) for r in db.execute('''SELECT id,session_id FROM miet_checkout_holds
                WHERE status='pending' AND session_id IS NOT NULL AND mietvorgang_id IS NULL''').fetchall()]
            uncertain_checkouts=db.execute('''SELECT COUNT(*) AS n FROM miet_checkout_holds h
                JOIN miet_checkout_creation_attempts a ON a.hold_id=h.id
                WHERE h.status='pending' AND h.session_id IS NULL AND a.created_at<=?''',
                (stale_before,)).fetchone()['n']
            unresolved_deposits=db.execute('''SELECT COUNT(*) AS n FROM miet_checkout_deposit_auths
                WHERE status IN ('releasing','review') OR (status='creating' AND created_at<=?)''',
                (stale_before,)).fetchone()['n']
            review_count=db.execute("SELECT COUNT(*) AS n FROM miet_checkout_holds WHERE status='review'").fetchone()['n']
            failed_refunds=db.execute("SELECT COUNT(*) AS n FROM miet_checkout_refunds WHERE status='failed'").fetchone()['n']
            uncleared_returns=[dict(r) for r in db.execute('''SELECT ret.returned_at,clearance.cleared_at
                FROM miet_checkout_returns ret
                JOIN miet_checkout_deposit_auths d ON d.hold_id=ret.hold_id
                LEFT JOIN miet_checkout_return_clearances clearance ON clearance.hold_id=ret.hold_id
                WHERE (ret.no_objection=1 OR clearance.hold_id IS NOT NULL)
                  AND d.status!='released' ''').fetchall()]
        finally:db.close()
        clear_return_overdue=sum(
            datetime.now(timezone.utc)>release_review_deadline(
                datetime.fromisoformat(row['cleared_at'] or row['returned_at']),portal.bw_feiertage)
            for row in uncleared_returns)
        from mos_deposit_reminder import missing_deposit_overdue
        try:deferred_deposit_overdue=missing_deposit_overdue(portal)
        except Exception:
            errors+=1
            deferred_deposit_overdue=0
        try:charged_refunds=charged_deposit_refund_status(portal)
        except Exception:
            errors+=1
            charged_refunds={'pending':0,'failed':0,'overdue':0,'errors':1}
        paid_without_webhook=0
        for pending in pending_sessions:
            try:
                h=state['service'].read(pending['id'])
                if h['status']!='pending' or h['session_id']!=pending['session_id'] or h['mietvorgang_id']:
                    continue
                session=state['gateway'].retrieve(pending['session_id'])
                state['service'].validate(h,session)
                if session.get('status')=='complete' and session.get('payment_status')=='paid':
                    current=state['service'].read(h['id'])
                    if current['status']=='pending' and current['session_id']==pending['session_id'] and not current['mietvorgang_id']:
                        paid_without_webhook+=1
            except Exception:errors+=1
        # A verified paid provider session merits a neutral receipt even when
        # the signed webhook is delayed. This never accepts the rental; the
        # existing paid-without-webhook alarm remains active.
        receipt_queued=0
        if state['gateway'].livemode:
            db=portal.get_db()
            try:
                missing_receipts=[dict(r) for r in db.execute('''SELECT h.id,h.session_id
                    FROM miet_checkout_holds h
                    LEFT JOIN miet_checkout_order_receipts receipt ON receipt.hold_id=h.id
                    WHERE h.session_id IS NOT NULL AND receipt.hold_id IS NULL
                      AND h.status IN ('pending','review','confirmed')
                    ORDER BY h.expires_at LIMIT 100''').fetchall()]
            finally:db.close()
            for candidate in missing_receipts:
                try:
                    h=state['service'].read(candidate['id'])
                    if (h['session_id']!=candidate['session_id'] or
                            json.loads(h['payload'])['quote'].get('test_only') is not False):
                        continue
                    session=state['gateway'].retrieve(candidate['session_id'])
                    state['service'].validate(h,session)
                    if session.get('status')!='complete' or session.get('payment_status')!='paid':
                        continue
                    with state['service'].locked(h['mietfahrzeug_id']) as (locked_db,_):
                        current=dict(locked_db.execute('SELECT * FROM miet_checkout_holds WHERE id=?',
                                                       (h['id'],)).fetchone())
                        state['service'].validate(current,session)
                        if enqueue_order_receipt(locked_db,current,session):
                            receipt_queued+=1
                except Exception:
                    errors+=1
                    app.logger.exception('MOS bezahlte Bestellung ohne Eingangsbestätigung muss geprüft werden')
            if len(missing_receipts)==100:
                errors+=1  # Continue in another run; a capped scan is not all clear.
        import click
        from mos_withdrawal import (unresolved_count as withdrawal_mail_count, pending_count as withdrawal_review_count,
                                    in_progress_count as withdrawal_in_progress_count)
        withdrawal_mails = max(0, withdrawal_mail_count(portal) - withdrawal_in_progress_count(portal))
        withdrawal_reviews = withdrawal_review_count(portal)
        click.echo(f'Geprüft: {len(holds)} Reservierungen, {len(refunds)} Erstattungen, '
                   f'{len(release_ids)} Kartenfreigaben, {len(active_ids)} aktive Kartenreservierungen; '
                   f'offene Fehler: {errors}; bezahlte Checkouts ohne Webhook: {paid_without_webhook}; '
                   f'Bestelleingangsbestätigungen nach Providerabgleich neu vorgemerkt: {receipt_queued}; '
                   f'unklare Checkout-Aufträge: {uncertain_checkouts}; ungeklärte Kartenreservierungen: {unresolved_deposits}; '
                   f'Prüffälle: {review_count}; fehlgeschlagene Erstattungen: {failed_refunds}; '
                   f'Kautionsfreigaben nach internem Prüftermin: {clear_return_overdue}; '
                   f'Kaution nach Abholzeit noch offen: {deferred_deposit_overdue}; '
                   f'bezahlte Kautionsrückzahlungen vorgemerkt: {charged_refund_queue["queued"]}; '
                   f'bezahlte Kautionsrückzahlungen offen: {charged_refunds["pending"]}; '
                   f'davon fehlgeschlagen/überfällig/unklar: {charged_refunds["failed"]}/{charged_refunds["overdue"]}/{charged_refunds["errors"]}; '
                   f'Widerrufsbestätigungen offen: {withdrawal_mails}; Widerrufe zu prüfen: {withdrawal_reviews}')
        if (errors or paid_without_webhook or uncertain_checkouts or unresolved_deposits
                or review_count or failed_refunds or clear_return_overdue or deferred_deposit_overdue
                or charged_refunds['failed'] or charged_refunds['overdue'] or charged_refunds['errors']
                or withdrawal_mails or withdrawal_reviews):
            raise click.ClickException('Offene Zahlungs- oder Prüffälle; Admin-Prüfung erforderlich.')

    @bp.get('/buchen')
    def direct_booking():
        return preview()

    @bp.post('/quote')
    def preview():
        prefill={}
        direct=request.method in ('GET','HEAD')
        fields=request.args if direct else request.form
        payment_method=fields.get('payment_method','online')
        try:
            if not direct and 'handoff_nonce' in request.form:
                mos_site_handoff.consume_nonce(session,request.form.get('handoff_nonce'))
                prefill=mos_site_handoff.validated_prefill(request.form,setup()['cfg'])
                q=quote(prefill['vehicle'],prefill['start'],prefill['end'],payment_method)
            else:
                q=quote(fields.get('vehicle'),booking_slot(fields,'start'),booking_slot(fields,'end'),
                        payment_method,materialize=not direct)
        except ValueError as error:
            return render_index(booking_selection(fields),error=str(error),
                                status=400 if 'handoff_nonce' in request.form else 409)
        token=serializer().dumps({'quote':q,'nonce':secrets.token_urlsafe(20)})
        selection=booking_selection({'vehicle':q['slug'],'start':q['start_slot'],'end':q['end_slot']})
        if payment_method=='onsite':
            selection['payment_method']=payment_method
        change_url=url_for('mos_public.index',**selection)
        return render_template('mos_public/quote.html',q=q,token=token,prefill=prefill,change_url=change_url,
                               customer_birthdate_max=latest_birthdate(q['start_slot']))

    @bp.get('/start')
    def site_start():
        # Ordinary GET initializes the normal first-party session and CSRF.
        # The subsequent quote POST keeps the existing global CSRF protection.
        nonce=mos_site_handoff.issue_nonce(session)
        return render_template('mos_public/site_start.html',nonce=nonce,
                               site_origins=mos_site_handoff.SITE_ORIGINS)

    @bp.post('/checkout')
    def checkout():
        if not app.config['MOS_PUBLIC_BOOKING'].get('enabled'):abort(404)
        if request.form.get('accept')!='yes':raise ValueError('Bitte die angezeigten Mietbedingungen ausdrücklich bestätigen.')
        token=request.form.get('quote_token','')
        try:data=serializer().loads(token,max_age=900)
        except BadSignature:raise ValueError('Preisübersicht abgelaufen oder ungültig. Bitte neu prüfen.')
        q=data['quote']
        if q['owner_hash']!=owner():abort(404)
        payment_method=q.get('payment_method','online')
        if request.form.get('payment_method',payment_method)!=payment_method:
            raise ValueError('Die Zahlungsart wurde geändert. Bitte die Preisübersicht erneut öffnen.')
        state=setup();key=hashlib.sha256((owner()+token).encode()).hexdigest()
        customer={'name':request.form.get('name','').strip(),'email':request.form.get('email','').strip()}
        customer.update(validate_customer_contact(request.form.get('telefon',''),
                         request.form.get('geburtsdatum',''),q['start_slot']))
        if (not customer['name'] or len(customer['name'])>150 or len(customer['email'])>254
                or not _single_address(customer['email'])):
            raise ValueError('Bitte gültigen Namen und E-Mail angeben.')
        if request.form.get('sign_confirm')!='yes':
            raise ValueError('Bitte den Vertrag vor der Bestellung ausdrücklich unterschreiben.')
        # A repeated POST retries the same immutable hold, even though it now occupies the period.
        signature_data=request.form.get('signature_data','')
        existing=retry_existing_checkout(key,customer,signature_data)
        if existing is not None:return existing
        try:current_quote=quote(q['slug'],q['start_slot'],q['end_slot'],payment_method)
        except ValueError:
            existing=retry_existing_checkout(key,customer,signature_data)
            if existing is not None:return existing
            raise
        if current_quote!=q:
            existing=retry_existing_checkout(key,customer,signature_data)
            if existing is not None:return existing
            raise ValueError('Preis oder Regeln geändert. Bitte neue Übersicht bestätigen.')
        if is_trailer_quote(q):
            if request.form.get('trailer_early_performance') != 'yes':
                raise ValueError('Bitte den vereinbarten Mietbeginn und die Hinweise zum Widerruf ausdrücklich bestätigen.')
            q = {**q, 'trailer_early_performance': True}
        q=presign_quote(q,customer,signature_data)
        try:
            h=state['service'].reserve(key,q['vehicle_id'],datetime.fromisoformat(q['start_slot']).date().isoformat(),
                                       datetime.fromisoformat(q['end_slot']).date().isoformat(),customer,q)
        except ValueError:
            existing=retry_existing_checkout(key,customer,signature_data)
            if existing is not None:return existing
            raise
        return retry(h['id'])

    @bp.post('/status/<hold_id>/retry')
    def retry(hold_id):
        h,p=owned(hold_id)
        if h['status']!='pending':return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)
        if not app.config['MOS_PUBLIC_BOOKING'].get('enabled'):
            return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)
        closed=closed_slot_response(hold_id,p['quote'])
        if closed:return closed
        signed_payload(p)
        state=setup()
        if p['quote'].get('deposit_authorized_cents') and not deferred_deposit_quote(p['quote']):
            try:
                state['service'].prepare_deposit(hold_id)
                deposit=state['service'].reconcile_deposit(hold_id)
            except Exception:
                if deposit_state(hold_id)=='released':
                    return render_status(hold_id,'Diese Kartenreservierung wurde freigegeben. Bitte mit einer Kreditkarte und einem passenden Termin neu buchen.'),409
                app.logger.exception('MOS Kartenreservierung konnte nicht geprüft werden')
                return render_status(hold_id,'Kartenreservierung derzeit nicht erreichbar. Bitte Status erneut prüfen.'),503
            if not deposit.get('ready'):
                if deposit.get('status') in {'requires_payment_method','requires_confirmation','requires_action'}:
                    return redirect(url_for('mos_public.deposit_page',hold_id=hold_id),code=303)
                return render_status(hold_id,'Kartenreservierung nicht ausreichend gültig. Es wurde kein Mietpreis abgebucht.'),409
        closed=closed_slot_response(hold_id,p['quote'])
        if closed:return closed
        try:s=setup()['service'].create_checkout(hold_id)
        except Exception:
            return render_status(hold_id,
                'Checkout derzeit nicht erreichbar. Bitte prüfe den Status und versuche es bei offener Reservierung erneut.'),503
        return redirect(s['url'],code=303)

    @bp.post('/status/<hold_id>/kaution-neu')
    def retry_deposit(hold_id):
        h,p=owned(hold_id,deposit_access=True)
        if h['status']!='confirmed' or not deferred_deposit_quote(p['quote']):abort(404)
        signed_payload(p)
        try:setup()['service'].retry_deposit(hold_id)
        except ValueError:
            return render_status(hold_id,'Ein neuer Kartenversuch ist derzeit nicht möglich. Bitte prüfe den Status oder kontaktiere die Werkstatt. Deine bezahlte Buchung bleibt bestehen.'),409
        except Exception:
            app.logger.exception('MOS neuer Kautionsversuch konnte nicht vorbereitet werden')
            return render_status(hold_id,'Der Kartenanbieter ist derzeit nicht erreichbar. Bitte prüfe den Status erneut; deine bezahlte Buchung bleibt bestehen.'),503
        return redirect(url_for('mos_public.deposit_page',hold_id=hold_id),code=303)

    @bp.get('/status/<hold_id>/kaution')
    def deposit_page(hold_id):
        h,p=owned(hold_id,deposit_access=True)
        deferred=deferred_deposit_quote(p['quote'])
        if deferred:
            permitted=h['status']=='confirmed' and deposit_authorization_due(p['quote'])
        else:
            permitted=h['status']=='pending' and app.config['MOS_PUBLIC_BOOKING'].get('enabled')
        if not permitted or not p['quote'].get('deposit_authorized_cents'):
            return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)
        closed=closed_slot_response(hold_id,p['quote']) if not deferred else None
        if closed:return closed
        signed_payload(p)
        state=setup()
        try:
            state['service'].prepare_deposit(hold_id)
            deposit=state['service'].reconcile_deposit(hold_id)
        except Exception:
            if deposit_state(hold_id)=='released':
                message=('Diese Kartenreservierung konnte nicht verwendet werden und wurde freigegeben. Deine bezahlte Buchung bleibt bestehen. Prüfe unten, ob ein neuer Versuch mit einer anderen Kreditkarte möglich ist.' if deferred else
                         'Diese Kartenreservierung wurde freigegeben. Bitte mit einer Kreditkarte und einem passenden Termin neu buchen.')
                return render_status(hold_id,message),409
            app.logger.exception('MOS Kartenformular konnte nicht vorbereitet werden')
            return render_status(hold_id,'Kartenreservierung derzeit nicht erreichbar. Bitte Status erneut prüfen.'),503
        if deposit.get('ready'):
            return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)
        if deposit.get('status') not in {'requires_payment_method','requires_confirmation','requires_action'}:
            return render_status(hold_id,'Kartenreservierung nicht verfügbar. Bitte die Werkstatt vor Abholung kontaktieren.' if deferred else 'Kartenreservierung nicht verfügbar. Der Mietpreis wurde nicht abgebucht.'),409
        return render_template('mos_public/deposit.html',h=h,q=p['quote'],
            client_secret=deposit['client_secret'],
            publishable_key=app.config.get('MOS_PUBLIC_STRIPE_PUBLISHABLE_KEY',''),
            offline=state['cfg']['mode']=='offline')

    @bp.post('/status/<hold_id>/kaution-test')
    def simulate_deposit(hold_id):
        h,p=owned(hold_id,deposit_access=True)
        state=setup()
        deferred=deferred_deposit_quote(p['quote'])
        if (state['cfg']['mode']!='offline' or h['status']!=('confirmed' if deferred else 'pending')
                or not p['quote'].get('deposit_authorized_cents')):
            abort(404)
        closed=closed_slot_response(hold_id,p['quote']) if not deferred else None
        if closed:return closed
        signed_payload(p)
        deposit=state['service'].prepare_deposit(hold_id)
        state['gateway'].authorize_deposit_intent(deposit['id'])
        state['service'].reconcile_deposit(hold_id)
        return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)

    @bp.get('/status/<hold_id>')
    def status(hold_id):
        from werkzeug.exceptions import NotFound
        try:return render_status(hold_id)
        except NotFound:
            # Same response for an expired session, a missing hold and a hold
            # belonging to somebody else; never confirm whether an ID exists.
            return render_template('mos_public/access_unavailable.html'),404

    def render_status(hold_id,error=None):
        h,p=owned(hold_id,deposit_access=True)
        deferred=deferred_deposit_quote(p['quote'])
        onsite=p['quote'].get('payment_method') == 'onsite'
        if not onsite:
            try:setup()['service'].cancel_or_reconcile(hold_id)
            except Exception:pass
        h,_=owned(hold_id,deposit_access=True)
        deposit=None
        if p['quote'].get('deposit_authorized_cents'):
            card_state=deposit_state(hold_id)
            if card_state in {'released','releasing','review'}:
                deposit={'status':card_state,'ready':False}
            elif card_state:
                try:deposit=setup()['service'].reconcile_deposit(hold_id)
                except Exception:
                    if deposit_state(hold_id)=='released':
                        h,_=owned(hold_id,deposit_access=True)
                        deposit={'status':'released','ready':False}
                        error=error or ('Diese Kartenreservierung konnte nicht verwendet werden und wurde freigegeben. Deine bezahlte Buchung bleibt bestehen. Prüfe unten, ob ein neuer Versuch mit einer anderen Kreditkarte möglich ist.' if deferred else
                                       'Diese Kartenreservierung konnte nicht verwendet werden und wurde freigegeben. Bitte neu buchen.')
                    else:
                        app.logger.exception('MOS Kartenreservierung konnte nicht abgeglichen werden')
                        error=error or 'Kartenreservierung muss geprüft werden. Bitte Werkstatt kontaktieren.'
            # Reconciliation can freshly turn a provider-canceled intent into a
            # released local record. Present the explicit retry on this response.
            current_card_state=deposit_state(hold_id)
            if current_card_state in {'released','releasing','review'}:
                deposit={'status':current_card_state,'ready':False}
        acc=account(hold_id, onsite=onsite)
        if h['status']=='confirmed' or (onsite and acc.get('cancellation')):
            try:finalize_contract(portal,hold_id)
            except Exception:
                app.logger.exception('MOS Vertrags-PDF konnte nicht abgeschlossen werden')
                error=error or 'Die Vertragskopie wird noch erstellt. Bitte aktualisiere den Status.'
        db=portal.get_db()
        try:
            signed=read_contract(db,hold_id)
            rental=(db.execute('SELECT status,rueckgabe_datum FROM mietvorgaenge WHERE id=?',
                               (h['mietvorgang_id'],)).fetchone() if h['mietvorgang_id'] else None)
            handed_over=db.execute('SELECT hold_id FROM miet_checkout_handovers WHERE hold_id=?',(hold_id,)).fetchone()
        finally:db.close()
        deposit_action_due=(deferred and h['status']=='confirmed' and not acc.get('cancellation')
                            and rental and rental['status']=='aktiv' and not rental['rueckgabe_datum']
                            and not handed_over and deposit_authorization_due(p['quote']))
        deposit_retry_available=False
        if deposit_action_due and deposit and deposit.get('status')=='released':
            try:deposit_retry_available=setup()['service'].can_retry_deposit(hold_id)
            except Exception:app.logger.exception('MOS Kautionsfreigabe konnte nicht frisch geprüft werden')
        presigned=p['quote'].get('signature_png_base64')
        contract=None
        if presigned:
            try:contract,_,_=signed_payload(p)
            except ValueError:
                app.logger.exception('MOS Vorab-Unterschrift stimmt nicht mit der Buchung überein')
                error=error or 'Die gespeicherte Unterschrift muss von der Werkstatt geprüft werden.'
                presigned=None
        if signed and not contract:
            contract=json.loads(signed['contract_json'])
        signed_at=signed['signed_at'] if signed else p['quote'].get('signed_at')
        signed_local=(datetime.fromisoformat(signed_at).astimezone(ZoneInfo('Europe/Berlin'))
                      .strftime('%d.%m.%Y um %H:%M Uhr')) if signed_at else None
        from mos_booking_access import session_access_valid
        full_booking_access=(p['quote'].get('owner_hash')==owner()
                             or session_access_valid(h,session.get('mos_booking_access',{}).get(hold_id,{})))
        return render_template('mos_public/status.html',h=h,q=p['quote'],account=acc,error=error,deposit=deposit,
                               contract=contract,signed=signed,signed_local=signed_local,
                               presigned=presigned,
                               deposit_due=bool(deposit_action_due),
                               deposit_retry_available=deposit_retry_available,
                               handover_completed=bool(handed_over),
                               rental_returned=bool(rental and (rental['rueckgabe_datum'] or rental['status']!='aktiv')),
                               deposit_opens_local=(deposit_authorization_opens(p['quote']).astimezone(BERLIN).strftime('%d.%m.%Y um %H:%M Uhr') if deferred else None),
                               deposit_link_access=not full_booking_access)

    @bp.get('/status/<hold_id>/vertrag.pdf')
    def signed_contract_pdf(hold_id):
        owned(hold_id)
        return contract_pdf_response(hold_id)

    def contract_pdf_response(hold_id):
        db=portal.get_db()
        try:contract=read_contract(db,hold_id)
        finally:db.close()
        if not contract:abort(404)
        from base64 import b64decode
        from flask import make_response
        pdf=b64decode(contract['pdf_base64'],validate=True)
        if hashlib.sha256(pdf).hexdigest()!=contract['pdf_sha256']:abort(500)
        response=make_response(pdf)
        response.headers['Content-Type']='application/pdf'
        response.headers['Content-Disposition']=f'attachment; filename="MOS-Mietvertrag-{hold_id}.pdf"'
        return response

    @bp.post('/status/<hold_id>/cancel')
    def cancel(hold_id):
        owned(hold_id)
        try:setup()['service'].cancel_or_reconcile(hold_id,cancel=True)
        except Exception:
            raise ValueError('Providerstatus unklar; Reservierung bleibt bis zur Klärung gesperrt.')
        return redirect(url_for('mos_public.status',hold_id=hold_id),code=303)

    @bp.post('/webhook')
    def webhook():
        state=setup()
        if request.content_length and request.content_length>65536:abort(413)
        import stripe
        try:
            body=request.get_data()
            state['service'].handle_signed_event(body,request.headers.get('Stripe-Signature',''),state['secret'])
        except (ValueError,KeyError,TypeError,stripe.SignatureVerificationError):return 'Invalid test event',400
        except Exception:return 'Retry later',503
        try:
            session_id=json.loads(body)['data']['object']['id']
            db=portal.get_db()
            try:row=db.execute('SELECT id FROM miet_checkout_holds WHERE session_id=?',(session_id,)).fetchone()
            finally:db.close()
            if row:finalize_contract(portal,row['id'])
        except Exception:return 'Retry later',503
        return '',204

    @bp.route('/simulate/<sid>',methods=['GET','POST'])
    def simulate(sid):
        state=setup()
        if state['cfg']['mode']!='offline':abort(404)
        try:s=state['gateway'].retrieve(sid)
        except Exception:abort(404)
        h,p=owned(s['metadata']['hold_id'])
        if request.method=='POST':
            if s['status']=='open':state['gateway'].pay(sid)
            raw,sig=state['gateway'].signed_event(sid)
            state['service'].handle_signed_event(raw,sig,state['secret'])
            finalize_contract(portal,h['id'])
            return redirect(url_for('mos_public.status',hold_id=h['id']),code=303)
        return render_template('mos_public/simulate.html',h=h,q=p['quote'])

    app.register_blueprint(bp)

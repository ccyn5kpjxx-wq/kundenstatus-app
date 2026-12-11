"""Independent withdrawal declaration intake and durable acknowledgement outbox.

A declaration is recorded even if its contract reference cannot be matched. This
module neither decides statutory eligibility nor changes bookings or payments.
"""
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import formataddr
from hashlib import sha256
import hmac
import json
import secrets
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import click
from flask import Blueprint, abort, make_response, render_template, request, session, url_for
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from mos_contract_delivery import _single_address, _smtp_send
from werkstatt_kontakt import public_workshop_contact
from werkstatt_mail_identity import add_workshop_mail_footer

MAX_BODY = 16384
HOURLY_IP_LIMIT = 30
RECEIPT_TOKEN_SECONDS = 30 * 24 * 3600


def init_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_withdrawals (
        id TEXT PRIMARY KEY, request_key TEXT NOT NULL UNIQUE,
        customer_email TEXT NOT NULL, declaration_json TEXT NOT NULL,
        declaration_text TEXT NOT NULL, declaration_sha256 TEXT NOT NULL,
        submitted_at TEXT NOT NULL, received_at TEXT NOT NULL,
        mail_status TEXT NOT NULL, mail_attempts INTEGER NOT NULL DEFAULT 0,
        mail_attempted_at TEXT, mail_accepted_at TEXT, mail_detail TEXT NOT NULL DEFAULT '',
        next_attempt_at TEXT NOT NULL DEFAULT '',
        review_status TEXT NOT NULL DEFAULT 'open', reviewed_at TEXT,
        reviewed_by TEXT NOT NULL DEFAULT '', review_note TEXT NOT NULL DEFAULT '')''')
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_withdrawal_limits (
        bucket TEXT PRIMARY KEY, attempts INTEGER NOT NULL)''')


def _now():
    return datetime.now(timezone.utc).isoformat()


def _declaration(form):
    data = {}
    for key, maximum in (('name', 150), ('email', 254), ('contract_reference', 200)):
        value = str(form.get(key, '')).strip()
        if not value or len(value) > maximum or any(ord(char) < 32 for char in value):
            raise ValueError('Bitte Name, Vertragsbezeichnung und E-Mail-Adresse vollständig prüfen.')
        data[key] = value
    data['email'] = data['email'].lower()
    if not _single_address(data['email']):
        raise ValueError('Bitte eine gültige E-Mail-Adresse für die Eingangsbestätigung angeben.')
    return data


def _text(data, submitted_at, received_at):
    def stamp(value):
        return datetime.fromisoformat(value).astimezone(ZoneInfo('Europe/Berlin')).strftime('%d.%m.%Y %H:%M:%S Uhr (%z, Berlin)')
    return '\n'.join([
        'MOS – Widerrufserklärung',
        'Hiermit widerrufe ich den nachfolgend bezeichneten Vertrag.',
        'Bezeichnung des Vertrags oder des widerrufenen Vertragsteils: ' + data['contract_reference'],
        'Name: ' + data['name'], 'E-Mail für die Bestätigung: ' + data['email'],
        'Abgabe über die Schaltfläche „Widerruf bestätigen“: ' + stamp(submitted_at),
        'Eingang beim Vermieter: ' + stamp(received_at),
        'Vermieter: Gärtner GmbH Karosserie + Lack',
        'Diese Bestätigung dokumentiert den Eingang Ihrer Erklärung. Ihre gesetzlichen Rechte '
        'bleiben unberührt. Vertragszuordnung und Abrechnung werden gesondert geprüft.', ''])


def _limit(db, secret, ip, now):
    old = (datetime.fromisoformat(now) - timedelta(hours=48)).isoformat()[:13]
    db.execute('DELETE FROM miet_checkout_withdrawal_limits WHERE bucket<?', (old,))
    digest = hmac.new(str(secret).encode(), ('ip:' + (ip or 'unknown')).encode(), 'sha256').hexdigest()
    bucket = now[:13] + ':ip:' + digest
    db.execute('''INSERT INTO miet_checkout_withdrawal_limits (bucket,attempts)
        VALUES (?,0) ON CONFLICT (bucket) DO NOTHING RETURNING bucket''', (bucket,)).fetchone()
    updated = db.execute('''UPDATE miet_checkout_withdrawal_limits SET attempts=attempts+1
        WHERE bucket=? AND attempts<? RETURNING attempts''', (bucket, HOURLY_IP_LIMIT)).fetchone()
    if not updated:
        raise OverflowError('Zu viele Anfragen. Sie können Ihren Widerruf weiterhin per E-Mail oder Brief erklären.')


def submit(portal, data, request_key, *, ip, now=None):
    """Persist one immutable declaration, irrespective of matching or mail availability."""
    data = _declaration(data)
    if not isinstance(request_key, str) or not 20 <= len(request_key) <= 100:
        raise ValueError('Bitte das Widerrufsformular erneut öffnen.')
    now = now or _now()
    moment = datetime.fromisoformat(now)
    if moment.tzinfo is None:
        raise ValueError('Die Eingangszeit muss eine Zeitzone enthalten.')
    now = moment.astimezone(timezone.utc).isoformat()
    canonical = json.dumps(data, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    db = portal.get_db()
    try:
        if not portal.USE_POSTGRES:
            db.execute('BEGIN IMMEDIATE')
        previous = db.execute('SELECT * FROM miet_checkout_withdrawals WHERE request_key=?', (request_key,)).fetchone()
        if previous:
            if previous['declaration_json'] != canonical:
                raise ValueError('Diese Bestätigung wurde bereits mit anderen Angaben abgesendet.')
            db.rollback()
            return dict(previous), False
        _limit(db, portal.app.secret_key, ip, now)
        identifier = secrets.token_urlsafe(24)
        text = _text(data, now, now)
        inserted = db.execute('''INSERT INTO miet_checkout_withdrawals
            (id,request_key,customer_email,declaration_json,declaration_text,
             declaration_sha256,submitted_at,received_at,mail_status)
            VALUES (?,?,?,?,?,?,?,?,'queued') ON CONFLICT (request_key) DO NOTHING RETURNING id''',
            (identifier, request_key, data['email'], canonical, text, sha256(text.encode()).hexdigest(), now, now)).fetchone()
        if not inserted:
            previous = db.execute('SELECT * FROM miet_checkout_withdrawals WHERE request_key=?', (request_key,)).fetchone()
            if not previous or previous['declaration_json'] != canonical:
                raise ValueError('Diese Bestätigung wurde bereits mit anderen Angaben abgesendet.')
            db.rollback()
            return dict(previous), False
        db.commit()
        return dict(db.execute('SELECT * FROM miet_checkout_withdrawals WHERE id=?', (identifier,)).fetchone()), True
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


def _verified(row):
    if not row or sha256(row['declaration_text'].encode()).hexdigest() != row['declaration_sha256']:
        raise ValueError('Widerrufserklärung muss manuell geprüft werden.')
    data = _declaration(json.loads(row['declaration_json']))
    if data['email'] != row['customer_email'] or _text(data, row['submitted_at'], row['received_at']) != row['declaration_text']:
        raise ValueError('Widerrufserklärung muss manuell geprüft werden.')
    return data


def _message(row, cfg):
    _verified(row)
    message = EmailMessage()
    message['To'] = row['customer_email']
    message['From'] = formataddr((cfg.get('display_name', ''), cfg['from_address']))
    message['Subject'] = 'Eingang Ihrer MOS-Widerrufserklärung'
    message['Message-ID'] = ('<mos-withdrawal-' + sha256(row['id'].encode()).hexdigest()[:32]
                             + '@' + cfg['from_address'].rsplit('@', 1)[1] + '>')
    message.set_content('Wir bestätigen den Eingang Ihrer Widerrufserklärung. Inhalt, '
                        'Datum und Uhrzeit des Eingangs finden Sie nachfolgend.\n\n' + row['declaration_text'])
    add_workshop_mail_footer(message)
    return message


def deliver_one(portal, identifier, mail_cfg, *, enabled=True):
    if (not enabled or not mail_cfg.get('smtp_configured')
            or not (mail_cfg.get('smtp_ssl') or mail_cfg.get('smtp_tls'))
            or not mail_cfg.get('_smtp_password') or not _single_address(mail_cfg.get('from_address'))):
        return 'disabled'
    db = portal.get_db()
    try:
        raw = db.execute('SELECT * FROM miet_checkout_withdrawals WHERE id=?', (identifier,)).fetchone()
        row = dict(raw) if raw else None
        if not row:
            raise ValueError('Widerrufserklärung fehlt.')
        if row['mail_status'] != 'queued':
            return row['mail_status']
        if row['next_attempt_at'] and row['next_attempt_at'] > _now():
            return 'not_due'
        message = _message(row, mail_cfg)
        claimed = db.execute('''UPDATE miet_checkout_withdrawals
            SET mail_status='sending',mail_attempts=mail_attempts+1,mail_attempted_at=?
            WHERE id=? AND mail_status='queued' ''', (_now(), identifier))
        db.commit()
        if claimed.rowcount != 1:
            return 'not_due'
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    try:
        outcome = _smtp_send(message, mail_cfg)
    except Exception:
        outcome = 'uncertain'
    db = portal.get_db()
    try:
        if outcome == 'sent':
            db.execute('''UPDATE miet_checkout_withdrawals
                SET mail_status='sent',mail_accepted_at=?,mail_detail=''
                WHERE id=? AND mail_status='sending' ''', (_now(), identifier))
        elif outcome == 'not_sent':
            delay = min(3600, 60 * (2 ** min(row['mail_attempts'], 6)))
            due = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
            db.execute('''UPDATE miet_checkout_withdrawals SET mail_status='queued',next_attempt_at=?,mail_detail=?
                WHERE id=? AND mail_status='sending' ''',
                (due, 'Mailserver hat nicht angenommen; sicherer erneuter Versuch vorgesehen.', identifier))
        else:
            db.execute('''UPDATE miet_checkout_withdrawals SET mail_status='review',mail_detail=?
                WHERE id=? AND mail_status='sending' ''',
                ('SMTP-Annahme unklar' if outcome == 'uncertain' else 'SMTP hat nicht angenommen', identifier))
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return outcome


def unresolved_count(portal):
    db = portal.get_db()
    try:
        return db.execute("SELECT COUNT(*) AS n FROM miet_checkout_withdrawals WHERE mail_status!='sent'").fetchone()['n']
    finally:
        db.close()


def pending_count(portal):
    db = portal.get_db()
    try:
        return db.execute("SELECT COUNT(*) AS n FROM miet_checkout_withdrawals WHERE review_status='open'").fetchone()['n']
    finally:
        db.close()


def in_progress_count(portal):
    """Allow the short active SMTP transaction to finish before alarming."""
    threshold = (datetime.now(timezone.utc) - timedelta(seconds=120)).isoformat()
    db = portal.get_db()
    try:
        return db.execute("SELECT COUNT(*) AS n FROM miet_checkout_withdrawals WHERE mail_status='sending' AND mail_attempted_at>?", (threshold,)).fetchone()['n']
    finally:
        db.close()


def run_cycle(portal, mail_cfg, *, enabled=True):
    """Send due declarations; an ambiguous previous SMTP DATA is never repeated."""
    db = portal.get_db()
    try:
        identifiers = [row['id'] for row in db.execute("SELECT id FROM miet_checkout_withdrawals WHERE mail_status='queued' AND next_attempt_at<=? ORDER BY received_at LIMIT 100", (_now(),)).fetchall()]
    finally:
        db.close()
    sent = errors = 0
    for identifier in identifiers:
        try:
            result = deliver_one(portal, identifier, mail_cfg, enabled=enabled)
            sent += result == 'sent'
            errors += result not in ('sent', 'not_due')
        except Exception:
            errors += 1
            portal.app.logger.exception('MOS Widerrufsbestätigung muss unverzüglich geprüft werden')
    return {'sent': sent, 'errors': errors, 'unresolved': unresolved_count(portal),
            'in_progress': in_progress_count(portal), 'pending_review': pending_count(portal)}


def declarations_for_hold(db, hold):
    """Private staff signal only: exact reference and email, never proof of authority."""
    hold = dict(hold)
    payload = json.loads(hold['payload'])
    email = str(payload.get('customer', {}).get('email', '')).strip().lower()
    refs = {str(hold['id']).casefold()}
    if hold.get('mietvorgang_id'):
        refs.add(('M-' + str(hold['mietvorgang_id'])).casefold())
    rows = db.execute("SELECT * FROM miet_checkout_withdrawals WHERE lower(customer_email)=? AND review_status='open' ORDER BY received_at", (email,)).fetchall()
    return [dict(row) for row in rows if _verified(dict(row))['contract_reference'].casefold() in refs]


def register(portal, *, enabled=False, test_mode=False):
    app = portal.app
    origin_value = app.config.get('MOS_PUBLIC_BOOKING', {}).get('origin') or app.config.get('MOS_TERMINATION_ORIGIN') or ''
    origin = urlsplit(origin_value)
    if enabled and not test_mode:
        if (origin.scheme != 'https' or not origin.netloc or origin.path not in ('', '/')
                or origin.username or origin.password or origin.query or origin.fragment):
            raise ValueError('Der Widerrufsweg benötigt die vorhandene öffentliche HTTPS-Origin.')
    if enabled:
        db = portal.get_db()
        try:
            init_schema(db); db.commit()
        finally:
            db.close()
    bp = Blueprint('mos_withdrawal', __name__, url_prefix='/mieten')

    @bp.context_processor
    def contact():
        return {'werkstatt_oeffentlich': public_workshop_contact()}

    @bp.before_request
    def guard():
        if not enabled:
            abort(404)
        if not test_mode and (not request.is_secure or (not request.endpoint.startswith('mos_withdrawal.admin_')
                                                       and request.host.lower() != origin.netloc.lower())):
            abort(403)
        if request.content_length and request.content_length > MAX_BODY:
            abort(413)

    @bp.after_request
    def headers(response):
        response.headers.update({'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow',
                                 'Referrer-Policy': 'no-referrer', 'X-Content-Type-Options': 'nosniff',
                                 'X-Frame-Options': 'DENY'})
        return response

    def signer():
        return URLSafeTimedSerializer(app.secret_key, salt='mos-withdrawal-v1')

    def csrf_valid():
        return bool(session.get('csrf_token') and hmac.compare_digest(session['csrf_token'], request.form.get('csrf_token', '')))

    @bp.route('/widerrufen', methods=['GET', 'POST'])
    def form():
        if request.method == 'GET':
            session.setdefault('csrf_token', secrets.token_urlsafe(32))
            session['mos_withdrawal_form'] = secrets.token_urlsafe(32)
            return render_template('mos_withdrawal/form.html', csrf=session['csrf_token'], form_token=session['mos_withdrawal_form'], values={})
        form_token = request.form.get('form_token', '')
        if not csrf_valid() or not form_token or form_token != session.get('mos_withdrawal_form') or request.form.get('website'):
            abort(400)
        try:
            data = _declaration(request.form)
        except ValueError as exc:
            return render_template('mos_withdrawal/form.html', csrf=session['csrf_token'], form_token=form_token,
                                   error=str(exc), values=request.form), 400
        confirmation = signer().dumps({'type': 'confirm', 'data': data, 'request_key': form_token})
        return render_template('mos_withdrawal/confirm.html', data=data, csrf=session['csrf_token'], confirmation=confirmation)

    @bp.post('/widerrufen/bestaetigen')
    def confirm():
        if not csrf_valid():
            abort(400)
        try:
            signed = signer().loads(request.form.get('confirmation', ''), max_age=24 * 3600)
            key = signed['request_key']
            allowed = {session.get('mos_withdrawal_form'), *session.get('mos_withdrawal_recent', [])}
            if signed.get('type') != 'confirm' or key not in allowed:
                abort(400)
            row, fresh = submit(portal, signed['data'], key, ip=request.remote_addr)
        except (BadSignature, SignatureExpired, KeyError, TypeError):
            abort(400)
        except OverflowError as exc:
            return render_template('mos_withdrawal/form.html', csrf=session['csrf_token'], form_token=session.get('mos_withdrawal_form'), error=str(exc), values={}), 429
        except ValueError as exc:
            return render_template('mos_withdrawal/form.html', csrf=session['csrf_token'], form_token=session.get('mos_withdrawal_form'), error=str(exc), values={}), 400
        session['mos_withdrawal_recent'] = ([key] + session.get('mos_withdrawal_recent', []))[:5]
        if fresh:
            session['mos_withdrawal_form'] = secrets.token_urlsafe(32)
        try:
            cfg = app.config.get('MOS_WITHDRAWAL_TEST_MAIL', {}) if test_mode else portal.get_werkstatt_smtp_config()
            outcome = deliver_one(portal, row['id'], cfg) if fresh else row['mail_status']
        except Exception:
            app.logger.exception('MOS Widerrufsbestätigung muss unverzüglich geprüft werden')
            outcome = 'review'
        receipt_token = signer().dumps({'type': 'receipt', 'id': row['id'], 'hash': row['declaration_sha256']})
        return render_template('mos_withdrawal/received.html', row=row, mail_sent=outcome == 'sent',
                               receipt_url=url_for('mos_withdrawal.receipt', token=receipt_token)), 200 if outcome == 'sent' else 202

    @bp.get('/widerrufen/beleg/<token>')
    def receipt(token):
        try:
            identity = signer().loads(token, max_age=RECEIPT_TOKEN_SECONDS)
        except (BadSignature, SignatureExpired):
            abort(404)
        db = portal.get_db()
        try:
            raw = db.execute('SELECT * FROM miet_checkout_withdrawals WHERE id=?', (identity.get('id'),)).fetchone()
            row = dict(raw) if raw else None
        finally:
            db.close()
        if identity.get('type') != 'receipt' or not row or not hmac.compare_digest(identity.get('hash', ''), row['declaration_sha256']):
            abort(404)
        _verified(row)
        response = make_response(row['declaration_text'])
        response.headers['Content-Type'] = 'text/plain; charset=utf-8'
        response.headers['Content-Disposition'] = 'attachment; filename="MOS-Widerrufserklaerung.txt"'
        return response

    @bp.get('/admin/widerrufe')
    @portal.admin_required
    def admin_declarations():
        db = portal.get_db()
        try:
            rows = [dict(row) for row in db.execute("SELECT * FROM miet_checkout_withdrawals ORDER BY CASE WHEN review_status='open' THEN 0 ELSE 1 END,received_at DESC LIMIT 200").fetchall()]
        finally:
            db.close()
        session.setdefault('csrf_token', secrets.token_urlsafe(32))
        return render_template('mos_withdrawal/admin.html', rows=rows, unresolved=unresolved_count(portal),
                               pending=pending_count(portal), csrf=session['csrf_token'])

    @bp.post('/admin/widerrufe/<identifier>/pruefung')
    @portal.admin_required
    def admin_review(identifier):
        if not csrf_valid():
            abort(400)
        operator = str(request.form.get('operator', '')).strip()
        note = str(request.form.get('note', '')).strip()
        if (not 2 <= len(operator) <= 150 or not 5 <= len(note) <= 2000
                or any(ord(char) < 32 and char not in '\n\t' for char in operator + note)):
            abort(400)
        db = portal.get_db()
        try:
            row = db.execute('SELECT * FROM miet_checkout_withdrawals WHERE id=?', (identifier,)).fetchone()
            if not row:
                abort(404)
            _verified(dict(row))
            db.execute('''UPDATE miet_checkout_withdrawals SET review_status='reviewed',reviewed_at=?,reviewed_by=?,review_note=?
                WHERE id=? AND review_status='open' ''', (_now(), operator, note, identifier))
            db.commit()
        finally:
            db.close()
        from flask import redirect
        return redirect(url_for('mos_withdrawal.admin_declarations'), code=303)

    @app.cli.command('mos-withdrawal-check')
    def check():
        if not enabled:
            raise click.ClickException('Der Widerrufsweg ist nicht aktiviert.')
        count = unresolved_count(portal)
        click.echo(f'Offene MOS-Widerrufsbestätigungen: {count}; fachlich zu prüfen: {pending_count(portal)}')
        if count > in_progress_count(portal):
            raise click.ClickException('Widerrufsbestätigung unverzüglich prüfen.')

    app.register_blueprint(bp)
    return bp

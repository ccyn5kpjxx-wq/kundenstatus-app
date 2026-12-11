"""One explicitly requested Lexware draft per MOS rental; no finalization or mail.

Registration does no I/O. Only create() may POST a new invoice. An ambiguous
response is fenced durably and can only be followed by read-only reconciliation.
"""
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import hmac
from io import BytesIO
import json
import re
from urllib.parse import urlencode
from uuid import UUID
from zoneinfo import ZoneInfo

from flask import Blueprint, abort, flash, redirect, render_template, request, send_file, session, url_for

from mos_public_contract import signed_payload
from shop_lexware_invoices import LexwareShopInvoices, ShopLexwareError
from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy


TABLE = 'miet_checkout_invoices'
BERLIN = ZoneInfo('Europe/Berlin')


class RentalInvoiceError(ValueError):
    pass


def init_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_invoices (
        hold_id TEXT PRIMARY KEY, mietvorgang_id BIGINT NOT NULL UNIQUE,
        source_sha256 TEXT NOT NULL, invoice_json TEXT NOT NULL,
        invoice_sha256 TEXT NOT NULL, state TEXT NOT NULL,
        remote_id TEXT UNIQUE, voucher_number TEXT NOT NULL DEFAULT '',
        created_at TEXT NOT NULL, updated_at TEXT NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_invoice_mileage (
        hold_id TEXT PRIMARY KEY, settlement_json TEXT NOT NULL,
        settlement_sha256 TEXT NOT NULL, invoice_sha256 TEXT NOT NULL)''')


def _json(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _hash(value):
    return sha256(value.encode('utf-8')).hexdigest()


def _uuid(value):
    try:
        if not isinstance(value,str) or str(UUID(value))!=value:raise ValueError()
        return value
    except (ValueError,TypeError,AttributeError):
        raise RentalInvoiceError('Lexware-Belegreferenz muss geprüft werden.') from None


def _address(values):
    result={}
    for key,limit in (('name',150),('street',150),('zip',5),('city',100)):
        value=values.get(key,'')
        if (not isinstance(value,str) or not value.strip() or len(value.strip())>limit
                or any(ord(char)<32 for char in value)):
            raise RentalInvoiceError('Bitte eine vollständige Rechnungsanschrift angeben.')
        result[key]=value.strip()
    if not re.fullmatch(r'\d{5}',result['zip']) or values.get('countryCode','DE')!='DE':
        raise RentalInvoiceError('Bitte eine deutsche Rechnungsanschrift mit fünfstelliger Postleitzahl angeben.')
    return {**result,'countryCode':'DE'}


class LexwareRentalInvoices(LexwareShopInvoices):
    """Reuse the single-attempt, bounded-recovery and original-file adapter."""
    def recover(self,payload):
        """A rental reference must never be skipped because its price was edited."""
        from shop_lexware_invoices import _printed_text
        day=payload['voucherDate'][:10]
        seen,matches=set(),[]
        for page in range(10):
            query=urlencode({'voucherType':'invoice','voucherStatus':'any',
                'voucherDateFrom':day,'voucherDateTo':day,'page':page,'size':100,'sort':'createdDate,ASC'})
            rows=self._request('GET','/v1/voucherlist',query='?'+query)
            if (not isinstance(rows.get('content'),list) or len(rows['content'])>100
                    or type(rows.get('last')) is not bool
                    or type(rows.get('totalElements')) is not int or rows['totalElements']<0
                    or type(rows.get('number')) is not int or rows['number']!=page):
                raise ShopLexwareError('lexware_invoice_search_incomplete')
            for row in rows['content']:
                if not isinstance(row,dict) or row.get('voucherType')!='invoice':
                    raise ShopLexwareError('lexware_invoice_search_incomplete')
                try:candidate=_uuid(row.get('id'))
                except RentalInvoiceError:
                    raise ShopLexwareError('lexware_invoice_search_incomplete') from None
                if candidate in seen:raise ShopLexwareError('lexware_invoice_search_incomplete')
                seen.add(candidate)
                # Read every candidate: an edited amount must not hide an
                # existing MOS reference and authorize a second invoice POST.
                raw=self._request('GET','/v1/invoices/'+candidate)
                if _printed_text(raw.get('introduction') or '')==payload['introduction']:
                    self._verify(raw,candidate,payload)
                    matches.append(candidate)
            if rows['last']:
                if len(seen)!=rows['totalElements'] or len(matches)>1:
                    raise ShopLexwareError('lexware_invoice_search_ambiguous')
                return matches[0] if matches else None
        raise ShopLexwareError('lexware_invoice_search_incomplete')

    @staticmethod
    def _verify(raw,remote_id,payload,*,voucher_number=None):
        info=LexwareShopInvoices._verify(raw,remote_id,payload,voucher_number=voucher_number)
        try:
            for key in ('shippingDate','shippingEndDate'):
                actual=datetime.fromisoformat(raw['shippingConditions'][key].replace('Z','+00:00'))
                expected=datetime.fromisoformat(payload['shippingConditions'][key])
                if actual.tzinfo is None or actual!=expected:raise ValueError()
            if [row.get('description','') for row in raw['lineItems']]!=[
                    row.get('description','') for row in payload['lineItems']]:raise ValueError()
        except (ValueError,KeyError,TypeError,AttributeError):
            raise ShopLexwareError('lexware_invoice_binding_mismatch') from None
        return info


def build_invoice_payload(hold,quote,billing,*,now,mileage):
    from mos_mileage import validate_calculation
    address=_address(billing)
    try:validate_calculation(quote,mileage)
    except ValueError:
        raise RentalInvoiceError('Kilometerabrechnung muss vor der Rechnung vollständig geprüft werden.')
    start=datetime.fromisoformat(quote['start_slot']);end=datetime.fromisoformat(quote['end_slot'])
    if (now.tzinfo is None or start.tzinfo is None or end.tzinfo is None or end<=start
            or type(quote.get('rental_cents')) is not int or quote['rental_cents']<=0):
        raise RentalInvoiceError('Mietzeitraum oder vereinbarter Mietpreis muss geprüft werden.')
    issue=now.astimezone(BERLIN).replace(hour=0,minute=0,second=0,microsecond=0)
    reference=f"MOS-Miete M-{hold['mietvorgang_id']} · Buchung {hold['id']}"
    # No payment receipt or accounting settlement is asserted here. Online
    # payments and cash receipts remain independently verifiable source records.
    note=('Die rückzahlbare Kaution ist nicht Bestandteil des Rechnungsbetrags. '
          'Bereits geleistete Zahlungen sind bei der Abrechnung zu berücksichtigen; '
          'diese Rechnung ist kein zusätzlicher Zahlungsnachweis.')
    lines=[{'type':'custom','name':('Anhängermiete ' if is_trailer_quote(quote) else 'Fahrzeugmiete ')+quote['vehicle_name'],
            'description':f"Mietzeitraum {start.astimezone(BERLIN):%d.%m.%Y %H:%M} bis {end.astimezone(BERLIN):%d.%m.%Y %H:%M}",
            'quantity':1,'unitName':'Miete','unitPrice':{'currency':'EUR',
                'grossAmount':quote['rental_cents']/100,'taxRatePercentage':19},'discountPercentage':0}]
    if mileage['extra_km']:
        lines.append({'type':'custom','name':'Mehrkilometer',
            'description':f"Übergabe {mileage['handover_km']} km; Rückgabe {mileage['return_km']} km; "
                f"{mileage['driven_km']} km gefahren, {mileage['included_km']} km vereinbart inklusive.",
            'quantity':mileage['extra_km'],'unitName':'km','unitPrice':{'currency':'EUR',
                'grossAmount':mileage['extra_km_cents']/100,'taxRatePercentage':19},'discountPercentage':0})
    if sum(Decimal(str(row['unitPrice']['grossAmount']))*row['quantity'] for row in lines)*100!=mileage['total_cents']:
        raise RentalInvoiceError('Rechnungsbetrag stimmt nicht mit der Kilometerabrechnung überein.')
    return {'voucherDate':issue.isoformat(timespec='milliseconds'),'address':address,'lineItems':lines,
        'totalPrice':{'currency':'EUR'},'taxConditions':{'taxType':'gross'},
        'shippingConditions':{'shippingType':'serviceperiod',
            'shippingDate':start.isoformat(timespec='milliseconds'),'shippingEndDate':end.isoformat(timespec='milliseconds')},
        'title':'Rechnung','introduction':reference,'remark':note,
        'paymentConditions':{'paymentTermLabel':'Zahlungsstand gemäß gesonderten Zahlungsbelegen prüfen.',
                             'paymentTermDuration':0}}


class RentalInvoiceService:
    def __init__(self,portal,adapter=None,*,clock=None):
        self.p=portal;self.adapter=adapter or LexwareRentalInvoices(portal)
        self.clock=clock or (lambda:datetime.now(timezone.utc))

    @contextmanager
    def _db(self,*,write=False):
        db=self.p.get_db()
        try:
            init_schema(db);db.commit()
            if write and not self.p.USE_POSTGRES:db.execute('BEGIN IMMEDIATE')
            yield db
            if write:db.commit()
        except Exception:
            db.rollback();raise
        finally:db.close()

    def _booking(self,db,hold_id,*,lock=False):
        if lock and self.p.USE_POSTGRES:
            initial=db.execute('SELECT mietfahrzeug_id FROM miet_checkout_holds WHERE id=?',(hold_id,)).fetchone()
            if initial:
                db.execute('SELECT id FROM mietfahrzeuge WHERE id=? FOR UPDATE',(initial['mietfahrzeug_id'],)).fetchone()
        suffix=' FOR UPDATE' if lock and self.p.USE_POSTGRES else ''
        found=db.execute('SELECT * FROM miet_checkout_holds WHERE id=?'+suffix,(hold_id,)).fetchone()
        if not found:raise RentalInvoiceError('MOS-Buchung nicht gefunden.')
        hold=dict(found)
        try:
            payload=json.loads(hold['payload']);quote=payload['quote']
            validate_vehicle_policy(quote)
            contract,_,_=signed_payload(payload)
            if (quote.get('test_only') is not False or type(hold['mietvorgang_id']) is not int
                    or hold['mietvorgang_id']<=0 or type(quote.get('rental_cents')) is not int
                    or quote['rental_cents']<=0 or quote.get('currency')!='eur'
                    or quote['vehicle_id']!=hold['mietfahrzeug_id']
                    or contract['rental_cents']!=quote['rental_cents']):raise ValueError()
            rental=db.execute('SELECT mietfahrzeug_id,status FROM mietvorgaenge WHERE id=?',
                              (hold['mietvorgang_id'],)).fetchone()
            if not rental or rental['mietfahrzeug_id']!=hold['mietfahrzeug_id']:raise ValueError()
        except (ValueError,KeyError,TypeError):
            raise RentalInvoiceError('Unterschriebene Buchung, Mietpreis und Mietvorgang müssen geprüft werden.') from None
        cancelled=db.execute('SELECT id FROM miet_checkout_cancellations WHERE id=?',(hold_id,)).fetchone()
        eligible=(hold['status']=='confirmed' and rental['status'] in {'aktiv','zurueck'} and not cancelled
                  and (quote.get('payment_method')=='onsite' or bool(hold['payment_intent'])))
        return hold,quote,contract,eligible

    @staticmethod
    def _existing(db,hold):
        rows=db.execute('SELECT * FROM miet_checkout_invoices WHERE hold_id=? OR mietvorgang_id=?',
                        (hold['id'],hold['mietvorgang_id'])).fetchall()
        if not rows:return None
        if len(rows)!=1:raise RentalInvoiceError('Mehrere Rechnungszuordnungen müssen geprüft werden.')
        row=dict(rows[0])
        if (row['hold_id']!=hold['id'] or row['mietvorgang_id']!=hold['mietvorgang_id']
                or row['source_sha256']!=_hash(hold['payload'])
                or row['invoice_sha256']!=_hash(row['invoice_json'])):
            raise RentalInvoiceError('Rechnungszuordnung oder Buchungsdaten wurden geändert; bitte prüfen.')
        if row['remote_id']:_uuid(row['remote_id'])
        return row

    @staticmethod
    def _settlement(db,hold,q):
        from mos_mileage import settlement
        try:return settlement(db,hold['id'],q,hold['mietvorgang_id'])
        except ValueError as exc:raise RentalInvoiceError(str(exc)) from None

    @staticmethod
    def _stored_mileage(db,row,q):
        audit=db.execute('SELECT * FROM miet_checkout_invoice_mileage WHERE hold_id=?',(row['hold_id'],)).fetchone()
        if not audit:return None  # Existing invoices keep their original frozen amount.
        from mos_mileage import validate_calculation
        try:
            mileage=json.loads(audit['settlement_json'])
            if (audit['invoice_sha256']!=row['invoice_sha256']
                    or audit['settlement_sha256']!=_hash(audit['settlement_json'])
                    or validate_calculation(q,mileage)!=mileage):raise ValueError()
        except (ValueError,TypeError,KeyError):
            raise RentalInvoiceError('Gespeicherte Kilometerabrechnung oder Rechnungszuordnung muss geprüft werden.') from None
        return mileage

    def context(self,hold_id):
        with self._db() as db:
            hold,q,contract,eligible=self._booking(db,hold_id)
            row=self._existing(db,hold)
            from mos_withdrawal import declarations_for_hold
            pending_withdrawal = bool(declarations_for_hold(db, hold))
            if pending_withdrawal and not row: eligible=False
            mileage=None;mileage_error=None
            if row:mileage=self._stored_mileage(db,row,q)
            elif eligible:
                try:mileage=self._settlement(db,hold,q)
                except RentalInvoiceError as exc:mileage_error=str(exc)
            lock_reason=(None if eligible else 'Für stornierte, offene oder ungeklärte Buchungen keine Mietrechnung erstellen.')
            if pending_withdrawal and not row:
                lock_reason='Ein Widerruf liegt zur Prüfung vor. Bitte die Abrechnung vor dem Rechnungsentwurf klären.'
            if not row and mileage_error:lock_reason=mileage_error;eligible=False
        billing=json.loads(row['invoice_json'])['address'] if row else {'name':contract['customer_name']}
        total=(int(sum(Decimal(str(item['unitPrice']['grossAmount']))*Decimal(str(item['quantity']))
                   for item in json.loads(row['invoice_json'])['lineItems'])*100) if row else
               mileage['total_cents'] if mileage else None)
        return {'hold':hold,'quote':q,'contract':contract,'eligible':eligible,'invoice':row,
                'billing':billing,'configured':self.adapter.configured(),'mileage':mileage,
                'mileage_error':mileage_error,'lock_reason':lock_reason,'invoice_total_cents':total}

    def prepare(self,hold_id,billing):
        if not self.adapter.configured():raise RentalInvoiceError('Die Lexware-Verbindung ist nicht eingerichtet.')
        with self._db(write=True) as db:
            hold,q,_,eligible=self._booking(db,hold_id,lock=True)
            old=self._existing(db,hold)
            if old:return old  # No second POST, even if a browser changes the form.
            from mos_withdrawal import declarations_for_hold
            if declarations_for_hold(db, hold):
                raise RentalInvoiceError('Ein Widerruf liegt zur Prüfung vor. Bitte die Abrechnung vor dem Rechnungsentwurf klären.')
            if not eligible:raise RentalInvoiceError('Für stornierte, offene oder ungeklärte Buchungen keine Mietrechnung erstellen.')
            mileage=self._settlement(db,hold,q)
            payload=build_invoice_payload(hold,q,billing,now=self.clock(),mileage=mileage);frozen=_json(payload)
            stamp=self.clock().isoformat()
            db.execute('''INSERT INTO miet_checkout_invoices
                (hold_id,mietvorgang_id,source_sha256,invoice_json,invoice_sha256,state,created_at,updated_at)
                VALUES (?,?,?,?,?,'preparing',?,?) RETURNING hold_id''',
                (hold_id,hold['mietvorgang_id'],_hash(hold['payload']),frozen,_hash(frozen),stamp,stamp)).fetchone()
            audit=_json(mileage)
            db.execute('''INSERT INTO miet_checkout_invoice_mileage
                (hold_id,settlement_json,settlement_sha256,invoice_sha256)
                VALUES (?,?,?,?) RETURNING hold_id''',(hold_id,audit,_hash(audit),_hash(frozen))).fetchone()
        # This committed unique claim is the only permission to issue a POST.
        try:
            self._assert_frozen_mileage(hold_id)
            remote_id=_uuid(self.adapter.create_invoice(payload,finalize=False))
            self._link(hold_id,remote_id)
            self._inspect(hold_id,remote_id,payload)
        except Exception:
            with self._db(write=True) as db:
                db.execute("UPDATE miet_checkout_invoices SET state='unknown',updated_at=? WHERE hold_id=? AND state='preparing'",
                           (self.clock().isoformat(),hold_id))
        return self.context(hold_id)['invoice']

    def _assert_frozen_mileage(self,hold_id):
        # Audit records are immutable in normal application flows. Recheck the
        # committed source immediately before leaving the DB for provider I/O.
        with self._db(write=True) as db:
            hold,q,_,eligible=self._booking(db,hold_id,lock=True)
            from mos_withdrawal import declarations_for_hold
            if declarations_for_hold(db, hold):
                raise RentalInvoiceError('Ein Widerruf liegt vor. Bitte den Rechnungsauftrag vor einer Erstellung in Lexware prüfen.')
            row=self._existing(db,hold)
            frozen=self._stored_mileage(db,row,q)
            if not eligible or frozen is None or self._settlement(db,hold,q)!=frozen:
                raise RentalInvoiceError('Kilometer- oder Rückgabedaten wurden geändert; Rechnungsauftrag prüfen.')

    def _link(self,hold_id,remote_id):
        with self._db(write=True) as db:
            changed=db.execute('''UPDATE miet_checkout_invoices SET remote_id=?,updated_at=?
                WHERE hold_id=? AND (remote_id IS NULL OR remote_id=?)''',
                (remote_id,self.clock().isoformat(),hold_id,remote_id))
            if changed.rowcount!=1:raise RentalInvoiceError('Abweichender Lexware-Beleg; bitte prüfen.')

    def _inspect(self,hold_id,remote_id,payload):
        with self._db() as db:
            old=db.execute('SELECT voucher_number FROM miet_checkout_invoices WHERE hold_id=?',(hold_id,)).fetchone()
        info=self.adapter.inspect(remote_id,payload,voucher_number=old['voucher_number'] or None)
        state={'draft':'draft','final':'ready'}[info['state']]
        with self._db(write=True) as db:
            db.execute('''UPDATE miet_checkout_invoices SET state=?,voucher_number=?,updated_at=?
                WHERE hold_id=? AND remote_id=?''',
                (state,info['voucher_number'] if state=='ready' else '',self.clock().isoformat(),hold_id,remote_id))

    def refresh(self,hold_id):
        context=self.context(hold_id);row=context['invoice']
        if not row:raise RentalInvoiceError('Für diese Buchung wurde noch kein Rechnungsentwurf beauftragt.')
        payload=json.loads(row['invoice_json']);remote_id=row['remote_id']
        # Only reads at the provider. A missing result never authorizes another POST.
        if not remote_id:
            remote_id=self.adapter.recover(payload)
            if not remote_id:return row
            remote_id=_uuid(remote_id);self._link(hold_id,remote_id)
        try:self._inspect(hold_id,remote_id,payload)
        except ShopLexwareError:
            with self._db(write=True) as db:
                db.execute("UPDATE miet_checkout_invoices SET state='unknown',updated_at=? WHERE hold_id=?",
                           (self.clock().isoformat(),hold_id))
            raise RentalInvoiceError('Lexware-Beleg ist nicht erreichbar oder weicht von den geprüften Rechnungsdaten ab.') from None
        return self.context(hold_id)['invoice']

    def pdf(self,hold_id):
        row=self.refresh(hold_id)
        if row['state']!='ready':
            raise RentalInvoiceError('Lexware-Entwürfe haben noch kein Rechnungs-PDF. Bitte denselben Entwurf in Lexware prüfen und fertigstellen.')
        pdf=self.adapter.pdf(row['remote_id'],json.loads(row['invoice_json']),voucher_number=row['voucher_number'])
        number=re.sub(r'[^A-Za-z0-9._-]+','-',row['voucher_number']).strip('.-') or 'MOS'
        return pdf,'Rechnung-'+number+'.pdf'


def register_mos_rental_invoices(portal,*,adapter=None):
    service=RentalInvoiceService(portal,adapter)
    bp=Blueprint('mos_rental_invoice',__name__)

    def private(response):
        response.headers['Cache-Control']='private, no-store, max-age=0'
        response.headers['X-Robots-Tag']='noindex, nofollow'
        response.headers['Referrer-Policy']='no-referrer'
        return response

    def csrf():
        expected=session.get('csrf_token');given=request.form.get('csrf_token','')
        if not isinstance(expected,str) or not expected or not hmac.compare_digest(expected.encode(),given.encode()):abort(400)

    def page(hold_id,*,error=None,status=200,billing=None):
        try:context=service.context(hold_id)
        except RentalInvoiceError as exc:abort(409,description=str(exc))
        if billing is not None and not context['invoice']:context['billing']=billing
        return private(portal.app.make_response((render_template('mos_public/rental_invoice.html',
            **context,error=error,live=portal.app.config.get('MOS_PUBLIC_BOOKING',{}).get('mode')=='live'),status)))

    @bp.get('/mieten/admin/<hold_id>/rechnung')
    @portal.admin_required
    def detail(hold_id):return page(hold_id)

    @bp.post('/mieten/admin/<hold_id>/rechnung/erstellen')
    @portal.admin_required
    def create(hold_id):
        csrf();billing={key:request.form.get(key,'') for key in ('name','street','zip','city')}
        if request.form.get('reviewed')!='yes':
            return page(hold_id,error='Bitte Anschrift, Mietpreis und bereits vorhandene Rechnungen prüfen.',status=400,billing=billing)
        try:row=service.prepare(hold_id,billing)
        except (RentalInvoiceError,ShopLexwareError) as exc:
            return page(hold_id,error=str(exc) if isinstance(exc,RentalInvoiceError) else 'Lexware ist momentan nicht erreichbar.',status=400,billing=billing)
        if row['remote_id']:return private(redirect('https://app.lexware.de/permalink/invoices/edit/'+_uuid(row['remote_id']),code=303))
        flash('Ausgang der Vorbereitung unklar. Nur den bestehenden Auftrag abgleichen; keine zweite Rechnung anlegen.','warning')
        return private(redirect(url_for('.detail',hold_id=hold_id),code=303))

    @bp.post('/mieten/admin/<hold_id>/rechnung/abgleichen')
    @portal.admin_required
    def refresh(hold_id):
        csrf()
        try:service.refresh(hold_id)
        except (RentalInvoiceError,ShopLexwareError) as exc:
            flash(str(exc) if isinstance(exc,RentalInvoiceError) else 'Lexware-Abgleich momentan nicht möglich.','warning')
        return private(redirect(url_for('.detail',hold_id=hold_id),code=303))

    @bp.get('/mieten/admin/<hold_id>/rechnung/drucken')
    @portal.admin_required
    def print_invoice(hold_id):
        try:pdf,filename=service.pdf(hold_id)
        except (RentalInvoiceError,ShopLexwareError) as exc:
            flash(str(exc) if isinstance(exc,RentalInvoiceError) else 'Das Original-PDF ist momentan nicht verfügbar.','warning')
            return private(redirect(url_for('.detail',hold_id=hold_id),code=303))
        return private(send_file(BytesIO(pdf),mimetype='application/pdf',as_attachment=False,download_name=filename))

    portal.app.register_blueprint(bp)
    return service

"""Persistent vehicle-only damage facts and immutable physical-handover evidence.

Callers authenticate, require CSRF and hold the existing vehicle-row lock for
all writes. This module never commits, starts a transaction, sends or calls a
provider. Public snapshots deliberately exclude operator and customer metadata.
"""
from base64 import b64decode, b64encode
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import hmac
import json
import re
from unicodedata import normalize
from uuid import UUID, uuid4, uuid5


POLICY = 'vehicle_damage_v1'
MAX_OPEN_DAMAGES = 32
MAX_PDF_BYTES = 2 * 1024 * 1024
_PUBLIC_KEYS = {'id','position','description','recorded_at'}
_REQUEST_NAMESPACE = UUID('d19dadbf-d24f-47dc-9a9f-dc879b07e388')


def init_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS mietfahrzeug_schaeden (
        id TEXT PRIMARY KEY, mietfahrzeug_id BIGINT NOT NULL,
        position TEXT NOT NULL, description TEXT NOT NULL,
        recorded_at TEXT NOT NULL, operator_name TEXT NOT NULL,
        source_hold_id TEXT NOT NULL DEFAULT '', request_key TEXT NOT NULL DEFAULT '',
        resolved_at TEXT, resolved_by TEXT NOT NULL DEFAULT '', resolution_note TEXT NOT NULL DEFAULT '')''')
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_handover_damages (
        hold_id TEXT PRIMARY KEY, mietvorgang_id BIGINT NOT NULL UNIQUE,
        mietfahrzeug_id BIGINT NOT NULL, payload_json TEXT NOT NULL,
        payload_sha256 TEXT NOT NULL, pdf_base64 TEXT NOT NULL,
        pdf_sha256 TEXT NOT NULL, created_at TEXT NOT NULL)''')


def _json(value):
    return json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)


def _digest(value):
    return sha256(value.encode('utf-8')).hexdigest()


def _text(value,label,minimum,maximum):
    if (not isinstance(value,str) or len(value)>maximum
            or any(ord(char)<32 and char not in '\t\r\n' for char in value)):
        raise ValueError(f'{label} bitte vollständig und ohne Steuerzeichen angeben (höchstens {maximum} Zeichen).')
    result=' '.join(normalize('NFC',value).split())
    if not minimum<=len(result)<=maximum:
        raise ValueError(f'{label} bitte mit {minimum} bis {maximum} Zeichen angeben.')
    return result


def _time(value,label):
    try:
        moment=datetime.fromisoformat(value) if isinstance(value,str) else value
        if not isinstance(moment,datetime) or moment.tzinfo is None or moment.utcoffset() is None:raise ValueError()
        return moment.astimezone(timezone.utc)
    except (ValueError,TypeError,OverflowError):
        raise ValueError(f'{label} benötigt einen gültigen Zeitpunkt mit Zeitzone.') from None


def _now(value):
    return _time(value if value is not None else datetime.now(timezone.utc),'Erfassungszeit')


def _vehicle_id(value):
    if type(value) is not int or value<=0:raise ValueError('Ein gültiges Mietfahrzeug ist erforderlich.')
    return value


def _require_vehicle(db,vehicle_id):
    _vehicle_id(vehicle_id)
    if not db.execute('SELECT id FROM mietfahrzeuge WHERE id=?',(vehicle_id,)).fetchone():
        raise ValueError('Mietfahrzeug nicht gefunden.')


def normalize_snapshot(items):
    """Canonical, bounded public facts. Private fields are rejected, not leaked."""
    if not isinstance(items,list) or len(items)>MAX_OPEN_DAMAGES:
        raise ValueError('Die Vorschadenliste muss eine Liste mit höchstens 32 Schäden sein.')
    result=[];seen=set()
    for row in items:
        if not isinstance(row,dict) or set(row)!=_PUBLIC_KEYS:
            raise ValueError('Vorschadenliste darf nur Kennung, Position, Beschreibung und Erfassungszeit enthalten.')
        key=row['id']
        if not isinstance(key,str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',key) or key in seen:
            raise ValueError('Schadenkennungen müssen gültig und eindeutig sein.')
        if not isinstance(row['recorded_at'],str) or len(row['recorded_at'])>64:
            raise ValueError('Die Schadenerfassung benötigt einen gültigen ISO-Zeitpunkt.')
        seen.add(key)
        result.append({'id':key,'position':_text(row['position'],'Schadenposition',2,120),
            'description':_text(row['description'],'Schadenbeschreibung',3,1000),
            'recorded_at':_time(row['recorded_at'],'Schadenerfassung').isoformat()})
    return sorted(result,key=lambda row:(row['recorded_at'],row['id']))


def snapshot_hash(items):
    return _digest(_json(normalize_snapshot(items)))


def open_damages(db,vehicle_id):
    _vehicle_id(vehicle_id)
    rows=db.execute('''SELECT id,position,description,recorded_at FROM mietfahrzeug_schaeden
        WHERE mietfahrzeug_id=? AND resolved_at IS NULL ORDER BY recorded_at,id LIMIT 33''',(vehicle_id,)).fetchall()
    return normalize_snapshot([dict(row) for row in rows])


def history(db,vehicle_id):
    _vehicle_id(vehicle_id)
    return [dict(row) for row in db.execute('''SELECT * FROM mietfahrzeug_schaeden
        WHERE mietfahrzeug_id=? ORDER BY recorded_at,id''',(vehicle_id,)).fetchall()]


def add_damage(db,vehicle_id,*,position,description,operator_name,source_hold_id='',request_key='',now=None):
    _require_vehicle(db,vehicle_id)
    position=_text(position,'Schadenposition',2,120)
    description=_text(description,'Schadenbeschreibung',3,1000)
    operator_name=_text(operator_name,'Verantwortliche Person',2,100)
    if not isinstance(source_hold_id,str) or len(source_hold_id)>200 or any(ord(c)<32 for c in source_hold_id):
        raise ValueError('Die zugehörige Buchungsreferenz muss geprüft werden.')
    if source_hold_id:
        hold=db.execute('SELECT mietfahrzeug_id FROM miet_checkout_holds WHERE id=?',(source_hold_id,)).fetchone()
        if not hold or hold['mietfahrzeug_id']!=vehicle_id:
            raise ValueError('Schadenmeldung und Buchung gehören nicht zum selben Fahrzeug.')
    if not isinstance(request_key,str):raise ValueError('Die Schadenmeldung benötigt eine gültige Vorgangskennung.')
    if request_key:
        try:
            if not isinstance(request_key,str) or str(UUID(request_key))!=request_key:raise ValueError()
        except (ValueError,TypeError,AttributeError):
            raise ValueError('Die Schadenmeldung benötigt eine gültige Vorgangskennung.') from None
        damage_id=uuid5(_REQUEST_NAMESPACE,str(vehicle_id)+':'+request_key).hex
    else:damage_id=uuid4().hex
    prior=db.execute('SELECT * FROM mietfahrzeug_schaeden WHERE id=?',(damage_id,)).fetchone()
    if prior:
        expected=(vehicle_id,position,description,operator_name,source_hold_id,request_key)
        if tuple(prior[key] for key in ('mietfahrzeug_id','position','description','operator_name','source_hold_id','request_key'))!=expected:
            raise ValueError('Diese Schadenmeldung wurde bereits mit anderen Angaben gespeichert.')
        return dict(prior)
    if len(open_damages(db,vehicle_id))>=MAX_OPEN_DAMAGES:
        raise ValueError('Es sind bereits 32 offene Schäden vorhanden; Zustand zuerst prüfen und behobene Schäden dokumentieren.')
    row=db.execute('''INSERT INTO mietfahrzeug_schaeden
        (id,mietfahrzeug_id,position,description,recorded_at,operator_name,source_hold_id,request_key)
        VALUES (?,?,?,?,?,?,?,?) RETURNING *''',
        (damage_id,vehicle_id,position,description,_now(now).isoformat(),operator_name,source_hold_id,request_key)).fetchone()
    return dict(row)


def resolve_damage(db,vehicle_id,damage_id,*,operator_name,note,now=None):
    _require_vehicle(db,vehicle_id)
    operator_name=_text(operator_name,'Verantwortliche Person',2,100)
    note=_text(note,'Nachweis der Behebung',3,1000)
    row=db.execute('SELECT * FROM mietfahrzeug_schaeden WHERE id=? AND mietfahrzeug_id=?',(damage_id,vehicle_id)).fetchone()
    if not row:raise ValueError('Dieser Schaden gehört nicht zum gewählten Mietfahrzeug.')
    if row['resolved_at']:
        if row['resolved_by']!=operator_name or row['resolution_note']!=note:
            raise ValueError('Die Behebung dieses Schadens ist bereits unveränderlich dokumentiert.')
        return dict(row)
    moment=_now(now)
    if moment<_time(row['recorded_at'],'Schadenerfassung'):
        raise ValueError('Die Behebung darf nicht vor der Schadenerfassung liegen.')
    db.execute('''UPDATE mietfahrzeug_schaeden SET resolved_at=?,resolved_by=?,resolution_note=?
        WHERE id=? AND mietfahrzeug_id=? AND resolved_at IS NULL''',
        (moment.isoformat(),operator_name,note,damage_id,vehicle_id))
    return dict(db.execute('SELECT * FROM mietfahrzeug_schaeden WHERE id=?',(damage_id,)).fetchone())


def handover_context(db,hold,q):
    vehicle_id=_vehicle_id(hold['mietfahrzeug_id'])
    if q.get('vehicle_id')!=vehicle_id:raise ValueError('Buchung und Schadenliste gehören nicht zum selben Fahrzeug.')
    if 'vehicle_damage_policy' in q:
        if q['vehicle_damage_policy']!=POLICY:raise ValueError('Unbekannte Vorschadenregel im gebuchten Vertrag.')
        signed=normalize_snapshot(q.get('previous_damage_snapshot'))
        if signed!=q['previous_damage_snapshot']:raise ValueError('Die gebuchte Vorschadenliste muss geprüft werden.')
    else:signed=[]
    current=open_damages(db,vehicle_id)
    current_hash=snapshot_hash(current);signed_hash=snapshot_hash(signed)
    return {'current':current,'signed':signed,'current_hash':current_hash,'signed_hash':signed_hash,
            'needs_signature':current_hash!=signed_hash}


def _contract(db,hold,q):
    try:
        original=json.loads(hold['payload'])
        if original['quote']!=q:raise ValueError()
        if q.get('signature_png_base64'):
            from mos_public_contract import signed_payload
            contract,digest,_=signed_payload(original)
            signed_at=q['signed_at']
        else:
            # Legacy signed contracts remain valid without inventing fields in
            # their historic quote or modifying their original PDF/hash.
            row=db.execute('SELECT contract_json,contract_sha256,signed_at FROM miet_checkout_contracts WHERE hold_id=?',
                           (hold['id'],)).fetchone()
            if not row:raise ValueError()
            contract=json.loads(row['contract_json']);digest=_digest(_json(contract));signed_at=row['signed_at']
            if digest!=row['contract_sha256']:raise ValueError()
        if (contract['vehicle_id']!=hold['mietfahrzeug_id'] or contract.get('test_only') is not False
                or contract.get('start_slot')!=q.get('start_slot') or contract.get('end_slot')!=q.get('end_slot')):
            raise ValueError()
        _time(signed_at,'Vertragsunterschrift')
        return contract,digest,signed_at
    except (ValueError,KeyError,TypeError):
        raise ValueError('Die unterschriebene Vertragsfassung für das Übergabeprotokoll muss geprüft werden.') from None


def _booking_signature(db,hold,q):
    if q.get('signature_png_base64'):return q['signature_png_base64']
    row=db.execute('SELECT * FROM miet_checkout_contracts WHERE hold_id=?',(hold['id'],)).fetchone()
    return dict(row).get('signature_png_base64','') if row else ''


def _same_signature(first,second):
    """PNG container metadata/compression is not a new customer signature."""
    if not first or not second:return False
    if first==second:return True
    try:
        from io import BytesIO
        from PIL import Image
        with Image.open(BytesIO(b64decode(first,validate=True))) as image:
            left=image.convert('RGBA');left_size=left.size;left_hash=sha256(left.tobytes()).digest()
        with Image.open(BytesIO(b64decode(second,validate=True))) as image:
            right=image.convert('RGBA')
            return left_size==right.size and hmac.compare_digest(left_hash,sha256(right.tobytes()).digest())
    except (ValueError,OSError):
        return False


def prepare_handover_damage(db,hold,q,*,reviewed,expected_hash,signature_data='',
                            handover_odometer_km=None,operator_name='',now=None):
    if reviewed is not True:raise ValueError('Aktuellen Fahrzeugzustand und alle Vorschäden vor der Schlüsselübergabe ausdrücklich prüfen.')
    context=handover_context(db,hold,q)
    if (not isinstance(expected_hash,str) or not re.fullmatch(r'[a-f0-9]{64}',expected_hash)
            or not hmac.compare_digest(context['current_hash'],expected_hash)):
        raise ValueError('Die Vorschadenliste wurde geändert. Seite neu laden und den aktuellen Zustand erneut prüfen.')
    from mos_mileage import odometer
    from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy
    validate_vehicle_policy(q)
    trailer = is_trailer_quote(q)
    if trailer:
        if handover_odometer_km is not None:
            raise ValueError('Für den Anhänger darf kein Kilometerstand erfasst werden.')
    else:
        odometer(handover_odometer_km,label='Übergabe')
    operator_name=_text(operator_name,'Verantwortliche Person',2,100)
    contract,digest,contract_at=_contract(db,hold,q)
    if hold.get('status')!='confirmed' or type(hold.get('mietvorgang_id')) is not int or hold['mietvorgang_id']<=0:
        raise ValueError('Das Übergabeprotokoll benötigt eine bestätigte Miete.')
    moment=_now(now)
    if moment<_time(contract_at,'Vertragsunterschrift'):
        raise ValueError('Die Zustandsprüfung darf nicht vor der Vertragsunterschrift liegen.')
    encoded='';signed_at=''
    if context['needs_signature']:
        from mos_public_contract import signature_png
        if not signature_data:raise ValueError('Geänderte Vorschäden benötigen eine neue Unterschrift des Mieters beim Übergabeprotokoll.')
        raw=signature_png(signature_data)
        encoded=b64encode(raw).decode('ascii')
        if _same_signature(encoded,_booking_signature(db,hold,q)):
            raise ValueError('Die frühere Buchungsunterschrift darf nicht für geänderte Vorschäden wiederverwendet werden. Bitte neu unterschreiben.')
        signed_at=moment.isoformat()
    payload = {'policy':POLICY,'hold_id':hold['id'],'vehicle_id':hold['mietfahrzeug_id'],
        'rental_id':hold['mietvorgang_id'],'customer_name':contract['customer_name'],
        'vehicle_name':contract['vehicle_name'],'vehicle_plate':contract['vehicle_plate'],
        'contract_sha256':digest,'signed_contract_at':contract_at,
        'handover_odometer_km':handover_odometer_km,'operator_name':operator_name,
        'reviewed_at':moment.isoformat(),'previous_damage_snapshot':context['current'],
        'previous_damage_sha256':context['current_hash'],'signed_previous_damage_snapshot':context['signed'],
        'needs_signature':context['needs_signature'],'signed_at':signed_at,'signature_png_base64':encoded}
    if trailer:
        payload.update(slug=q['slug'], vehicle_kind='trailer', mileage_policy='not_applicable',
                       trailer_spec=dict(contract['trailer_spec']))
    return payload


def _validate_payload(payload):
    try:
        if not isinstance(payload,dict) or payload['policy']!=POLICY:raise ValueError()
        _vehicle_id(payload['vehicle_id'])
        if type(payload['rental_id']) is not int or payload['rental_id']<=0:raise ValueError()
        from mos_mileage import odometer
        from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy
        validate_vehicle_policy(payload)
        if is_trailer_quote(payload):
            if payload['handover_odometer_km'] is not None:raise ValueError()
            from mos_public_contract import validate_trailer_spec
            validate_trailer_spec(payload.get('trailer_spec'))
        else:
            odometer(payload['handover_odometer_km'],label='Übergabe')
        for key in ('customer_name','vehicle_name','operator_name'):
            _text(payload[key],key,2,200)
        plate=payload['vehicle_plate']
        if not isinstance(plate,str) or len(plate)>40 or any(ord(char)<32 for char in plate):raise ValueError()
        if not isinstance(payload['hold_id'],str) or not 1<=len(payload['hold_id'])<=200:raise ValueError()
        if not re.fullmatch(r'[a-f0-9]{64}',payload['contract_sha256']):raise ValueError()
        reviewed=_time(payload['reviewed_at'],'Zustandsprüfung')
        if reviewed<_time(payload['signed_contract_at'],'Vertragsunterschrift'):raise ValueError()
        current=normalize_snapshot(payload['previous_damage_snapshot'])
        signed=normalize_snapshot(payload['signed_previous_damage_snapshot'])
        if (current!=payload['previous_damage_snapshot'] or signed!=payload['signed_previous_damage_snapshot']
                or payload['previous_damage_sha256']!=snapshot_hash(current)
                or type(payload['needs_signature']) is not bool
                or payload['needs_signature']!=(snapshot_hash(current)!=snapshot_hash(signed))):raise ValueError()
        if payload['needs_signature']:
            from mos_public_contract import signature_png
            if _time(payload['signed_at'],'Neue Unterschrift')!=reviewed:raise ValueError()
            signature_png('data:image/png;base64,'+payload['signature_png_base64'])
        elif payload['signed_at'] or payload['signature_png_base64']:raise ValueError()
        return payload
    except (ValueError,KeyError,TypeError):
        raise ValueError('Das gespeicherte Übergabeprotokoll mit Vorschäden ist unvollständig oder beschädigt.') from None


def validate_handover_damage(db,hold,q,payload,*,odometer_km=None,operator_name=None,now=None):
    _validate_payload(payload)
    if (hold.get('status')!='confirmed'
            or db.execute('SELECT id FROM miet_checkout_cancellations WHERE id=?',(hold['id'],)).fetchone()):
        raise ValueError('Stornierte oder ungeklärte Buchungen dürfen kein neues Übergabeprotokoll erhalten.')
    moment=_now(now);reviewed=_time(payload['reviewed_at'],'Zustandsprüfung')
    if not timedelta(0)<=moment-reviewed<=timedelta(minutes=10):
        raise ValueError('Die Zustandsprüfung und gegebenenfalls neue Unterschrift müssen unmittelbar vor der Übergabe erfolgen.')
    context=handover_context(db,hold,q);contract,digest,contract_at=_contract(db,hold,q)
    from mos_booking.fleet import is_trailer_quote
    if (is_trailer_quote(payload) != is_trailer_quote(q)
            or is_trailer_quote(q) and payload.get('trailer_spec') != contract.get('trailer_spec')):
        raise ValueError('Anhängerangaben und gebuchte Vertragsfassung passen nicht zusammen.')
    if (payload['hold_id']!=hold['id'] or payload['vehicle_id']!=hold['mietfahrzeug_id']
            or payload['rental_id']!=hold['mietvorgang_id'] or payload['contract_sha256']!=digest
            or payload['signed_contract_at']!=contract_at
            or any(payload[key]!=contract[key] for key in ('customer_name','vehicle_name','vehicle_plate'))
            or payload['previous_damage_snapshot']!=context['current']
            or payload['signed_previous_damage_snapshot']!=context['signed']
            or payload['needs_signature']!=context['needs_signature']
            or odometer_km is not None and payload['handover_odometer_km']!=odometer_km
            or operator_name is not None and payload['operator_name']!=_text(operator_name,'Verantwortliche Person',2,100)):
        raise ValueError('Vorschäden, Vertrag oder Übergabedaten wurden geändert. Aktuellen Zustand erneut prüfen.')
    if payload['needs_signature'] and _same_signature(payload['signature_png_base64'],_booking_signature(db,hold,q)):
        raise ValueError('Geänderte Vorschäden erfordern eine neue Unterschrift statt der Buchungsunterschrift.')
    return True


def _pdf(value,required):
    if value==b'' and not required:return b''
    if (not isinstance(value,bytes) or not value.startswith(b'%PDF-') or b'%%EOF' not in value[-1024:]
            or len(value)>MAX_PDF_BYTES):
        raise ValueError('Das fixierte PDF des Übergabeprotokolls fehlt oder ist ungültig.')
    return value


def persist_handover_damage(db,hold_id,*,rental_id,payload,pdf_bytes=b''):
    """Persist together with the physical handover, inside its vehicle lock."""
    _validate_payload(payload);pdf_bytes=_pdf(pdf_bytes,payload['needs_signature'])
    frozen=_json(payload);pdf_hash=sha256(pdf_bytes).hexdigest() if pdf_bytes else ''
    prior=read_handover_damage(db,hold_id)
    if prior:
        if (prior['mietvorgang_id']!=rental_id or prior['payload_json']!=frozen or prior['pdf_sha256']!=pdf_hash):
            raise ValueError('Das Übergabeprotokoll ist bereits mit anderen Angaben fixiert.')
        return prior
    hold=db.execute('SELECT * FROM miet_checkout_holds WHERE id=?',(hold_id,)).fetchone()
    handed=db.execute('SELECT * FROM miet_checkout_handovers WHERE hold_id=?',(hold_id,)).fetchone()
    if (not hold or not handed or type(rental_id) is not int or hold['mietvorgang_id']!=rental_id
            or handed['mietvorgang_id']!=rental_id or payload['hold_id']!=hold_id):
        raise ValueError('Das Zustandsprotokoll benötigt dieselbe tatsächlich dokumentierte Schlüsselübergabe.')
    hold=dict(hold);q=json.loads(hold['payload'])['quote']
    rental=db.execute('SELECT mietfahrzeug_id,status FROM mietvorgaenge WHERE id=?',(rental_id,)).fetchone()
    if not rental or rental['mietfahrzeug_id']!=hold['mietfahrzeug_id'] or rental['status']!='aktiv':
        raise ValueError('Die Schlüsselübergabe benötigt denselben aktiven Mietvorgang.')
    validate_handover_damage(db,hold,q,payload,odometer_km=handed['odometer_km'],
                            operator_name=handed['operator_name'],now=_time(handed['handed_at'],'Schlüsselübergabe'))
    db.execute('''INSERT INTO miet_checkout_handover_damages
        (hold_id,mietvorgang_id,mietfahrzeug_id,payload_json,payload_sha256,pdf_base64,pdf_sha256,created_at)
        VALUES (?,?,?,?,?,?,?,?) RETURNING hold_id''',
        (hold_id,rental_id,hold['mietfahrzeug_id'],frozen,_digest(frozen),
         b64encode(pdf_bytes).decode('ascii'),pdf_hash,payload['reviewed_at'])).fetchone()
    return read_handover_damage(db,hold_id)


def read_handover_damage(db,hold_id):
    row=db.execute('SELECT * FROM miet_checkout_handover_damages WHERE hold_id=?',(hold_id,)).fetchone()
    if not row:return None
    row=dict(row)
    try:
        payload=_validate_payload(json.loads(row['payload_json']))
        pdf=b64decode(row['pdf_base64'],validate=True)
        _pdf(pdf,payload['needs_signature'])
        if (row['payload_sha256']!=_digest(row['payload_json']) or row['hold_id']!=payload['hold_id']
                or row['mietvorgang_id']!=payload['rental_id'] or row['mietfahrzeug_id']!=payload['vehicle_id']
                or row['created_at']!=payload['reviewed_at']
                or row['pdf_sha256']!=(sha256(pdf).hexdigest() if pdf else '')):raise ValueError()
        hold=db.execute('SELECT * FROM miet_checkout_holds WHERE id=?',(hold_id,)).fetchone()
        handed=db.execute('SELECT * FROM miet_checkout_handovers WHERE hold_id=?',(hold_id,)).fetchone()
        if (not hold or not handed or hold['mietvorgang_id']!=row['mietvorgang_id']
                or hold['mietfahrzeug_id']!=row['mietfahrzeug_id']
                or handed['mietvorgang_id']!=row['mietvorgang_id']
                or handed['odometer_km']!=payload['handover_odometer_km']
                or _text(handed['operator_name'],'Verantwortliche Person',2,100)!=payload['operator_name']):raise ValueError()
        reviewed=_time(payload['reviewed_at'],'Zustandsprüfung')
        handed_at=_time(handed['handed_at'],'Schlüsselübergabe')
        if not timedelta(0)<=handed_at-reviewed<=timedelta(minutes=10):raise ValueError()
        contract,digest,contract_at=_contract(db,dict(hold),json.loads(hold['payload'])['quote'])
        from mos_booking.fleet import is_trailer_quote
        if (is_trailer_quote(payload) != is_trailer_quote(contract)
                or is_trailer_quote(contract) and payload.get('trailer_spec') != contract.get('trailer_spec')):raise ValueError()
        if (digest!=payload['contract_sha256'] or contract_at!=payload['signed_contract_at']
                or any(contract[key]!=payload[key] for key in ('customer_name','vehicle_name','vehicle_plate'))):raise ValueError()
        if (payload['needs_signature'] and _same_signature(payload['signature_png_base64'],_booking_signature(
                db,dict(hold),json.loads(hold['payload'])['quote']))):raise ValueError()
        return {**row,'payload':payload,'pdf_bytes':pdf,
                'signature_bytes':b64decode(payload['signature_png_base64'],validate=True) if payload['needs_signature'] else b''}
    except (ValueError,KeyError,TypeError):
        raise ValueError('Prüfsumme oder Inhalt des fixierten Übergabeprotokolls ist beschädigt; bitte prüfen.') from None

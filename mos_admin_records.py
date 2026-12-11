"""Audited admin contact corrections and reversible booking archives.

Archiving does not refund, charge, release a deposit or alter signed contracts.
An explicitly reported historical return is distinct from a measured return
protocol: no return date, odometer, condition or payment evidence is invented.
Call mutations inside the existing per-vehicle transaction lock.
"""
from datetime import datetime, timezone
import json
import secrets


def init_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_admin_contacts (
        hold_id TEXT PRIMARY KEY, telefon TEXT NOT NULL, geburtsdatum TEXT NOT NULL,
        updated_at TEXT NOT NULL, operator_name TEXT NOT NULL)''')
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_booking_archives (
        hold_id TEXT PRIMARY KEY, archived_at TEXT NOT NULL, operator_name TEXT NOT NULL,
        reason TEXT NOT NULL, restored_at TEXT, legacy_return INTEGER NOT NULL DEFAULT 0)''')
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_admin_events (
        id TEXT PRIMARY KEY, hold_id TEXT NOT NULL, action TEXT NOT NULL,
        recorded_at TEXT NOT NULL, operator_name TEXT NOT NULL, note TEXT NOT NULL)''')


def _operator(value):
    if not isinstance(value, str) or not 2 <= len(value.strip()) <= 100:
        raise ValueError('Bitte die verantwortliche Person angeben.')
    return value.strip()


def _event(db, hold_id, action, operator, note, now):
    db.execute('''INSERT INTO miet_checkout_admin_events
        (id,hold_id,action,recorded_at,operator_name,note) VALUES (?,?,?,?,?,?)''',
        (secrets.token_urlsafe(24), hold_id, action, now.isoformat(), operator, note))


def customer_contact(db, hold, payload):
    """Display current contact metadata without mutating signed customer data."""
    customer = dict(payload.get('customer') or {})
    rental = None
    if hold.get('mietvorgang_id'):
        rental = db.execute('SELECT kunde_name,kunde_telefon,kunde_email FROM mietvorgaenge WHERE id=?',
                            (hold['mietvorgang_id'],)).fetchone()
    if rental:
        for key, column in [('name','kunde_name'),('telefon','kunde_telefon'),('email','kunde_email')]:
            customer[key] = customer.get(key) or rental[column] or ''
    override = db.execute('SELECT telefon,geburtsdatum FROM miet_checkout_admin_contacts WHERE hold_id=?',
                          (hold['id'],)).fetchone()
    if override:
        customer.update(dict(override))
    customer['phone'] = customer.get('telefon') or customer.get('phone') or ''
    customer['geburtsdatum'] = customer.get('geburtsdatum') or ''
    return customer


def save_contact(db, hold_id, *, telefon, geburtsdatum, operator_name, now=None):
    from mos_customer_contact import validate_customer_contact
    now = now or datetime.now(timezone.utc)
    operator = _operator(operator_name)
    hold = db.execute('SELECT * FROM miet_checkout_holds WHERE id=?', (hold_id,)).fetchone()
    if not hold:
        raise ValueError('Buchung nicht gefunden.')
    q = json.loads(hold['payload'])['quote']
    contact = validate_customer_contact(telefon, geburtsdatum, q['start_slot'], now=now)
    db.execute('''INSERT INTO miet_checkout_admin_contacts
        (hold_id,telefon,geburtsdatum,updated_at,operator_name) VALUES (?,?,?,?,?)
        ON CONFLICT(hold_id) DO UPDATE SET telefon=excluded.telefon,
        geburtsdatum=excluded.geburtsdatum,updated_at=excluded.updated_at,
        operator_name=excluded.operator_name RETURNING hold_id''',
        (hold_id,contact['telefon'],contact['geburtsdatum'],now.isoformat(),operator)).fetchone()
    if hold['mietvorgang_id']:
        db.execute('UPDATE mietvorgaenge SET kunde_telefon=?,geaendert_am=? WHERE id=?',
                   (contact['telefon'],now.isoformat(),hold['mietvorgang_id']))
    _event(db,hold_id,'contact_updated',operator,
           'Telefon und Geburtsdatum für den Betrieb ergänzt. Signierter Vertrag bleibt unverändert.',now)
    return contact


def archive_state(db, hold, *, now=None):
    now = now or datetime.now(timezone.utc)
    archived = db.execute('SELECT * FROM miet_checkout_booking_archives WHERE hold_id=? AND restored_at IS NULL',
                          (hold['id'],)).fetchone()
    result = {'archived_at':None,'archive_operator':'','archive_reason':'',
              'archive_allowed':False,'legacy_return_archivable':False,'archive_block_reason':''}
    if archived:
        result.update(archived_at=archived['archived_at'], archive_operator=archived['operator_name'],
                      archive_reason=archived['reason'], archive_allowed=True)
        return result
    rental = (db.execute('SELECT status,rueckgabe_datum FROM mietvorgaenge WHERE id=?',
                         (hold['mietvorgang_id'],)).fetchone() if hold.get('mietvorgang_id') else None)
    if rental and (rental['status'] in ('zurueck','storniert') or rental['rueckgabe_datum']):
        result['archive_allowed'] = True
        return result
    if not rental and hold['status'] in ('released','expired','cancelled','failed'):
        result['archive_allowed'] = True
        return result
    handover = db.execute('SELECT 1 FROM miet_checkout_handovers WHERE hold_id=?', (hold['id'],)).fetchone()
    if rental and hold['status'] == 'confirmed' and not handover:
        q = json.loads(hold['payload'])['quote']
        try:
            end = datetime.fromisoformat(q['end_slot'])
        except (KeyError,ValueError,TypeError):
            end = None
        if end and end.tzinfo and end <= now:
            result.update(archive_allowed=True,legacy_return_archivable=True)
            return result
    result['archive_block_reason'] = 'Zuerst die tatsächliche Rückgabe oder Stornierung im passenden Bereich dokumentieren.'
    return result


def archive_booking(db, hold_id, *, action, operator_name, reason, returned_confirmed=False, now=None):
    now = now or datetime.now(timezone.utc)
    operator = _operator(operator_name)
    if not isinstance(reason,str) or not 5 <= len(reason.strip()) <= 1000:
        raise ValueError('Bitte eine Begründung mit mindestens fünf Zeichen angeben.')
    reason = reason.strip()
    row = db.execute('SELECT * FROM miet_checkout_holds WHERE id=?', (hold_id,)).fetchone()
    if not row:
        raise ValueError('Buchung nicht gefunden.')
    hold = dict(row)
    state = archive_state(db,hold,now=now)
    if action == 'restore':
        if state['archived_at']:
            db.execute('UPDATE miet_checkout_booking_archives SET restored_at=? WHERE hold_id=?',
                       (now.isoformat(),hold_id))
            _event(db,hold_id,'archive_restored',operator,reason,now)
        return
    if action != 'archive':
        raise ValueError('Unbekannte Archivaktion.')
    if state['archived_at']:
        return
    if not state['archive_allowed']:
        raise ValueError(state['archive_block_reason'])
    legacy = state['legacy_return_archivable']
    if legacy and returned_confirmed is not True:
        raise ValueError('Bitte ausdrücklich bestätigen, dass das Fahrzeug bereits zurück ist.')
    if legacy:
        rental = db.execute('SELECT notiz FROM mietvorgaenge WHERE id=?',(hold['mietvorgang_id'],)).fetchone()
        note = ((rental['notiz'] or '') + '\n' + now.isoformat() + ' – Rückkehr nachträglich bestätigt durch '
                + operator + ': ' + reason + ' Tatsächlicher Rückgabetermin und Kilometerstand nicht erfasst.').strip()
        db.execute("UPDATE mietvorgaenge SET status='zurueck',notiz=?,geaendert_am=? WHERE id=?",
                   (note,now.isoformat(),hold['mietvorgang_id']))
    db.execute('''INSERT INTO miet_checkout_booking_archives
        (hold_id,archived_at,operator_name,reason,restored_at,legacy_return) VALUES (?,?,?,?,NULL,?)
        ON CONFLICT(hold_id) DO UPDATE SET archived_at=excluded.archived_at,
        operator_name=excluded.operator_name,reason=excluded.reason,restored_at=NULL,
        legacy_return=excluded.legacy_return RETURNING hold_id''',
        (hold_id,now.isoformat(),operator,reason,int(legacy))).fetchone()
    _event(db,hold_id,'archive_reported_return' if legacy else 'archive',operator,reason,now)

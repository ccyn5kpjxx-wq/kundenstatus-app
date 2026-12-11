"""Frozen rental mileage arithmetic and read-only settlement evidence."""

from datetime import datetime
import re
from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy


MAX_ODOMETER_KM = 2_000_000


def odometer(value, *, label):
    if type(value) is not int or not 0 <= value <= MAX_ODOMETER_KM:
        raise ValueError(f'Bitte den Kilometerstand bei der {label} als ganze Zahl zwischen 0 und 2.000.000 eingeben.')
    return value


def parse_odometer(value, *, label):
    """HTTP input: missing is never a measured zero; fractions are never rounded."""
    if not isinstance(value, str) or re.fullmatch(r'[0-9]{1,7}', value.strip()) is None:
        raise ValueError(f'Bitte den Kilometerstand bei der {label} ausdrücklich als ganze Zahl eingeben.')
    return odometer(int(value.strip()), label=label)


def calculate(quote, handover_km, return_km):
    """Calculate from integer odometers and the signed quote, never current rates."""
    validate_vehicle_policy(quote)
    if is_trailer_quote(quote):
        quote_odometer(quote,handover_km,label='Übergabe');quote_odometer(quote,return_km,label='Rückgabe')
        if type(quote.get('rental_cents')) is not int or quote['rental_cents']<0:
            raise ValueError('Der vereinbarte Mietpreis des Anhängers fehlt.')
        return {'vehicle_kind':'trailer','mileage_policy':'not_applicable',
            'handover_km':None,'return_km':None,'driven_km':None,'included_km':None,
            'extra_km':None,'extra_km_cents':None,'extra_cents':0,'total_cents':quote['rental_cents']}
    handover_km = odometer(handover_km, label='Übergabe')
    return_km = odometer(return_km, label='Rückgabe')
    if return_km < handover_km:
        raise ValueError('Der Rückgabe-Kilometerstand darf nicht unter dem Übergabe-Kilometerstand liegen.')
    if not isinstance(quote, dict) or any(type(quote.get(key)) is not int or quote[key] < 0
            for key in ('included_km', 'extra_km_cents', 'rental_cents')):
        raise ValueError('Freikilometer, Mehrkilometerpreis oder Mietpreis fehlen im unterschriebenen Vertrag; bitte prüfen.')
    driven_km = return_km - handover_km
    extra_km = max(0, driven_km - quote['included_km'])
    extra_cents = extra_km * quote['extra_km_cents']
    return {'handover_km': handover_km, 'return_km': return_km, 'driven_km': driven_km,
            'included_km': quote['included_km'], 'extra_km': extra_km,
            'extra_km_cents': quote['extra_km_cents'], 'extra_cents': extra_cents,
            'total_cents': quote['rental_cents'] + extra_cents}


def parse_quote_odometer(quote,value,*,label):
    validate_vehicle_policy(quote)
    if is_trailer_quote(quote):
        if value is not None and (not isinstance(value,str) or value.strip()):
            raise ValueError('Für den Anhänger keinen Kilometerstand eingeben; Kilometerabrechnung ist nicht anwendbar.')
        return None
    return parse_odometer(value,label=label)


def quote_odometer(quote,value,*,label):
    validate_vehicle_policy(quote)
    if is_trailer_quote(quote):
        if value is not None:raise ValueError('Der Anhänger hat keinen abrechenbaren Kilometerstand.')
        return None
    return odometer(value,label=label)


def validate_calculation(quote,result):
    if not isinstance(result,dict):raise ValueError('Abrechnungsdaten müssen geprüft werden.')
    expected=calculate(quote,result.get('handover_km'),result.get('return_km'))
    if (set(result)!=set(expected) or result!=expected
            or any(type(result[key]) is not type(value) for key,value in expected.items())):
        raise ValueError('Abrechnungsdaten passen nicht zum unterschriebenen Vertrag und den protokollierten Werten.')
    return result


def ensure_optional_odometer(db,table):
    """Relax only two odometer columns, preserving historical columns and indexes."""
    if table not in {'miet_checkout_handovers','miet_checkout_returns'}:raise ValueError('Unbekannte Kilometerprotokolltabelle.')
    if hasattr(db,'conn'):
        row=db.execute('''SELECT is_nullable FROM information_schema.columns
            WHERE table_schema=current_schema() AND table_name=? AND column_name='odometer_km' ''',(table,)).fetchone()
        if row and row['is_nullable']=='NO':db.execute(f'ALTER TABLE {table} ALTER COLUMN odometer_km DROP NOT NULL')
        return
    columns=db.execute(f'PRAGMA table_info({table})').fetchall()
    if not any(row['name']=='odometer_km' and row['notnull'] for row in columns):return
    original=db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone()['sql']
    relaxed,count=re.subn(r'(\bodometer_km\s+INTEGER)\s+NOT\s+NULL\b',r'\1',original,count=1,flags=re.IGNORECASE)
    if count!=1:raise ValueError('Kilometerprotokoll-Schema muss vor der Anhängerfreigabe geprüft werden.')
    temporary=table+'_optional_odo'
    relaxed=re.sub(r'^(CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?)["`\[]?'+re.escape(table)+r'["`\]]?',
                   lambda match:match.group(1)+temporary,relaxed,count=1,flags=re.IGNORECASE)
    extras=[row['sql'] for row in db.execute('''SELECT sql FROM sqlite_master
        WHERE tbl_name=? AND type IN ('index','trigger') AND sql IS NOT NULL''',(table,)).fetchall()]
    names=','.join('"'+row['name'].replace('"','""')+'"' for row in columns)
    savepoint='optional_'+table
    db.execute('SAVEPOINT '+savepoint)
    try:
        db.execute(relaxed)
        db.execute(f'INSERT INTO {temporary} ({names}) SELECT {names} FROM {table}')
        db.execute('DROP TABLE '+table)
        db.execute(f'ALTER TABLE {temporary} RENAME TO {table}')
        for statement in extras:db.execute(statement)
        db.execute('RELEASE SAVEPOINT '+savepoint)
    except Exception:
        db.execute('ROLLBACK TO SAVEPOINT '+savepoint);db.execute('RELEASE SAVEPOINT '+savepoint);raise


def _time(value, label):
    try:
        result = datetime.fromisoformat(value)
        if result.tzinfo is None or result.utcoffset() is None:
            raise ValueError()
        return result
    except (ValueError, TypeError):
        raise ValueError(f'{label} im Übergabe-/Rückgabeprotokoll fehlt oder ist unklar; bitte prüfen.') from None


def settlement(db, hold_id, quote, rental_id):
    """Read and validate matching immutable audits; never invent missing readings."""
    validate_vehicle_policy(quote)
    trailer=is_trailer_quote(quote)
    if type(rental_id) is not int or rental_id <= 0:
        raise ValueError('Die Kilometerabrechnung benötigt einen bestätigten Mietvorgang.')
    handover = db.execute('SELECT * FROM miet_checkout_handovers WHERE hold_id=?', (hold_id,)).fetchone()
    returned = db.execute('SELECT * FROM miet_checkout_returns WHERE hold_id=?', (hold_id,)).fetchone()
    if not handover:
        raise ValueError('Für die Abrechnung fehlt das Übergabeprotokoll.' if trailer else
                         'Für die Kilometerabrechnung fehlt das Übergabeprotokoll mit Kilometerstand.')
    if not returned:
        raise ValueError('Für die Abrechnung fehlt das Rückgabeprotokoll.' if trailer else
                         'Für die Kilometerabrechnung fehlt das Rückgabeprotokoll mit Kilometerstand.')
    handover, returned = dict(handover), dict(returned)
    if handover.get('mietvorgang_id') != rental_id or returned.get('mietvorgang_id') != rental_id:
        raise ValueError('Übergabe- und Rückgabeprotokoll gehören nicht zu diesem Mietvorgang; bitte prüfen.')
    rental = db.execute('SELECT status FROM mietvorgaenge WHERE id=?', (rental_id,)).fetchone()
    if not rental or rental['status'] != 'zurueck':
        raise ValueError('Die dokumentierte Rückgabe muss vor der Kilometerabrechnung abgeschlossen sein.')
    result = calculate(quote, handover.get('odometer_km'), returned.get('odometer_km'))
    start = _time(quote.get('start_slot'), 'Vereinbarter Mietbeginn')
    end = _time(quote.get('end_slot'), 'Vereinbartes Mietende')
    handed_at = _time(handover.get('handed_at'), 'Übergabezeit')
    returned_at = _time(returned.get('returned_at'), 'Tatsächliche Rückgabezeit')
    recorded_at = _time(returned.get('recorded_at'), 'Erfassungszeit der Rückgabe')
    if not start <= handed_at < end or not handed_at <= returned_at <= recorded_at:
        raise ValueError('Zeitfolge von Mietzeitraum, Übergabe und Rückgabe ist widersprüchlich; bitte prüfen.')
    if (type(returned.get('extra_km_review_cents')) is not int
            or returned['extra_km_review_cents'] != result['extra_cents']):
        raise ValueError('Der gespeicherte Mehrkilometerbetrag passt nicht zu den dokumentierten Kilometerständen; bitte prüfen.')
    return result

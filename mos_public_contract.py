"""Preserve the signed offer and freeze its PDF when the rental is confirmed."""

from base64 import b64decode, b64encode
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import json
import re
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

from PIL import Image as PillowImage, UnidentifiedImageError
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.platypus import Image, KeepTogether, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

from mos_company_identity import (LEGAL_NAME, BUSINESS_ADDRESS, LEGACY_BUSINESS_ADDRESS, REGISTERED_SEAT,
                                  REGISTER_COURT, REGISTER_NUMBER, MANAGING_DIRECTOR)
from mos_customer_contact import CONTACT_POLICY, validate_customer_contact


LESSOR_NAME = LEGAL_NAME
LESSOR_ADDRESS = BUSINESS_ADDRESS
LEGACY_LESSOR_ADDRESS = LEGACY_BUSINESS_ADDRESS
OFFER_NAME = 'Autovermietung MOS'


def validate_trailer_spec(spec):
    expected = {'gross_weight_kg': 3000, 'bed_length_m': '4.06', 'bed_width_m': '2.00', 'axles': 2, 'ramps': True}
    if (not isinstance(spec, dict) or set(spec) != set(expected)
            or any(type(spec[key]) is not type(value) or spec[key] != value for key, value in expected.items())):
        raise ValueError('Die Angaben zum Eduard-Anhänger müssen vor der Buchung geprüft werden.')
    return dict(spec)


def valid_lessor_contact(email, phone):
    return (isinstance(email, str) and isinstance(phone, str)
            and len(email) <= 254
            and re.fullmatch(r'[^\s@,;\x00]+@[^\s@,;\x00]+\.[^\s@,;\x00]+', email) is not None
            and re.fullmatch(r'\+?[0-9() /-]{7,40}', phone) is not None
            and sum(c.isdigit() for c in phone) >= 7)


def init_schema(db):
    db.execute('''CREATE TABLE IF NOT EXISTS miet_checkout_contracts (
        hold_id TEXT PRIMARY KEY, contract_json TEXT NOT NULL, contract_sha256 TEXT NOT NULL,
        signer_name TEXT NOT NULL, signed_at TEXT NOT NULL, signature_png_base64 TEXT NOT NULL,
        pdf_base64 TEXT NOT NULL, pdf_sha256 TEXT NOT NULL)''')
    from mos_contract_delivery import init_schema as init_delivery_schema
    init_delivery_schema(db)


def snapshot(payload):
    """The signed terms contain only details known and displayed before payment."""
    q, customer = payload['quote'], payload['customer']
    from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy
    validate_vehicle_policy(q)
    trailer = is_trailer_quote(q)
    if trailer and (q.get('included_km') is not None or q.get('extra_km_cents') is not None):
        raise ValueError('Für den Anhänger gelten keine Kilometerabrechnung oder Kilometerpreise.')
    if q.get('accepted_terms') is not True:
        raise ValueError('Die Mietbedingungen wurden bei der Buchung nicht bestätigt.')
    if q.get('payment_method') == 'onsite' or q.get('deposit_method') == 'pay_at_pickup':
        from mietwagen_checkout import validate_onsite_quote
        validate_onsite_quote(q)
    # Older offers omitted the address and implicitly signed the former
    # default. Never replace that default when reconstructing their hash.
    lessor_address = q.get('lessor_address', LEGACY_LESSOR_ADDRESS)
    if (q.get('lessor_name', LESSOR_NAME) != LESSOR_NAME
            or lessor_address not in (LESSOR_ADDRESS, LEGACY_LESSOR_ADDRESS)
            or (q.get('customer_contact_policy') == CONTACT_POLICY and lessor_address != LESSOR_ADDRESS)):
        raise ValueError('Die Vertragspartei der Buchung muss geprüft werden.')
    if q.get('deposit_authorized_cents', 0) and (
        q.get('deposit_method') != 'card_authorization_at_booking'
        or q['deposit_authorized_cents'] != q['deposit_cents']
        or q['deposit_charged_cents'] != 0
        or q['amount_cents'] != q['rental_cents']
    ):
        raise ValueError('Zahlbetrag und Kreditkartenreservierung stimmen nicht überein.')
    if 'long_rental_deposit_policy' in q and (
            q['long_rental_deposit_policy']!='paid_at_booking_v1'
            or q.get('deposit_method')!='charge_with_rent_refund_after_return'
            or type(q.get('days')) is not int or not 6<=q['days']<=30
            or q.get('deposit_charged_cents')!=50000 or q.get('deposit_authorized_cents',0)!=0
            or q.get('deposit_cents')!=50000 or q.get('checkout_deposit') is not True
            or q.get('amount_cents')!=q.get('rental_cents',0)+50000
            or 'deposit_timing' in q or 'deposit_authorization_mode' in q):
        raise ValueError('Bezahlte Kaution und Gesamtbetrag für die längere Miete stimmen nicht überein.')
    if 'deposit_timing' in q and (q['deposit_timing'] != 'before_pickup'
            or q.get('deposit_method') != 'card_authorization_at_booking'
            or q.get('deposit_authorized_cents') != 50000):
        raise ValueError('Unbekannter Zeitpunkt der Kreditkartenreservierung.')
    if 'deposit_authorization_mode' in q and (
            q['deposit_authorization_mode'] != 'extended_if_available'
            or q.get('deposit_timing') != 'before_pickup'
            or type(q.get('days')) is not int or not 1 <= q['days'] <= 28):
        raise ValueError('Ungültige Regel für die verlängerte Kreditkartenautorisierung.')
    contract = {
        'lessor_name': LESSOR_NAME, 'lessor_address': lessor_address,
        'offer_name': OFFER_NAME, 'customer_name': customer['name'],
        'customer_email': customer['email'], 'vehicle_name': q['vehicle_name'],
        'vehicle_id': q['vehicle_id'], 'vehicle_plate': q['vehicle_plate'],
        'vehicle_vin': q['vehicle_vin'],
        'start_slot': q['start_slot'], 'end_slot': q['end_slot'], 'days': q['days'],
        'daily_cents': q['daily_cents'], 'rental_cents': q['rental_cents'],
        'deposit_cents': q['deposit_cents'],
        'deposit_charged_cents': q['deposit_charged_cents'],
        'amount_cents': q['amount_cents'], 'deductible_cents': q['deductible_cents'],
        'included_km': q['included_km'], 'extra_km_cents': q['extra_km_cents'],
        'terms_version': q['rules_version'], 'terms_text': q['terms_text'],
        'test_only': q['test_only'],
    }
    if trailer:
        spec = validate_trailer_spec(q.get('trailer_spec'))
        if (type(q.get('trailer_early_performance_required')) is not bool
                or q['trailer_early_performance_required'] is not True
                or type(q.get('trailer_early_performance')) is not bool):
            raise ValueError('Die Erklärung zum möglichen Mietbeginn während der Widerrufsfrist muss geprüft werden.')
        contract.update(slug=q['slug'], vehicle_kind='trailer', mileage_policy='not_applicable', trailer_spec=dict(spec),
                        trailer_early_performance_required=q['trailer_early_performance_required'],
                        trailer_early_performance=q['trailer_early_performance'])
    # Preserve hashes of already signed contracts. New deposit/cancellation
    # fields are signed only when they were present in the displayed quote.
    if q.get('cash_at_pickup') is True and q.get('payment_method') == 'onsite':
        contract['cash_at_pickup'] = True
    for key in ('payment_method', 'deposit_authorized_cents', 'deposit_method', 'deposit_timing',
                'deposit_authorization_mode', 'long_rental_deposit_policy', 'cancellation_policy', 'pickup_payment_note'):
        if key in q:
            contract[key] = q[key]
    # Old signed quotes have no contact fields and must keep their original hash.
    if q.get('lessor_email') or q.get('lessor_phone'):
        email, phone = q.get('lessor_email'), q.get('lessor_phone')
        if not valid_lessor_contact(email, phone):
            raise ValueError('Vermieterkontakt im unterschriebenen Angebot ist ungültig.')
        contract['lessor_email'] = email
        contract['lessor_phone'] = phone
    # Only new, explicitly marked offers bind these fields. An old signed
    # payload must keep its exact original contract hash and stored PDF bytes.
    if 'customer_contact_policy' in q:
        if q['customer_contact_policy'] != CONTACT_POLICY:
            raise ValueError('Die Kundendaten der Buchung müssen erneut geprüft werden.')
        signed_at = datetime.fromisoformat(q['signed_at']) if q.get('signed_at') else None
        contact = validate_customer_contact(customer.get('telefon'), customer.get('geburtsdatum'),
                                            q['start_slot'], now=signed_at)
        contract['customer_contact_policy'] = CONTACT_POLICY
        contract['customer_phone'] = contact['telefon']
        contract['customer_birthdate'] = contact['geburtsdatum']
    if 'vehicle_damage_policy' in q or 'previous_damage_snapshot' in q:
        from mos_vehicle_damage import POLICY, normalize_snapshot
        damage = normalize_snapshot(q.get('previous_damage_snapshot'))
        if q.get('vehicle_damage_policy') != POLICY or damage != q.get('previous_damage_snapshot'):
            raise ValueError('Die dokumentierten Vorschäden müssen vor der Unterschrift erneut geprüft werden.')
        contract['vehicle_damage_policy'] = POLICY
        contract['previous_damage_snapshot'] = damage
    return contract


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def snapshot_hash(value):
    return sha256(canonical(value).encode('utf-8')).hexdigest()


def read(db, hold_id):
    row = db.execute('SELECT * FROM miet_checkout_contracts WHERE hold_id=?', (hold_id,)).fetchone()
    return dict(row) if row else None


def signature_png(data_url):
    prefix = 'data:image/png;base64,'
    if not isinstance(data_url, str) or not data_url.startswith(prefix) or len(data_url) > 56000:
        raise ValueError('Bitte eine gültige Unterschrift zeichnen.')
    try:
        raw = b64decode(data_url[len(prefix):], validate=True)
        if len(raw) > 40000 or not raw.startswith(b'\x89PNG\r\n\x1a\n'):
            raise ValueError()
        with PillowImage.open(BytesIO(raw)) as image:
            if image.format != 'PNG' or not (200 <= image.width <= 1200 and 60 <= image.height <= 400):
                raise ValueError()
            image.load()
            # A blank canvas, a solid block, and a single accidental tap are not signatures.
            rgba = image.convert('RGBA')
            marks = []
            for y in range(0, rgba.height, 2):
                for x in range(0, rgba.width, 2):
                    r, g, b, a = rgba.getpixel((x, y))
                    if a > 120 and max(r, g, b) < 170:
                        marks.append((x, y))
            if (len(marks) < 40 or len(marks) > (rgba.width * rgba.height // 4) // 5
                or max(x for x, _ in marks) - min(x for x, _ in marks) < 35
                or max(y for _, y in marks) - min(y for _, y in marks) < 8):
                raise ValueError()
        return raw
    except (ValueError, OSError, UnidentifiedImageError) as exc:
        raise ValueError('Bitte eine lesbare Unterschrift mit Maus oder Finger zeichnen.') from exc


def _eur(cents):
    return f'{cents / 100:,.2f}'.replace(',', 'X').replace('.', ',').replace('X', '.') + ' EUR'


def _slot(value):
    return datetime.fromisoformat(value).strftime('%d.%m.%Y, %H:%M Uhr')


def render_pdf(contract, signed_at, signature, document_hash, signature_record_hash, reference):
    """Render the confirmed contract once and keep its exact PDF bytes in the DB."""
    from reportlab.lib.pagesizes import A4
    from mos_booking.fleet import is_trailer_quote
    trailer = is_trailer_quote(contract)

    output = BytesIO()
    doc = SimpleDocTemplate(output, pagesize=A4, rightMargin=46, leftMargin=46,
                            topMargin=50, bottomMargin=52, title='MOS Mietvertrag')
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name='MOSBrand', parent=styles['Normal'], fontName='Helvetica-Bold',
                              fontSize=9, leading=12, textColor=colors.HexColor('#8b3500')))
    styles.add(ParagraphStyle(name='MOSBody', parent=styles['Normal'], fontSize=9.4, leading=14, spaceAfter=7))
    styles.add(ParagraphStyle(name='MOSSmall', parent=styles['Normal'], fontSize=8, leading=11, spaceAfter=5))
    styles.add(ParagraphStyle(name='MOSTitle', parent=styles['Heading1'], fontSize=20, leading=23, spaceAfter=12))
    styles.add(ParagraphStyle(name='MOSSection', parent=styles['Heading2'], fontSize=12, leading=15,
                              spaceBefore=12, spaceAfter=7))
    styles.add(ParagraphStyle(name='MOSTest', parent=styles['Normal'], alignment=TA_CENTER,
                              fontSize=10, leading=13, textColor=colors.HexColor('#a4311b'), spaceAfter=12))

    def para(value, style='MOSBody'):
        return Paragraph(escape(str(value)).replace('\n', '<br/>'), styles[style])

    story = [para(contract['offer_name'].upper(), 'MOSBrand'), para('Mietvertrag', 'MOSTitle')]
    if contract['test_only']:
        story.append(para('TESTDOKUMENT - KEIN ECHTER MIETVERTRAG', 'MOSTest'))
    story += [
        para('Vermieter und Vertragspartner ist ' + contract['lessor_name'] + ', ' + contract['lessor_address'] +
             '. "Autovermietung MOS" ist nur die Bezeichnung des Mietangebots und keine eigene Vertragspartei.'),
        para('Buchungsreferenz: ' + reference, 'MOSSmall'),
        para('Vertragsparteien', 'MOSSection'),
        para('Vermieter: ' + contract['lessor_name'] + ', ' + contract['lessor_address']),
        para('Sitz: ' + REGISTERED_SEAT + ' · Registergericht: ' + REGISTER_COURT +
             ' · Handelsregister: ' + REGISTER_NUMBER +
             ' · Geschäftsführer: ' + MANAGING_DIRECTOR, 'MOSSmall'),
        para('Mieter: ' + contract['customer_name'] + ' · ' + contract['customer_email']),
    ]
    if contract.get('customer_contact_policy') == CONTACT_POLICY:
        birthday = datetime.strptime(contract['customer_birthdate'], '%Y-%m-%d').strftime('%d.%m.%Y')
        story.append(para('Telefon des Mieters: ' + contract['customer_phone'] +
                          ' · Geburtsdatum: ' + birthday))
    if 'lessor_email' in contract and 'lessor_phone' in contract:
        story.append(para('Kontakt des Vermieters: ' + contract['lessor_email'] +
                          ' · Telefon ' + contract['lessor_phone']))
    story.append(para('Fahrzeug und Zahlung', 'MOSSection'))
    rows = [
        ('Fahrzeug', contract['vehicle_name']),
        ('Kennzeichen', contract['vehicle_plate'] or 'Wird vor Übergabe mitgeteilt'),
        ('FIN', contract['vehicle_vin'] or 'Wird vor Übergabe mitgeteilt'),
        ('Abholung', _slot(contract['start_slot'])),
        ('Rückgabe', _slot(contract['end_slot'])),
        ('Mietdauer / Tagessatz', f"{contract['days']} Miettag(e) / {_eur(contract['daily_cents'])}"),
        ('Mietpreis inkl. MwSt.', _eur(contract['rental_cents'])),
    ]
    if trailer:
        rows += [('Zulässiges Gesamtgewicht', '3.000 kg'), ('Ladefläche', '4,06 × 2,00 m'),
                 ('Ausführung', 'Tandem, 2 Achsen, mit Rampen')]
    onsite = contract.get('payment_method') == 'onsite'
    if onsite:
        pickup_text = contract.get('pickup_payment_note')
        if not pickup_text:
            pickup_text = ('Vor Ort bei Abholung. Mietpreis und Kaution können bar bezahlt werden.'
                           if contract.get('cash_at_pickup') is True else 'Vor Ort bei Abholung')
        rows += [
            ('Zahlungsart', pickup_text),
            ('Rückzahlbare Kaution', _eur(contract['deposit_cents'])),
            ('Bei Buchung online gezahlt', _eur(0)),
            ('Bei Übergabe fällig', _eur(contract['rental_cents'] + contract['deposit_cents'])),
        ]
    elif contract.get('deposit_authorized_cents', 0):
        deferred = contract.get('deposit_timing') == 'before_pickup'
        rows += [
            ('Kaution vor Abholung online reservieren' if deferred else 'Kaution auf Kreditkarte reserviert',
             _eur(contract['deposit_authorized_cents']) + ' - keine Abbuchung'
             + ('; frühestens zwölf Stunden vor Abholung auf einer Kreditkarte. '
                'Eine gültige Kartenreservierung ist Voraussetzung für die Fahrzeugübergabe.' if deferred else '')),
            ('Zahlbetrag (nur Miete)', _eur(contract['amount_cents'])),
        ]
    else:
        rows += [
            ('Rückzahlbare Kaution', _eur(contract['deposit_cents'])),
            ('Kaution im Zahlbetrag', _eur(contract['deposit_charged_cents'])),
            ('Vorgesehener Zahlbetrag', _eur(contract['amount_cents'])),
        ]
        if contract.get('long_rental_deposit_policy')=='paid_at_booking_v1':
            rows += [('Kautionszahlung bei Buchung',
                      '500 EUR werden zusammen mit der Miete bezahlt; keine zusätzliche Kartenreservierung vor Abholung.'),
                     ('Kautionserstattung',
                      'Nach dokumentierter unbeanstandeter Rückgabe veranlassen wir die vollständige Erstattung '
                      'spätestens binnen zwei Werktagen auf das ursprünglich verwendete Zahlungsmittel. '
                      'Die Bank kann die Gutschrift später anzeigen.')]
    rows += [('Vertragliche Selbstbeteiligung', _eur(contract['deductible_cents']))]
    if not trailer:
        rows += [('Freikilometer', str(contract['included_km']) + ' km'),
                 ('Mehrkilometer', _eur(contract['extra_km_cents']) + ' pro km')]
    table = Table([[para(k, 'MOSSmall'), para(v, 'MOSSmall')] for k, v in rows], colWidths=[185, 300], hAlign='LEFT')
    table.setStyle(TableStyle([('VALIGN', (0, 0), (-1, -1), 'TOP'), ('ROWBACKGROUNDS', (0, 0), (-1, -1), [colors.white, colors.HexColor('#f5f3ee')]),
                               ('LEFTPADDING', (0, 0), (-1, -1), 7), ('RIGHTPADDING', (0, 0), (-1, -1), 7),
                               ('TOPPADDING', (0, 0), (-1, -1), 4), ('BOTTOMPADDING', (0, 0), (-1, -1), 4)]))
    story.append(table)
    if trailer:
        story.append(para('Bei der persönlichen Übergabe werden die erforderliche Fahrberechtigung, '
                          'das geeignete Zugfahrzeug und der Zustand des Anhängers geprüft. '
                          'Die zulässigen Gewichte und die sichere Beladung sind einzuhalten.', 'MOSBody'))
        from mos_booking.trailer_terms import EARLY_PERFORMANCE_TEXT
        story.append(para('Erklärung zum möglichen Mietbeginn während der Widerrufsfrist', 'MOSSection'))
        story.append(para(('Ausdrücklich bestätigt: ' + EARLY_PERFORMANCE_TEXT)
                          if contract['trailer_early_performance'] else 'Nicht bestätigt.'))
    if 'vehicle_damage_policy' in contract:
        from mos_damage_document import damage_flowables
        story += damage_flowables(contract['previous_damage_snapshot'], heading_style=styles['MOSSection'],
                                  body_style=styles['MOSBody'], small_style=styles['MOSSmall'])
    story += [para('Vereinbarte Mietbedingungen', 'MOSSection'),
        para('Version ' + contract['terms_version'] + ' - diese Fassung wurde vor der Zahlung angezeigt und unterschrieben.', 'MOSSmall')]
    terms_blocks = contract['terms_text'].split('\n')
    keep_heading = False
    for index, block in enumerate(terms_blocks):
        if block.strip():
            paragraph = para(block)
            # Plain-text headings are short, standalone lines without a final
            # sentence mark. Keep any following blank spacers in the same chain
            # so a heading cannot be left behind at the foot of a page.
            stripped = block.strip()
            keep_heading = (len(stripped) <= 110
                            and not re.search(r'[.!?]["\u201d\u00bb)]?$', stripped)
                            and any(line.strip() for line in terms_blocks[index + 1:]))
            paragraph.keepWithNext = keep_heading
            story.append(paragraph)
        else:
            spacer = Spacer(1, 5)
            spacer.keepWithNext = keep_heading
            story.append(spacer)
    local_time = datetime.fromisoformat(signed_at).astimezone(ZoneInfo('Europe/Berlin')).strftime('%d.%m.%Y, %H:%M:%S %Z')
    sig_width, sig_height = PillowImage.open(BytesIO(signature)).size
    rendered_width = min(185, sig_width * 0.6)
    rendered_height = rendered_width * sig_height / sig_width
    story.append(KeepTogether([
        para('Digitale Unterschrift des Mieters', 'MOSSection'),
        para(('Der Mieter hat die angezeigten Vertragsbedingungen vor der verbindlichen Buchung mit Maus oder Finger unterschrieben. '
              'Mietpreis und Kaution werden bei der Übergabe fällig. ' if onsite else
              'Der Mieter hat die angezeigten Vertragsbedingungen vor der Zahlung mit Maus oder Finger unterschrieben. '
              'Die Buchungsbestätigung dokumentiert die anschließende Zahlung. ') +
             'Diese einfache elektronische Unterschrift ist keine qualifizierte elektronische Signatur.', 'MOSSmall'),
        Image(BytesIO(signature), width=rendered_width, height=rendered_height),
        para(contract['customer_name'] + ' · ' + local_time, 'MOSSmall'),
        para('Vertragsdaten SHA-256: ' + document_hash, 'MOSSmall'),
        para('Unterschriftsnachweis SHA-256: ' + signature_record_hash, 'MOSSmall'),
    ]))

    def footer(canvas, document):
        canvas.saveState()
        canvas.setStrokeColor(colors.HexColor('#dedbd5'))
        canvas.line(46, 40, A4[0] - 46, 40)
        canvas.setFont('Helvetica', 7.5)
        canvas.drawString(46, 28, contract['lessor_name'] + ' | ' + reference)
        canvas.drawRightString(A4[0] - 46, 28, f'Seite {document.page}')
        canvas.restoreState()

    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return output.getvalue()


def presign_quote(quote, customer, data_url):
    """Validate the drawn signature before reserving inventory or opening Stripe."""
    _require_trailer_consent(quote)
    signature = signature_png(data_url)
    prepared = {**quote, 'accepted_terms': True}
    contract = snapshot({'quote': prepared, 'customer': customer})
    prepared['signature_png_base64'] = b64encode(signature).decode('ascii')
    prepared['signed_at'] = datetime.now(timezone.utc).isoformat()
    prepared['signed_contract_hash'] = snapshot_hash(contract)
    prepared['signature_record_hash'] = signature_record_hash(
        prepared['signed_contract_hash'], prepared['signed_at'], signature)
    return prepared


def signature_record_hash(contract_hash, signed_at, signature):
    """Bind the signed version, signature bytes and exact signing instant together."""
    return snapshot_hash({'contract_sha256': contract_hash, 'signed_at': signed_at,
                          'signature_sha256': sha256(signature).hexdigest()})


def signed_payload(payload):
    """Check that a hold still contains the exact signed pre-payment snapshot."""
    quote = payload['quote']
    _require_trailer_consent(quote)
    if not quote.get('signature_png_base64') or not quote.get('signed_at'):
        raise ValueError('Bitte das Buchungsangebot vor der Zahlung unterschreiben.')
    signature = signature_png('data:image/png;base64,' + quote['signature_png_base64'])
    signed_at = datetime.fromisoformat(quote['signed_at'])
    if signed_at.tzinfo is None:
        raise ValueError('Zeitpunkt der Unterschrift fehlt.')
    contract = snapshot(payload)
    digest = snapshot_hash(contract)
    if quote.get('signed_contract_hash') != digest:
        raise ValueError('Der unterschriebene Vertrag stimmt nicht mit der Buchung überein.')
    if quote.get('signature_record_hash') != signature_record_hash(digest, quote['signed_at'], signature):
        raise ValueError('Der Unterschriftsnachweis stimmt nicht mit der Buchung überein.')
    return contract, digest, signature


def _require_trailer_consent(quote):
    from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy
    validate_vehicle_policy(quote)
    if is_trailer_quote(quote) and (quote.get('trailer_early_performance') is not True
                                   or quote.get('trailer_early_performance_required') is not True):
        raise ValueError('Bitte den möglichen Mietbeginn während der Widerrufsfrist ausdrücklich verlangen und bestätigen.')


def finalize(portal, hold_id):
    """A confirmed rental gets exactly one immutable copy of its pre-signed terms."""
    db = portal.get_db()
    try:
        if not portal.USE_POSTGRES:
            db.execute('BEGIN IMMEDIATE')
        suffix = ' FOR UPDATE' if portal.USE_POSTGRES else ''
        row = db.execute('SELECT * FROM miet_checkout_holds WHERE id=?' + suffix, (hold_id,)).fetchone()
        if not row:
            raise ValueError('Buchung nicht gefunden.')
        hold = dict(row)
        existing = read(db, hold_id)
        if existing:
            from mos_contract_delivery import enqueue
            enqueue(db, hold, json.loads(existing['contract_json']), existing['pdf_sha256'])
            db.commit()
            return existing
        payload = json.loads(hold['payload'])
        from mos_contract_delivery import confirmed_order
        if not hold['mietvorgang_id'] or not confirmed_order(
                hold['status'], hold['payment_intent'], payload['quote'], hold.get('grund') == 'onsite_cancelled'):
            return None
        if not payload['quote'].get('signature_png_base64'):
            return None  # Historic in-flight holds are not reinterpreted as pre-signed.
        contract, digest, signature = signed_payload(payload)
        signed_at = payload['quote']['signed_at']
        pdf = render_pdf(contract, signed_at, signature, digest,
                         payload['quote']['signature_record_hash'], hold_id)
        db.execute('''INSERT INTO miet_checkout_contracts
            (hold_id,contract_json,contract_sha256,signer_name,signed_at,signature_png_base64,pdf_base64,pdf_sha256)
            VALUES (?,?,?,?,?,?,?,?)''',
            (hold_id, canonical(contract), digest, contract['customer_name'], signed_at,
             payload['quote']['signature_png_base64'], b64encode(pdf).decode('ascii'), sha256(pdf).hexdigest()))
        from mos_contract_delivery import enqueue
        enqueue(db, hold, contract, sha256(pdf).hexdigest())
        db.commit()
        return read(db, hold_id)
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()

"""Pure PDF rendering of documented vehicle damage and the handover annex."""

from base64 import b64encode
from datetime import datetime
from io import BytesIO
import re
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.platypus import Image, KeepTogether, Paragraph, SimpleDocTemplate, Spacer


EMPTY_DAMAGE_TEXT = ('Für dieses Fahrzeug sind keine Vorschäden dokumentiert. '
                     'Dies ist keine Zusicherung der Schadenfreiheit.')
DAMAGE_NOTE = ('Die folgenden Einträge beschreiben den dokumentierten Fahrzeugzustand. '
               'Sie begründen keine Haftungszuweisung und keine zusätzliche Zahlung.')


def damage_flowables(snapshot, *, heading_style, body_style, small_style):
    from mos_vehicle_damage import normalize_snapshot
    damage = normalize_snapshot(snapshot)
    title = Paragraph('Dokumentierte Vorschäden', heading_style)
    title.keepWithNext = True
    if not damage:
        return [title, Paragraph(escape(EMPTY_DAMAGE_TEXT), body_style)]
    story = [title, Paragraph(escape(DAMAGE_NOTE), body_style)]
    for number, item in enumerate(damage, 1):
        position = Paragraph(f"<b>{number}. {escape(item['position'])}</b>", body_style)
        position.keepWithNext = True
        stamp = datetime.fromisoformat(item['recorded_at']).astimezone(ZoneInfo('Europe/Berlin'))
        story += [KeepTogether([position,
            Paragraph(escape(item['description']).replace('\n', '<br/>'), body_style),
            Paragraph(escape(f"Dokumentiert am {stamp:%d.%m.%Y um %H:%M Uhr} · Eintrag {item['id']}"), small_style)]), Spacer(1, 5)]
    return story


def _text(document, key, *, max_length=200):
    value = document.get(key)
    if (not isinstance(value, str) or not value.strip() or len(value) > max_length
            or any(ord(char) < 32 for char in value)):
        raise ValueError('Die Übergabeanlage benötigt vollständige Vertrags- und Protokolldaten.')
    return value.strip()


def _time(value):
    try:
        result = datetime.fromisoformat(value)
        if result.tzinfo is None or result.utcoffset() is None:
            raise ValueError()
        return result.astimezone(ZoneInfo('Europe/Berlin')).strftime('%d.%m.%Y um %H:%M:%S Uhr')
    except (ValueError, TypeError):
        raise ValueError('Die Übergabeanlage benötigt einen eindeutigen Zeitpunkt mit Zeitzone.') from None


def render_handover_damage_pdf(document, signaturebytes=None):
    """Render only supplied frozen data; never fetch, sign, save or send a file."""
    from mos_vehicle_damage import POLICY, normalize_snapshot, snapshot_hash
    from mos_mileage import odometer
    from mos_booking.fleet import is_trailer_quote, validate_vehicle_policy
    if not isinstance(document, dict) or document.get('policy') != POLICY:
        raise ValueError('Unbekannte Fassung der Vorschäden-Übergabeanlage.')
    validate_vehicle_policy(document)
    trailer = is_trailer_quote(document)
    if trailer:
        from mos_public_contract import validate_trailer_spec
        validate_trailer_spec(document.get('trailer_spec'))
    current = normalize_snapshot(document.get('previous_damage_snapshot'))
    booked = normalize_snapshot(document.get('signed_previous_damage_snapshot'))
    current_hash = snapshot_hash(current)
    if (document.get('previous_damage_sha256') != current_hash
            or type(document.get('needs_signature')) is not bool
            or document['needs_signature'] != (current_hash != snapshot_hash(booked))):
        raise ValueError('Vorschädenliste und Unterschriftsanforderung der Übergabeanlage passen nicht zusammen.')
    contract_hash = _text(document, 'contract_sha256', max_length=64)
    if not re.fullmatch(r'[0-9a-f]{64}', contract_hash):
        raise ValueError('Der Übergabeanlage fehlt die eindeutige Referenz auf den gebuchten Mietvertrag.')
    for key in ('vehicle_id', 'rental_id'):
        if type(document.get(key)) is not int or document[key] <= 0:
            raise ValueError('Die Übergabeanlage gehört zu keinem eindeutigen Fahrzeug und Mietvorgang.')
    hold_id = _text(document, 'hold_id')
    customer = _text(document, 'customer_name', max_length=150)
    vehicle = _text(document, 'vehicle_name')
    operator = _text(document, 'operator_name', max_length=100)
    plate = document.get('vehicle_plate') or 'Nicht angegeben'
    if not isinstance(plate, str) or len(plate) > 40 or any(ord(char) < 32 for char in plate):
        raise ValueError('Das Fahrzeugkennzeichen der Übergabeanlage muss geprüft werden.')
    if trailer:
        if document.get('handover_odometer_km') is not None:
            raise ValueError('Für den Anhänger darf kein Kilometerstand erfunden werden.')
        kilometers = None
    else:
        kilometers = odometer(document.get('handover_odometer_km'), label='Übergabe')
    reviewed = _time(document.get('reviewed_at'))
    needs_signature = document['needs_signature']
    if needs_signature:
        if not isinstance(signaturebytes, bytes) or not signaturebytes:
            raise ValueError('Die geänderte Vorschädenliste benötigt eine neue Unterschrift zur Übergabe.')
        from mos_public_contract import signature_png
        signaturebytes = signature_png('data:image/png;base64,' + b64encode(signaturebytes).decode('ascii'))
        if ('signature_png_base64' in document
                and document['signature_png_base64'] != b64encode(signaturebytes).decode('ascii')):
            raise ValueError('Die neue Unterschrift passt nicht zum eingefrorenen Übergabeprotokoll.')
        signed = _time(document.get('signed_at'))
    elif signaturebytes is not None:
        raise ValueError('Eine vorhandene Buchungsunterschrift darf nicht als neue Übergabe-Unterschrift verwendet werden.')

    body = ParagraphStyle('DamageBody', fontName='Helvetica', fontSize=9.5, leading=14, spaceAfter=7)
    small = ParagraphStyle('DamageSmall', parent=body, fontSize=7.8, leading=11, textColor=colors.HexColor('#515b64'))
    heading = ParagraphStyle('DamageHeading', parent=body, fontName='Helvetica-Bold', fontSize=12, leading=16, spaceBefore=12)
    title = ParagraphStyle('DamageTitle', parent=heading, fontSize=19, leading=23, spaceAfter=12)

    def p(value, style=body):
        return Paragraph(escape(str(value)).replace('\n', '<br/>'), style)

    story = [p('Übergabeprotokoll / Anlage zum Mietvertrag', title),
        p(f"Mietvorgang M-{document['rental_id']} · Buchung {hold_id}", small),
        p('Mieter: ' + customer), p(f"Fahrzeug: {vehicle} · Kennzeichen: {plate}"),
        p(f"Fahrzeug-ID: {document['vehicle_id']}" + ('' if trailer else f' · Kilometerstand bei Übergabe: {kilometers} km'), small),
        p(f'Persönliche Prüfung: {reviewed} · Verantwortliche Person: {operator}'),
        p('Bezug zum gebuchten Mietvertrag (SHA-256): ' + contract_hash, small)]
    if trailer:
        story.append(p('Anhänger: zulässiges Gesamtgewicht 3.000 kg; Ladefläche 4,06 × 2,00 m; '
                       'Tandem mit 2 Achsen und Rampen. Fahrberechtigung und geeignetes Zugfahrzeug werden persönlich geprüft.'))
    if document.get('signed_contract_at'):
        story.append(p('Ursprüngliche Vertragsunterschrift: ' + _time(document['signed_contract_at']), small))
    story += damage_flowables(current, heading_style=heading, body_style=body, small_style=small)
    story.append(p('Vorschädenliste SHA-256: ' + current_hash, small))
    if needs_signature:
        story += [p('Abweichung zur Vorschädenliste bei der Buchung', heading),
                  p('Die aktuell dokumentierte Liste unterscheidet sich von der bei der Buchung unterschriebenen Liste. '
                    'Die folgende neue Unterschrift bestätigt die Kenntnisnahme dieser Übergabeanlage. '
                    'Die ursprüngliche Buchungsunterschrift wird dafür nicht wiederverwendet.')]
        from PIL import Image as PillowImage
        with PillowImage.open(BytesIO(signaturebytes)) as image:
            width = min(210, image.width * 0.6)
            height = width * image.height / image.width
        story.append(KeepTogether([p('Neue Unterschrift des Mieters zur Übergabe', heading),
            Image(BytesIO(signaturebytes), width=width, height=height), p(customer + ' · ' + signed, small)]))
    else:
        story.append(p('Die Liste entspricht der bei der Buchung dokumentierten Fassung. '
                       'Eine zusätzliche Kundenunterschrift ist hierfür nicht erforderlich. '
                       'Die persönliche Prüfung wurde durch die oben genannte verantwortliche Person dokumentiert.'))
    story.append(p('Diese Anlage dokumentiert ausschließlich den festgestellten Zustand. '
                   'Sie stellt weder eine Anerkennung der Verursachung eines Schadens noch eine Zahlungsfreigabe dar.'))
    output = BytesIO()
    pdf = SimpleDocTemplate(output, pagesize=A4, leftMargin=46, rightMargin=46,
                            topMargin=46, bottomMargin=48, title='MOS Übergabeanlage')

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setFont('Helvetica', 7)
        canvas.setFillColor(colors.HexColor('#515b64'))
        canvas.drawString(46, 28, f"Übergabeanlage M-{document['rental_id']}")
        canvas.drawRightString(A4[0] - 46, 28, f'Seite {doc.page}')
        canvas.restoreState()

    pdf.build(story, onFirstPage=footer, onLaterPages=footer)
    return output.getvalue()

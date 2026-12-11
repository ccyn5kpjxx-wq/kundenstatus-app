"""Controlled trailer edition of the existing rental terms, never a car appendix.

Unknown car clauses fail closed. Common payment/cancellation paragraphs are
preserved from the supplied edition; insurance promises are not transferred.
Statutory notice sources: EGBGB Anlage 1/2, BGB §§ 355, 356, 357a
(gesetze-im-internet.de, checked 2026-12-11). No legal-approval assertion.
"""

from hashlib import sha256
import re


WITHDRAWAL_URL = 'https://kundenstatus-app.onrender.com/mieten/widerrufen'
EARLY_PERFORMANCE_TEXT = (
    'Ich verlange und stimme zu, dass die Vermietung zum vereinbarten Abholtermin auch vor Ablauf '
    'der Widerrufsfrist beginnt, falls dieser Termin in die Widerrufsfrist fällt. Mir ist bekannt, '
    'dass mein Widerrufsrecht erst bei vollständiger Vertragserfüllung durch den Vermieter erlischt. '
    'Widerrufe ich vorher, schulde ich bei Vorliegen der gesetzlichen Voraussetzungen einen '
    'angemessenen anteiligen Wertersatz für die bis zum Widerruf erbrachte Leistung.'
)


def _replace(text, old, new):
    if text.count(old) != 1:
        raise ValueError('Die Anhänger-Mietbedingungen müssen anhand der aktuellen Ausgangsfassung geprüft werden.')
    return text.replace(old, new, 1)


def terms_for_trailer(base_text):
    """Return a coherent, deterministic trailer edition or require manual review."""
    if not isinstance(base_text, str) or not base_text.strip():
        raise ValueError('Die vollständigen Mietbedingungen für den Anhänger fehlen.')
    source = base_text.replace('\r\n', '\n').strip()
    paragraphs = source.split('\n\n')
    headings = [p for p in paragraphs if re.match(r'^\d ', p)]
    expected = ['1 Fahrzeug Preise und Buchung', '2 Mietzeit Übergabe und Rückgabe',
                '3 Zahlung Kaution und Fahrzeug', '4 Stornierung und gesetzliche Rechte',
                '5 Versicherungs- und Haftungsblatt für Hyundai i10, Hyundai KONA und Fiat Doblò XL',
                '6 Versicherungs- und Haftungsblatt für den Fiat Ducato Kastenwagen']
    if headings != expected:
        raise ValueError('Die Gliederung der Anhänger-Mietbedingungen muss geprüft werden.')
    insurance_start = paragraphs.index(expected[4])
    suffix = '\n\n'.join(paragraphs[insurance_start:])
    if sha256(suffix.encode('utf-8')).hexdigest() != '5a92cef79b6650ad180d662ede106b20e9671d5e71aee53f390e712a31e544c3':
        raise ValueError('Geänderte Fahrzeug-Versicherungsblätter erfordern eine Prüfung der Anhängerfassung.')
    source = '\n\n'.join(paragraphs[:insurance_start])
    contact = re.search(r'Sie erreichen uns per E-Mail unter ([^\s]+) und telefonisch unter ([+.\d ()/-]+)\. Die Vertragssprache ist Deutsch\.', source)
    merchant = re.search(r'Vermieter und Vertragspartner ist (.+?)\. Autovermietung MOS ist', source)
    if not contact or not merchant or not merchant[1].startswith('die Gärtner GmbH Karosserie + Lack, '):
        raise ValueError('Vermieter und Kontakt für die Widerrufsbelehrung müssen geprüft werden.')
    recipient = merchant[1][4:]
    email, phone = contact[1], contact[2]
    source = _replace(source, paragraphs[0], 'Mietbedingungen für Anhängermieten\nAutovermietung MOS\nAnhängerfassung 1')
    source = _replace(source,
        'Diese Bedingungen betreffen die Tagesmiete des im Buchungsangebot bezeichneten Hyundai i10, Hyundai KONA, Fiat Doblò XL oder Fiat Ducato Kastenwagen für einen festen Zeitraum.',
        'Diese Bedingungen betreffen die Tagesmiete des im Buchungsangebot bezeichneten Eduard 4020 GD Autotransport-Anhängers für einen festen Zeitraum.')
    source = _replace(source, 'Gesamtmietpreis, Freikilometer, Mehrkilometerpreis, Kaution', 'Gesamtmietpreis, Kaution')
    tariff = next((p for p in paragraphs if p.startswith('Tarife und enthaltene Kilometer\n')), '')
    marker = 'Alle genannten Preise enthalten die Umsatzsteuer.'
    if tariff.count(marker) != 1:
        raise ValueError('Der Anhängertarif muss vor der Buchung geprüft werden.')
    source = _replace(source, tariff,
        'Tarif und Anhängerdaten\nDer Eduard 4020 GD kostet 70 € je berechnetem Miettag von 24 Stunden. '
        'Zulässiges Gesamtgewicht: 3.000 kg. Ladefläche: 4,06 × 2,00 m. Tandem-Anhänger mit zwei Achsen und Rampen. '
        'Das zulässige Gesamtgewicht ist keine Nutzlastangabe. Für diesen Anhänger gibt es keine Kilometerabrechnung und keine Tankregelung. '
        + marker + tariff.split(marker, 1)[1])
    km = next((p for p in paragraphs if p.startswith('Je berechnetem Miettag sind 150 Kilometer enthalten.')), '')
    source = _replace(source, '\n\n' + km, '')
    source = _replace(source,
        'Sie müssen mindestens 21 Jahre alt sein und einen gültigen, in Deutschland anerkannten Führerschein der Klasse B besitzen. Bringen Sie Führerschein und amtlichen Lichtbildausweis im Original mit.',
        'Sie müssen mindestens 21 Jahre alt sein. Bei der Abholung prüfen wir Ihre für die konkrete Fahrzeugkombination erforderliche, in Deutschland anerkannte Fahrberechtigung und die Eignung des Zugfahrzeugs. '
        'Bringen Sie Führerschein und amtlichen Lichtbildausweis im Original mit. Zulässige Anhänge-, Gesamt- und Achslasten sowie die sichere Beladung und Befestigung sind einzuhalten.')
    source = _replace(source,
        'Bei Übergabe und Rückgabe dokumentieren wir gemeinsam Fahrzeugzustand, vorhandene Schäden, Kilometerstand und Tankfüllung mit Protokoll und Fotos.',
        'Bei Übergabe und Rückgabe dokumentieren wir gemeinsam Anhängerzustand, vorhandene Schäden, Rampen und Zubehör mit Protokoll und Fotos.')
    source = _replace(source, ' Beispiel: Beim i10 ergeben 60 Minuten Verspätung insgesamt 30 berechnete Minuten und 0,81 €.', '')
    source = _replace(source,
        'Bei Rückgabe feststellbare Zusatzkosten, beispielsweise tatsächlich gefahrene Mehrkilometer oder eine notwendige Nachbetankung, werden gesondert und nachvollziehbar ausgewiesen.',
        'Berechtigte, bei Rückgabe feststellbare Zusatzkosten werden gesondert und nachvollziehbar ausgewiesen.')
    for prefix, digest in (
        ('Versicherung und 1.000 € Selbstbeteiligung\n', '628b27ab603bd08bf2620a6202e719db7a0a9df08f61182592ac1fda3e2cd74f'),
        ('Die vertragliche Kundenregel ist von den Selbstbehalten', '0afd110cf979a665567ff2bdad8c749466c86bd322beff3151192d363310d325')):
        block = next((p for p in paragraphs if p.startswith(prefix)), '')
        if sha256(block.encode('utf-8')).hexdigest() != digest:
            raise ValueError('Die Abgrenzung der Pkw-Versicherung zur Anhängermiete muss geprüft werden.')
        source = _replace(source, '\n\n' + block, '')
    fuel = next((p for p in paragraphs if p.startswith('Vollgetankt übernehmen und zurückgeben\n')), '')
    source = _replace(source, '\n\n' + fuel, '')
    withdrawal = next((p for p in paragraphs if p.startswith('Kein gesetzlicher Widerruf bei festem Mietzeitraum\n')), '')
    source = _replace(source, withdrawal,
        'Gesetzliches Widerrufsrecht und vertragliche Stornierung\nBei dieser online geschlossenen Anhängermiete steht Verbrauchern das nachfolgend erläuterte gesetzliche Widerrufsrecht zu. '
        'Die vorstehenden vertraglichen Stornoregeln schränken dieses Recht nicht ein. Bei einem wirksamen gesetzlichen Widerruf fällt der vertragliche pauschalierte Ausfallersatz von 10 % nicht an.')
    # Do not silently leave any car-specific promise in a future source edition.
    if re.search(r'Hyundai|Doblò|Ducato|\bi10\b|Klasse B|BGV|Vollkasko|Teilkasko|Freikilometer|Mehrkilometer|Kilometerstand|Kilometerstände|Tankfüllung|vollgetankt|Nachbetankung|Kraftstoff|Tankservicegebühr|§ 312g', source, re.I):
        raise ValueError('Nicht übertragbare Pkw-Regeln in der Anhängerfassung: Bedingungen bitte prüfen.')
    source = _replace(source, '\n\n4 Stornierung und gesetzliche Rechte', '''

Vermietungsschutz und Ihre vertragliche Selbstbeteiligung beim Anhänger
Für diesen Anhänger besteht laut Betreiberbestätigung gewerblicher Vermietungsschutz bei BGV. Damit werden keine bestimmten Versicherungs-Deckungssummen oder einzelnen Deckungsarten zugesagt. Die folgende vertragliche Kundenregel ist von etwaigen Selbstbehalten des Vermieters gegenüber dem Versicherer zu unterscheiden.

Für einfach fahrlässig verursachte Unfallschäden am Mietanhänger bei vertragsgemäßem Gebrauch begrenzen wir unsere eigenen berechtigten Schadenersatzansprüche gegen Sie auf höchstens 1.000 € je Schadenereignis. Diese Regel begründet weder eine verschuldensunabhängige Haftung noch eine Schadenpauschale.

Wir berechnen höchstens den rechtlich geschuldeten, nachgewiesenen und noch nicht anderweitig ausgeglichenen Schaden. Leistungen des Versicherers oder eines ersatzpflichtigen Dritten für denselben Schaden werden angerechnet; eine doppelte Erstattung verlangen wir nicht. Die 1.000 € werden nicht pauschal zusätzlich zu einem Selbstbehalt des Vermieters berechnet und nicht automatisch mit der Kaution verrechnet oder von der Karte abgebucht.

Für vorsätzlich oder grob fahrlässig verursachte Schäden enthält diese Vereinbarung keinen pauschalen Haftungsverzicht. Ob und in welcher Höhe in solchen oder anderen nicht von der vorstehenden Begrenzung erfassten Fällen Ansprüche bestehen, richtet sich nach der jeweiligen rechtlichen Grundlage und der Prüfung des Einzelfalls. Die 1.000 € sind keine allgemeine Haftungsobergrenze für sämtliche Schadenfälle.

4 Stornierung und gesetzliche Rechte''')
    notice = f'''5 Widerrufsbelehrung für Verbraucher

Widerrufsrecht
Sie haben das Recht, binnen vierzehn Tagen ohne Angabe von Gründen diesen Vertrag zu widerrufen.
Die Widerrufsfrist beträgt vierzehn Tage ab dem Tag des Vertragsabschlusses.

Um Ihr Widerrufsrecht auszuüben, müssen Sie uns ({recipient}, Telefon {phone}, E-Mail {email}) mittels einer eindeutigen Erklärung (z. B. ein mit der Post versandter Brief oder eine E-Mail) über Ihren Entschluss, diesen Vertrag zu widerrufen, informieren. Sie können dafür das beigefügte Muster-Widerrufsformular verwenden, das jedoch nicht vorgeschrieben ist.

Sie können Ihr Widerrufsrecht auch online unter {WITHDRAWAL_URL} ausüben. Wenn Sie diese Online-Funktion nutzen, übermitteln wir Ihnen auf einem dauerhaften Datenträger (z. B. durch eine E-Mail) unverzüglich eine Eingangsbestätigung mit Informationen zum Inhalt der Widerrufserklärung sowie dem Datum und der Uhrzeit ihres Eingangs.

Zur Wahrung der Widerrufsfrist reicht es aus, dass Sie die Mitteilung über die Ausübung des Widerrufsrechts vor Ablauf der Widerrufsfrist absenden.

Folgen des Widerrufs
Wenn Sie diesen Vertrag widerrufen, haben wir Ihnen alle Zahlungen, die wir von Ihnen erhalten haben, einschließlich der Lieferkosten (mit Ausnahme der zusätzlichen Kosten, die sich daraus ergeben, dass Sie eine andere Art der Lieferung als die von uns angebotene, günstigste Standardlieferung gewählt haben), unverzüglich und spätestens binnen vierzehn Tagen ab dem Tag zurückzuzahlen, an dem die Mitteilung über Ihren Widerruf dieses Vertrags bei uns eingegangen ist.

Für diese Rückzahlung verwenden wir dasselbe Zahlungsmittel, das Sie bei der ursprünglichen Transaktion eingesetzt haben, es sei denn, mit Ihnen wurde ausdrücklich etwas anderes vereinbart; in keinem Fall werden Ihnen wegen dieser Rückzahlung Entgelte berechnet.

Haben Sie verlangt, dass die Dienstleistungen während der Widerrufsfrist beginnen sollen, so haben Sie uns einen angemessenen Betrag zu zahlen, der dem Anteil der bis zu dem Zeitpunkt, zu dem Sie uns von der Ausübung des Widerrufsrechts hinsichtlich dieses Vertrags unterrichten, bereits erbrachten Dienstleistungen im Vergleich zum Gesamtumfang der im Vertrag vorgesehenen Dienstleistungen entspricht.

Besonderer Hinweis zum vorzeitigen Leistungsbeginn
Ein Beginn der Vermietung innerhalb der Widerrufsfrist setzt Ihr ausdrückliches Verlangen und Ihre ausdrückliche Zustimmung voraus. Bei einem entgeltlichen Vertrag erlischt Ihr Widerrufsrecht erst mit vollständiger Erbringung der Dienstleistung, wenn Sie vor Leistungsbeginn ausdrücklich dem Beginn vor Ablauf der Widerrufsfrist zugestimmt und Ihre Kenntnis vom Erlöschen bei vollständiger Vertragserfüllung durch uns bestätigt haben. Ein bloßer Buchungs- oder Abholtermin lässt Ihr Widerrufsrecht nicht entfallen. Ein anteiliger Wertersatz setzt das ausdrückliche Verlangen und die gesetzlich erforderliche Information voraus.

6 Muster-Widerrufsformular

(Wenn Sie den Vertrag widerrufen wollen, dann füllen Sie bitte dieses Formular aus und senden Sie es zurück.)

An {recipient}, E-Mail {email}:

Hiermit widerrufe(n) ich/wir (*) den von mir/uns (*) abgeschlossenen Vertrag über den Kauf der folgenden Waren (*)/die Erbringung der folgenden Dienstleistung (*):

__________________________________________________

Bestellt am (*)/erhalten am (*): ____________________

Name des/der Verbraucher(s): ______________________

Anschrift des/der Verbraucher(s): _________________

Unterschrift des/der Verbraucher(s) (nur bei Mitteilung auf Papier): ____________________

Datum: ____________________

(*) Unzutreffendes streichen.'''
    return source + '\n\n' + notice

"""Synthetic trailer terms, signed documents and customer/admin presentation."""
from base64 import b64encode
from copy import deepcopy
from datetime import datetime, timezone
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace
import sys
import unittest

from jinja2 import Environment, FileSystemLoader

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts'))
import mos_public_contract as contract
from mos_booking.trailer_terms import EARLY_PERFORMANCE_TEXT, terms_for_trailer
from mos_booking.fleet import LISTINGS
from mos_damage_document import render_handover_damage_pdf
from test_mos_contract_deposit import quote, signature
from test_mos_damage_documents import CUSTOMER, DAMAGE, annex_document, text
from werkstatt_kontakt import public_workshop_contact

SOURCE = (ROOT / 'scripts/fixtures/mos_trailer_terms_source.txt').read_text(encoding='utf-8')
SPEC = {'gross_weight_kg': 3000, 'bed_length_m': '4.06', 'bed_width_m': '2.00', 'axles': 2, 'ramps': True}


def trailer_quote():
    return {**quote(authorized=True), 'slug': 'eduard-4020', 'vehicle_kind': 'trailer',
            'lessor_address': contract.LESSOR_ADDRESS,
            'vehicle_name': LISTINGS['eduard-4020'], 'mileage_policy': 'not_applicable',
            'included_km': None, 'extra_km_cents': None, 'trailer_spec': deepcopy(SPEC),
            'daily_cents': 7000, 'rental_cents': 21000, 'amount_cents': 21000,
            'deposit_timing': 'before_pickup',
            'trailer_early_performance_required': True, 'trailer_early_performance': True,
            'terms_text': terms_for_trailer(SOURCE)}


def sign(q):
    return contract.presign_quote(q, CUSTOMER, 'data:image/png;base64,' + b64encode(signature()).decode())


class Elements(HTMLParser):
    def __init__(self, source):
        super().__init__(); self.elements = []; self.feed(source)

    def handle_starttag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))


class TrailerTermsTests(unittest.TestCase):
    def test_coherent_terms_preserve_common_financial_and_cancellation_rules(self):
        result = terms_for_trailer(SOURCE)
        self.assertEqual(result, terms_for_trailer(SOURCE.replace('\n', '\r\n')))
        for paragraph in SOURCE.strip().split('\n\n'):
            if paragraph.startswith(('So kommt der Vertrag zustande', 'Nach erfolgreicher Prüfung',
                    'Die Vertragskopie wird', '24-Stunden-Regel', 'Abholung und Rückgabe',
                    'Rückgabetermin und 30 Minuten', 'Onlinezahlung von', 'Kaution bei',
                    'Nach dokumentierter, unbeanstandeter', 'Besteht konkreter', 'Kostenlos bis',
                    'Ersparte Aufwendungen', 'Eine noch bestehende', 'Stornierung mitteilen',
                    'Ein Nichterscheinen', 'Wurde das Fahrzeug', 'Gesetzliche Haftung')):
                self.assertIn(paragraph, result)
        for forbidden in ('Hyundai', 'Doblò', 'Ducato', 'Klasse B', 'Vollkasko',
                          'Teilkasko', 'Mehrkilometer', 'Freikilometer', 'Tankfüllung', '§ 312g'):
            self.assertNotIn(forbidden, result)
        for fact in ('70 €', '3.000 kg', '4,06 × 2,00 m', 'keine Nutzlastangabe', 'Rampen'):
            self.assertIn(fact, result)
        self.assertEqual(result.count('BGV'), 1)
        for rule in ('laut Betreiberbestätigung gewerblicher Vermietungsschutz bei BGV',
                     'höchstens 1.000 € je Schadenereignis', 'keine Schadenpauschale',
                     'nicht automatisch mit der Kaution verrechnet', 'keine allgemeine Haftungsobergrenze'):
            self.assertIn(rule.replace('keine Schadenpauschale', 'noch eine Schadenpauschale'), result)

    def test_notice_model_and_early_service_explain_distinct_legal_effects(self):
        result = terms_for_trailer(SOURCE)
        for required in ('vierzehn Tage ab dem Tag des Vertragsabschlusses',
                         'Alte Neckarelzer Straße 18/1, 74821 Mosbach',
                         'info@auto-lackierzentrum.de', '+49 1522 7706694',
                         'https://kundenstatus-app.onrender.com/mieten/widerrufen',
                         'Eingangsbestätigung', 'dasselbe Zahlungsmittel',
                         'vollständiger Erbringung', 'anteiliger Wertersatz',
                         'Muster-Widerrufsformular', 'Unterschrift des/der Verbraucher(s)',
                         'pauschalierte Ausfallersatz von 10 % nicht an'):
            self.assertIn(required, result)

    def test_unknown_source_and_changed_insurance_fail_closed(self):
        for source in ('TESTENTWURF', SOURCE.replace('1 Fahrzeug Preise und Buchung', '1 Neue Gliederung'),
                       SOURCE.replace('BGV', 'anderer Versicherer'),
                       SOURCE + '\n\nNeue spezielle Pkw-Vollkaskozusage.',
                       SOURCE.replace('150 Kilometer enthalten', '200 Kilometer enthalten')):
            with self.subTest(source=source[:60]), self.assertRaises(ValueError):
                terms_for_trailer(source)

    def test_unhandled_car_paragraph_requires_review(self):
        source = SOURCE.replace('3 Zahlung Kaution und Fahrzeug',
                                'Zusätzliche Vollkasko für den Hyundai.\n\n3 Zahlung Kaution und Fahrzeug')
        with self.assertRaisesRegex(ValueError, 'Pkw-Regeln'):
            terms_for_trailer(source)


class TrailerDocumentTests(unittest.TestCase):
    def setUp(self):
        self.q = trailer_quote()

    def test_snapshot_binds_exact_policy_specs_and_consent(self):
        signed = sign(self.q)
        payload = {'quote': signed, 'customer': CUSTOMER}
        frozen, _, _ = contract.signed_payload(payload)
        for key in ('slug', 'vehicle_kind', 'mileage_policy', 'trailer_spec',
                    'trailer_early_performance', 'trailer_early_performance_required'):
            self.assertEqual(frozen[key], self.q[key])
        for changes in ({'slug': 'kona'}, {'included_km': 0}, {'extra_km_cents': 25},
                        {'trailer_spec': {**SPEC, 'gross_weight_kg': 2000}},
                        {'trailer_early_performance': False}, {'trailer_early_performance_required': False}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                contract.signed_payload({'quote': {**signed, **changes}, 'customer': CUSTOMER})

    def test_unsigned_preview_may_be_false_but_signing_requires_explicit_true(self):
        q = {**self.q, 'trailer_early_performance': False}
        self.assertIs(contract.snapshot({'quote': q, 'customer': CUSTOMER})['trailer_early_performance'], False)
        for value in (False, None, 'yes', 1):
            with self.subTest(value=value), self.assertRaises(ValueError):
                sign({**q, 'trailer_early_performance': value})

    def test_contract_pdf_has_specs_and_notice_without_car_requirements(self):
        q = sign(self.q)
        frozen, digest, png = contract.signed_payload({'quote': q, 'customer': CUSTOMER})
        pdf = contract.render_pdf(frozen, q['signed_at'], png, digest, q['signature_record_hash'], 'TRAILER-SYNTHETIC')
        output = text(pdf)
        for required in ('3.000 kg', '4,06', 'Widerrufsbelehrung', 'Muster-Widerrufsformular', 'Ausdrücklich bestätigt'):
            self.assertIn(required, output)
        for forbidden in ('Freikilometer', 'Mehrkilometer', 'Kilometerstand', 'Vollgetankt', 'Klasse B', 'Vollkasko', 'Teilkasko'):
            self.assertNotIn(forbidden, output)

    def test_trailer_annex_no_odometer_still_requires_fresh_damage_signature(self):
        document = {**annex_document(), 'slug': 'eduard-4020', 'vehicle_kind': 'trailer',
            'mileage_policy': 'not_applicable', 'trailer_spec': SPEC, 'handover_odometer_km': None}
        with self.assertRaisesRegex(ValueError, 'neue Unterschrift'):
            render_handover_damage_pdf(document)
        output = text(render_handover_damage_pdf(document, signature()))
        for value in ('3.000 kg', 'Rampen', DAMAGE[0]['description'], 'Neue Unterschrift des Mieters'):
            self.assertIn(value, output)
        self.assertNotIn('Kilometerstand', output)
        with self.assertRaises(ValueError):
            render_handover_damage_pdf({**document, 'handover_odometer_km': 0}, signature())

    def test_historical_car_snapshot_stays_exact(self):
        old = contract.snapshot({'quote': quote(authorized=False),
            'customer': {'name': 'Testkunde', 'email': 'test@example.invalid'}})
        self.assertEqual(contract.snapshot_hash(old), '65d7976149047741da131a8fabfb6b2ea4f0f2b22d4ee15495bb3a6a0f3b4d48')
        self.assertNotIn('vehicle_kind', old)
        self.assertNotIn('trailer_early_performance', old)


class TrailerPresentationTests(unittest.TestCase):
    def setUp(self):
        self.env = Environment(loader=FileSystemLoader(ROOT / 'templates'), autoescape=True)
        self.env.filters['mos_slot'] = lambda value: value
        self.env.globals.update(url_for=lambda endpoint, **kw: '/synthetic', csrf_field=lambda: '',
            session={'admin': True}, request=SimpleNamespace(args={}), get_flashed_messages=lambda **kw: [])
        self.common = {'booking_config': {}, 'config': {}, 'werkstatt_oeffentlich': public_workshop_contact()}

    def test_price_form_consent_unchecked_and_before_signature(self):
        q = trailer_quote()
        page = self.env.get_template('mos_public/quote.html').render(q=q, token='synthetic', prefill={},
            change_url='/synthetic', live=False, **self.common)
        element = [attrs for tag, attrs in Elements(page).elements if tag == 'input' and attrs.get('name') == 'trailer_early_performance'][0]
        self.assertIn('required', element); self.assertNotIn('checked', element)
        self.assertLess(page.index(EARLY_PERFORMANCE_TEXT), page.index('id="signature-pad"'))
        self.assertNotIn('None', page)
        self.assertNotIn('Freikilometer', page)
        self.assertNotIn('Mehrkilometer', page)

    def test_admin_handover_and_return_have_condition_not_odometer_or_fuel(self):
        q = trailer_quote()
        q.update(test_only=False, payment_method='onsite')
        base = {'id': 'synthetic', 'q': q, 'customer': CUSTOMER, 'account': {},
                'status': 'confirmed', 'contract_delivery_status': 'sent', 'deposit_status': '',
                'rental_id': 7, 'rental_status': 'aktiv', 'handover_odometer_km': None,
                'return_odometer_km': None, 'damage_context': None}
        for handed in ('', '2026-10-01T10:00:00+02:00'):
            page = self.env.get_template('mos_public/admin.html').render(holds=[{**base, 'handed_at': handed}],
                request=SimpleNamespace(args={}), live=True, slot_only=False, **self.common)
            inputs = [attrs.get('name') for tag, attrs in Elements(page).elements if tag == 'input']
            self.assertNotIn('odometer_km', inputs); self.assertNotIn('fuel_full', inputs)
            self.assertIn('condition_recorded', inputs)
            self.assertNotIn('data-mileage-preview', page)
            self.assertNotIn('None', page)
            if not handed:
                self.assertIn('geeignetes Zugfahrzeug', page)

    def test_invoice_uses_rental_amount_and_never_renders_null_mileage(self):
        from mos_mileage import calculate
        q = trailer_quote()
        page = self.env.get_template('mos_public/rental_invoice.html').render(quote=q,
            hold={'id': 'synthetic', 'mietvorgang_id': 7}, contract={'customer_name': CUSTOMER['name']},
            mileage=calculate(q, None, None), invoice_total_cents=21000, invoice=None,
            eligible=True, configured=True, billing={}, error='', mileage_error='', lock_reason='', live=True, **self.common)
        self.assertIn('210,00 €', page)
        self.assertIn('Anhängermiete', page)
        self.assertNotIn('None', page)
        self.assertNotIn('Kilometerstand', page)
        self.assertNotIn('Mehrkilometer', page)


if __name__ == '__main__':
    unittest.main()

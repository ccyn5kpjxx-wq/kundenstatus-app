"""Contact, age and signature regression; all data is disposable and offline."""

from base64 import b64encode
from datetime import datetime, timedelta, timezone
from html import unescape
from io import BytesIO
import json
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from pypdf import PdfReader

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts'))
from mos_customer_contact import CONTACT_POLICY, latest_birthdate, validate_customer_contact
import mos_public_contract as contract
from test_mos_contract_deposit import quote, signature


NOW = datetime(2026, 12, 11, 12, tzinfo=timezone.utc)
PICKUP = '2026-12-14T10:00:00+01:00'
CUSTOMER = {'name': 'Testkunde', 'email': 'test@example.invalid',
            'telefon': '+49 6261 1809260', 'geburtsdatum': '1980-02-29'}


class ContactValidationTests(unittest.TestCase):
    def validate(self, phone=CUSTOMER['telefon'], birthday=CUSTOMER['geburtsdatum'], pickup=PICKUP):
        return validate_customer_contact(phone, birthday, pickup, now=NOW)

    def test_normalizes_user_supplied_phone_and_keeps_iso_birthdate(self):
        self.assertEqual(self.validate('  +49  6261 1809260  '),
                         {'telefon': '+49 6261 1809260', 'geburtsdatum': '1980-02-29'})
        self.assertEqual(self.validate('(06261) 1809260')['telefon'], '(06261) 1809260')

    def test_missing_short_placeholder_and_invalid_phone_fail(self):
        for phone in ('', None, '123456', '0000000', '11111111', 'CALL-ME', '１２３４５６７',
                      '06261@example.invalid', '+49 6261\x00 1809260', '1' * 41):
            with self.subTest(phone=repr(phone)), self.assertRaises(ValueError):
                self.validate(phone)

    def test_strict_real_iso_date_and_plausibility(self):
        for birthday in ('', None, '1980-2-29', '29.02.1980', '1981-02-29', '2000-02-30',
                         '0000-01-01', '1980-02-29T00:00:00', ' 1980-02-29', '2027-01-01', '1800-01-01'):
            with self.subTest(birthday=repr(birthday)), self.assertRaises(ValueError):
                self.validate(birthday=birthday)

    def test_exact_twenty_first_birthday_uses_berlin_pickup_date(self):
        self.assertEqual(self.validate(birthday='2005-12-14')['geburtsdatum'], '2005-12-14')
        with self.assertRaisesRegex(ValueError, '21'):
            self.validate(birthday='2005-12-15')
        # 23:30 UTC is already the following calendar day at the rental station.
        self.validate(birthday='2005-12-14', pickup='2026-12-13T23:30:00+00:00')
        with self.assertRaises(ValueError):
            self.validate(birthday='2005-12-14', pickup='2026-12-13T22:30:00+00:00')

    def test_leap_day_birthday_waits_until_march_first(self):
        with self.assertRaisesRegex(ValueError, '21'):
            self.validate(birthday='2004-02-29', pickup='2025-02-28T10:00:00+01:00')
        self.validate(birthday='2004-02-29', pickup='2025-03-01T10:00:00+01:00')
        self.assertEqual(latest_birthdate('2028-02-29T10:00:00+01:00'), '2007-02-28')
        self.assertEqual(latest_birthdate('2025-02-28T10:00:00+01:00'), '2004-02-28')

    def test_pickup_needs_an_explicit_timezone(self):
        for pickup in ('2026-12-14', '2026-12-14T10:00:00', 'invalid', None):
            with self.subTest(pickup=pickup), self.assertRaises(ValueError):
                self.validate(pickup=pickup)


class SignedContactTests(unittest.TestCase):
    def signed(self, customer=None, marked=True):
        offer = quote(authorized=False)
        if marked:
            offer['customer_contact_policy'] = CONTACT_POLICY
            offer['lessor_address'] = contract.LESSOR_ADDRESS
        customer = dict(CUSTOMER if customer is None else customer)
        signed = contract.presign_quote(offer, customer, 'data:image/png;base64,' + b64encode(signature()).decode('ascii'))
        return {'quote': signed, 'customer': customer}

    def test_contact_and_birthdate_are_signed_and_printed(self):
        payload = self.signed()
        frozen, digest, png = contract.signed_payload(payload)
        self.assertEqual(frozen['customer_phone'], CUSTOMER['telefon'])
        self.assertEqual(frozen['customer_birthdate'], CUSTOMER['geburtsdatum'])
        pdf = contract.render_pdf(frozen, payload['quote']['signed_at'], png, digest,
                                  payload['quote']['signature_record_hash'], 'SYNTHETIC')
        text = '\n'.join(page.extract_text() for page in PdfReader(BytesIO(pdf)).pages)
        self.assertIn(CUSTOMER['telefon'], text)
        self.assertIn('29.02.1980', text)
        self.assertIn('Alte Neckarelzer Straße 18/1', text)
        self.assertNotIn('Binauer Höhe', text)

    def test_new_contact_policy_needs_current_lessor_address_but_old_addresses_stay_frozen(self):
        payload = self.signed()
        for address in (contract.LEGACY_LESSOR_ADDRESS, None):
            changed = json.loads(json.dumps(payload))
            if address is None:
                del changed['quote']['lessor_address']
            else:
                changed['quote']['lessor_address'] = address
            with self.subTest(address=address), self.assertRaises(ValueError):
                contract.snapshot(changed)
        old = quote(authorized=False)
        customer = {'name': 'Testkunde', 'email': 'test@example.invalid'}
        implicit = contract.snapshot({'quote': old, 'customer': customer})
        explicit = contract.snapshot({'quote': {**old, 'lessor_address': contract.LEGACY_LESSOR_ADDRESS}, 'customer': customer})
        self.assertEqual(implicit, explicit)
        self.assertEqual(implicit['lessor_address'], contract.LEGACY_LESSOR_ADDRESS)

    def test_contact_tampering_or_policy_removal_invalidates_signature(self):
        payload = self.signed()
        for key, value in (('telefon', '+49 6261 1809261'), ('geburtsdatum', '1980-03-01')):
            changed = json.loads(json.dumps(payload))
            changed['customer'][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                contract.signed_payload(changed)
        del payload['quote']['customer_contact_policy']
        with self.assertRaises(ValueError):
            contract.signed_payload(payload)

    def test_contact_validation_of_signed_record_uses_frozen_signing_time(self):
        payload = self.signed()
        with patch.object(contract, 'validate_customer_contact', wraps=validate_customer_contact) as validate:
            contract.signed_payload(payload)
        self.assertEqual(validate.call_args.kwargs['now'], datetime.fromisoformat(payload['quote']['signed_at']))

    def test_contract_page_shows_new_contacts_and_omits_them_for_legacy_snapshots(self):
        from jinja2 import Environment, FileSystemLoader
        env = Environment(loader=FileSystemLoader(ROOT / 'templates'), autoescape=True)
        env.filters['mos_slot'] = lambda value: value
        template = env.get_template('mos_public/contract.html')
        for marked in (True, False):
            payload = self.signed(marked=marked)
            frozen, digest, _ = contract.signed_payload(payload)
            page = template.render(contract=frozen, signed={'contract_sha256': digest},
                signed_local='Testzeit', account={}, h={'id': 'SYNTHETIC', 'status': 'confirmed'},
                url_for=lambda *args, **kwargs: '/synthetic-contract.pdf')
            if marked:
                self.assertIn(CUSTOMER['telefon'], page)
                self.assertIn('29.02.1980', page)
            else:
                self.assertNotIn('Telefonnummer des Mieters', page)
                self.assertNotIn('Geburtsdatum des Mieters', page)

    def test_legacy_hash_shape_and_existing_pdf_bytes_stay_unchanged(self):
        old_customer = {'name': 'Testkunde', 'email': 'test@example.invalid'}
        payload = self.signed(old_customer, marked=False)
        frozen, digest, png = contract.signed_payload(payload)
        self.assertEqual(digest, '65d7976149047741da131a8fabfb6b2ea4f0f2b22d4ee15495bb3a6a0f3b4d48')
        self.assertNotIn('customer_phone', frozen)
        self.assertNotIn('customer_birthdate', frozen)
        pdf = contract.render_pdf(frozen, payload['quote']['signed_at'], png, digest,
                                  payload['quote']['signature_record_hash'], 'LEGACY-SYNTHETIC')
        with tempfile.TemporaryDirectory(prefix='legacy-contact-pdf-') as directory:
            database = Path(directory) / 'test.sqlite3'

            def connect():
                db = sqlite3.connect(database)
                db.row_factory = sqlite3.Row
                return db

            db = connect()
            db.execute('CREATE TABLE miet_checkout_holds (id TEXT PRIMARY KEY)')
            contract.init_schema(db)
            db.execute("INSERT INTO miet_checkout_holds VALUES ('legacy')")
            db.execute('INSERT INTO miet_checkout_contracts VALUES (?,?,?,?,?,?,?,?)',
                       ('legacy', contract.canonical(frozen), digest, frozen['customer_name'], payload['quote']['signed_at'],
                        payload['quote']['signature_png_base64'], b64encode(pdf).decode('ascii'), contract.sha256(pdf).hexdigest()))
            db.commit()
            original = contract.read(db, 'legacy')
            db.close()
            with patch.object(contract, 'render_pdf', side_effect=AssertionError('Must never regenerate a stored contract')):
                result = contract.finalize(SimpleNamespace(get_db=connect, USE_POSTGRES=False), 'legacy')
            self.assertEqual(result, original)


def deny_network(*args, **kwargs):
    raise AssertionError('External network forbidden')


class PublicContactFlowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if 'app' in sys.modules:
            raise RuntimeError('Run the contact regression in a separate Python process')
        cls.network = [patch(name, deny_network) for name in
                       ('socket.socket.connect', 'socket.socket.connect_ex', 'socket.create_connection')]
        for block in cls.network:
            block.start()
            cls.addClassCleanup(block.stop)
        cls.directory = tempfile.TemporaryDirectory(prefix='public-contact-tests-')
        cls.addClassCleanup(cls.directory.cleanup)
        from run_mos_public_test import build_test_app
        cls.portal = build_test_app(cls.directory.name, origin='http://localhost')
        cls.portal.app.config['TESTING'] = True
        pickup = (datetime.now(ZoneInfo('Europe/Berlin')) + timedelta(days=2)).replace(hour=10, minute=0, second=0, microsecond=0)
        while pickup.weekday() > 3:
            pickup += timedelta(days=1)
        cls.portal.app.config['MOS_PUBLIC_BOOKING']['slots'] = [(pickup + timedelta(days=n)).isoformat() for n in range(3)]

    def setUp(self):
        self.client = self.portal.app.test_client()
        self.client.get('/mietwagen-test/')
        self.state = self.portal.app.extensions['mos_public_booking']
        self.cfg = self.state['cfg']
        db = self.portal.get_db()
        try:
            for table in ('miet_checkout_returns', 'miet_checkout_handovers', 'miet_checkout_contract_delivery',
                          'miet_checkout_order_receipts', 'miet_checkout_contracts', 'miet_checkout_events',
                          'miet_checkout_deposit_auths', 'miet_checkout_creation_attempts', 'miet_checkout_holds', 'mietvorgaenge'):
                db.execute('DELETE FROM ' + table)
            db.commit()
        finally:
            db.close()

    def post(self, url, fields):
        with self.client.session_transaction() as state:
            csrf = state['csrf_token']
        return self.client.post(url, data={**fields, 'csrf_token': csrf})

    def offer(self, method='online', direct=False, iframe=False):
        fields = {'vehicle': 'i10', 'start': self.cfg['slots'][0], 'end': self.cfg['slots'][1], 'payment_method': method}
        if direct:
            return self.client.get('/mietwagen-test/buchen', query_string=fields,
                                   headers={'Sec-Fetch-Dest': 'iframe' if iframe else 'document'})
        return self.post('/mietwagen-test/quote', fields)

    def submit(self, page, **changes):
        token = unescape(re.search(r'name="quote_token" value="([^"]+)"', page.get_data(as_text=True))[1])
        return self.post('/mietwagen-test/checkout', {
            **CUSTOMER, 'quote_token': token, 'accept': 'yes', 'sign_confirm': 'yes',
            'signature_data': 'data:image/png;base64,' + b64encode(signature()).decode('ascii'), **changes})

    def assert_no_objects(self):
        db = self.portal.get_db()
        try:
            for table in ('miet_checkout_holds', 'mietvorgaenge', 'miet_checkout_deposit_auths', 'miet_checkout_contracts'):
                self.assertEqual(db.execute('SELECT COUNT(*) AS n FROM ' + table).fetchone()['n'], 0, table)
        finally:
            db.close()

    def test_direct_and_iframe_quote_have_required_contact_fields(self):
        for method in ('online', 'onsite'):
            for iframe in (False, True):
                page = self.offer(method, direct=True, iframe=iframe)
                self.assertEqual(page.status_code, 200)
                html = page.get_data(as_text=True)
                for name in ('telefon', 'geburtsdatum'):
                    self.assertRegex(html, r'<input[^>]*name="' + name + r'"[^>]*required')
                self.assertIn('Mindestalter bei Mietbeginn: 21 Jahre.', html)
                self.assertIn('keine Ausweis- oder Führerscheinkopie', html)
        self.assert_no_objects()

    def test_no_javascript_post_rejects_underage_or_missing_fields_before_hold(self):
        for method in ('online', 'onsite'):
            for invalid in ({'telefon': ''}, {'geburtsdatum': ''}, {'geburtsdatum': '2010-01-01'},
                            {'geburtsdatum': '1981-02-29'}):
                with self.subTest(method=method, invalid=invalid):
                    page = self.offer(method)
                    self.assertEqual(page.status_code, 200)
                    with (patch.object(self.state['service'], 'reserve', side_effect=AssertionError('No hold allowed')) as reserve,
                          patch.object(self.state['gateway'], 'create', side_effect=AssertionError('No payment allowed')) as payment,
                          patch.object(self.state['gateway'], 'create_deposit_intent', side_effect=AssertionError('No card hold allowed')) as deposit):
                        response = self.submit(page, **invalid)
                    self.assertEqual(response.status_code, 409)
                    reserve.assert_not_called()
                    payment.assert_not_called()
                    deposit.assert_not_called()
                    self.assert_no_objects()

    def test_service_rechecks_contact_before_creating_inventory_or_provider_objects(self):
        from itsdangerous import URLSafeTimedSerializer
        page = self.offer()
        token = unescape(re.search(r'name="quote_token" value="([^"]+)"', page.get_data(as_text=True))[1])
        offer = URLSafeTimedSerializer(self.portal.app.secret_key, salt='mos-public-quote-v1').loads(token)['quote']
        signed = contract.presign_quote(offer, CUSTOMER, 'data:image/png;base64,' + b64encode(signature()).decode('ascii'))
        for invalid in ({'telefon': ''}, {'geburtsdatum': ''}, {'geburtsdatum': '2010-01-01'}):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                self.state['service'].reserve('synthetic-contact-reserve', signed['vehicle_id'],
                    signed['start_slot'][:10], signed['end_slot'][:10], {**CUSTOMER, **invalid}, signed)
            self.assert_no_objects()

    def test_onsite_and_online_freeze_contact_before_confirmation(self):
        for method in ('onsite', 'online'):
            with self.subTest(method=method):
                self.setUp()
                response = self.submit(self.offer(method))
                self.assertEqual(response.status_code, 303)
                if method == 'online':
                    response = self.post(response.location, {})
                    self.assertEqual(response.status_code, 303)
                hold_id = response.location.rsplit('/', 1)[1]
                hold = self.state['service'].read(hold_id)
                payload = json.loads(hold['payload'])
                self.assertEqual(payload['customer']['telefon'], CUSTOMER['telefon'])
                self.assertEqual(payload['customer']['geburtsdatum'], CUSTOMER['geburtsdatum'])
                frozen, _, _ = contract.signed_payload(payload)
                self.assertEqual(frozen['customer_birthdate'], CUSTOMER['geburtsdatum'])
                self.assertEqual(hold['status'], 'confirmed')

    def test_site_start_keeps_optional_contacts_and_legacy_handoff_ends_at_required_form(self):
        for with_contacts in (True, False):
            page = self.client.get('/mietwagen-test/start')
            nonce = json.loads(re.search(r'const nonce = (.*?);', page.get_data(as_text=True))[1])
            fields = {'handoff_nonce': nonce, 'vehicle': 'i10', 'start': self.cfg['slots'][0][:16],
                      'end': self.cfg['slots'][1][:16], 'name': CUSTOMER['name'], 'email': CUSTOMER['email'], 'planned_km': ''}
            if with_contacts:
                fields.update(telefon=CUSTOMER['telefon'], geburtsdatum=CUSTOMER['geburtsdatum'])
            response = self.post('/mietwagen-test/quote', fields)
            self.assertEqual(response.status_code, 200)
            html = response.get_data(as_text=True)
            if with_contacts:
                self.assertIn('value="' + CUSTOMER['telefon'] + '"', html)
                self.assertIn('value="' + CUSTOMER['geburtsdatum'] + '"', html)
            self.assertRegex(html, r'<input[^>]*name="geburtsdatum"[^>]*required')
        self.assert_no_objects()


if __name__ == '__main__':
    unittest.main()

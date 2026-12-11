"""Trailer online booking against synthetic inventory and the offline provider only."""
from copy import deepcopy
from datetime import datetime, timedelta
import html
import json
import re
from pathlib import Path
import unittest
from unittest.mock import patch

from test_mos_public_booking import portal, PublicTests as _PublicTests
from mos_booking.production import launch_errors
from mietwagen_checkout import _checkout_disclosure


class TrailerPublicTests(unittest.TestCase):
    post = _PublicTests.post
    signature = _PublicTests.signature
    def checkout(self, token):
        return self.post('/mietwagen-test/checkout', {'quote_token': token, 'accept': 'yes',
            'sign_confirm': 'yes', 'name': 'Trailer Test', 'email': 'trailer@example.invalid',
            'signature_data': self.signature(), 'trailer_early_performance': 'yes'})

    def setUp(self):
        _PublicTests.setUp(self)
        self.saved_fleet = deepcopy(self.cfg['fleet'])
        self.saved_terms = self.cfg['terms_text']
        self.cfg['terms_text'] = (Path(__file__).parent / 'fixtures' / 'mos_trailer_terms_source.txt').read_text(encoding='utf-8')
        db = portal.get_db()
        row = db.execute("SELECT id FROM mietfahrzeuge WHERE kennzeichen='TEST-EDUARD'").fetchone()
        self.vid = row['id'] if row else db.execute('''INSERT INTO mietfahrzeuge
            (kennzeichen,bezeichnung,fahrzeugklasse,tagessatz,status,verfuegbar_ab,erstellt_am,geaendert_am)
            VALUES ('TEST-EDUARD','Eduard 4020 GD Autotransport-Anhänger 3000 kg','Anhänger',70,
                    'verfuegbar','2026-12-15',?,?)''', (portal.now_str(), portal.now_str())).lastrowid
        db.execute("UPDATE mietfahrzeuge SET aktiv=1,status='verfuegbar',verfuegbar_ab='2026-12-15' WHERE id=?", (self.vid,))
        db.commit(); db.close()
        self.cfg['fleet']['eduard-4020'] = {'id': self.vid, 'daily_cents': 7000,
                                          'expected_name': 'Eduard 4020 GD Autotransport-Anhänger 3000 kg'}
        self.start = datetime.fromisoformat(self.cfg['slots'][0])
        # Keep tests useful after the public release date as well.
        release = self.start.replace(year=2026, month=12, day=15)
        if self.start < release:
            self.start = release
        self.end = self.start + timedelta(days=1)
        self.old_slots = list(self.cfg['slots'])
        self.cfg['slots'] = [self.start.isoformat(), self.end.isoformat(),
                             (self.start + timedelta(days=3)).isoformat()]
        db = portal.get_db()
        from mos_public_booking import init_slot_schema
        init_slot_schema(db, self.cfg['slots']); db.commit(); db.close()

    def tearDown(self):
        self.cfg['fleet'] = self.saved_fleet
        self.cfg['terms_text'] = self.saved_terms
        self.cfg['slots'] = self.old_slots

    def trailer_quote(self, *, end=None, payment='online'):
        response = self.post('/mietwagen-test/quote', {
            'vehicle': 'eduard-4020', 'start': self.start.isoformat(),
            'end': (end or self.end).isoformat(), 'payment_method': payment})
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True)[-900:])
        token = html.unescape(re.search(r'name="quote_token" value="([^"]+)"', response.get_data(as_text=True))[1])
        return token, response

    def test_public_quote_binds_specs_and_has_no_mileage_price(self):
        token, page = self.trailer_quote()
        from itsdangerous import URLSafeTimedSerializer
        quote = URLSafeTimedSerializer(portal.app.secret_key, salt='mos-public-quote-v1').loads(token)['quote']
        self.assertIsNone(quote['included_km'])
        self.assertIsNone(quote['extra_km_cents'])
        self.assertEqual(quote['rental_cents'], 7000)
        self.assertEqual(quote['vehicle_kind'], 'trailer')
        self.assertEqual(quote['trailer_spec']['gross_weight_kg'], 3000)
        self.assertIn('Mietbedingungen für Anhängermieten', quote['terms_text'])
        self.assertNotIn('kein gesetzliches Widerrufsrecht', quote['terms_text'])
        self.assertIn('Widerrufsbelehrung', quote['terms_text'])
        description, _ = _checkout_disclosure(quote, test_mode=True)
        self.assertIn('ohne Kilometerabrechnung', description)
        self.assertNotIn('None', page.get_data(as_text=True))

    def test_real_offline_checkout_creates_trailer_allocation_and_blocks_overlap(self):
        token, _ = self.trailer_quote(payment='onsite')
        response = self.checkout(token)
        self.assertEqual(response.status_code, 303)
        hold_id = response.location.rsplit('/', 1)[-1]
        state = portal.app.extensions['mos_public_booking']
        hold = state['service'].read(hold_id)
        q = json.loads(hold['payload'])['quote']
        self.assertEqual(hold['status'], 'confirmed')
        self.assertEqual(hold['mietfahrzeug_id'], self.vid)
        self.assertEqual(q['rental_cents'], 7000)
        self.assertIsNone(hold['session_id'])
        unavailable = self.client.get('/mietwagen-test/availability', query_string={
            'vehicle': 'eduard-4020', 'start': self.start.isoformat(), 'end': self.end.isoformat()}).json
        self.assertFalse(unavailable['available'])
        self.assertEqual(unavailable['reason'], 'occupied')
        status = self.client.get(response.location)
        self.assertEqual(status.status_code, 200)
        self.assertNotIn('None', status.get_data(as_text=True))

    def test_online_payment_flow_uses_trailer_rent_and_generates_signed_pdf(self):
        with patch.dict(self.cfg, {'deposit_method': 'card_authorization_at_booking',
                                   'deposit_timing': 'before_pickup'}):
            token, _ = self.trailer_quote()
            response = self.checkout(token)
            self.assertEqual(response.status_code, 303)
            self.assertIn('/simulate/cs_test_offline_', response.location)
            paid = self.post(response.location)
            self.assertEqual(paid.status_code, 303)
            hold_id = paid.location.rsplit('/', 1)[-1]
            h = portal.app.extensions['mos_public_booking']['service'].read(hold_id)
            q = json.loads(h['payload'])['quote']
            self.assertEqual(h['status'], 'confirmed')
            self.assertEqual(q['rental_cents'], 7000)
            self.assertEqual(q['amount_cents'], 7000)
            self.assertTrue(q['trailer_early_performance'])
            document = self.client.get(paid.location + '/vertrag.pdf')
            self.assertEqual(document.status_code, 200)
            self.assertTrue(document.data.startswith(b'%PDF'))

    def test_missing_early_performance_consent_cannot_create_a_hold(self):
        token, _ = self.trailer_quote()
        response = self.post('/mietwagen-test/checkout', {'quote_token': token, 'accept': 'yes',
            'sign_confirm': 'yes', 'name': 'Trailer Test', 'email': 'trailer@example.invalid',
            'signature_data': self.signature()})
        self.assertEqual(response.status_code, 409)
        db = portal.get_db()
        try: self.assertEqual(db.execute('SELECT COUNT(*) AS n FROM miet_checkout_holds').fetchone()['n'], 0)
        finally: db.close()

    def test_withdrawal_is_kept_separate_from_fee_charging_cancellation(self):
        token, _ = self.trailer_quote(payment='onsite')
        response = self.checkout(token)
        hold_id = response.location.rsplit('/', 1)[-1]
        from mos_withdrawal import submit
        submit(portal, {'name': 'Trailer Test', 'email': 'trailer@example.invalid',
                        'contract_reference': hold_id}, 'synthetic-withdrawal-for-trailer', ip='test')
        state = portal.app.extensions['mos_public_booking']
        with self.assertRaisesRegex(ValueError, 'Widerruf'):
            state['ledger'].cancel(hold_id)
        db = portal.get_db()
        try:
            self.assertIsNone(db.execute('SELECT * FROM miet_checkout_cancellations WHERE id=?', (hold_id,)).fetchone())
            self.assertEqual(state['service'].read(hold_id)['status'], 'confirmed')
        finally: db.close()

    def test_server_rejects_pickup_before_fifteenth(self):
        before = self.start.replace(year=2026, month=12, day=14)
        end = before + timedelta(days=1)
        from mos_public_booking import init_slot_schema
        db = portal.get_db(); init_slot_schema(db, [before.isoformat(), end.isoformat()]); db.commit(); db.close()
        with patch('mos_public_booking.datetime') as clock:
            clock.now.return_value = before - timedelta(days=2)
            clock.fromisoformat.side_effect = datetime.fromisoformat
            result = self.client.get('/mietwagen-test/availability', query_string={
                'vehicle': 'eduard-4020', 'start': before.isoformat(), 'end': end.isoformat()})
        self.assertFalse(result.json['available'])
        self.assertEqual(result.json['reason'], 'not_released')

    def test_trailer_needs_specific_rental_insurance_evidence(self):
        cfg = deepcopy(self.cfg)
        cfg['launch'] = {'insurance': {'eduard-4020': {
            'verified': True, 'use': 'paid_self_drive', 'evidence': 'synthetic', 'vehicle_id': self.vid}}}
        self.assertTrue(any('Anhänger-Vermietungsschutz' in e for e in launch_errors(cfg)))
        cfg['launch']['insurance']['eduard-4020']['use'] = 'paid_trailer_rental'
        self.assertFalse(any('Anhänger-Vermietungsschutz' in e for e in launch_errors(cfg)))


def load_tests(loader, tests, pattern):
    return loader.loadTestsFromTestCase(TrailerPublicTests)


if __name__ == '__main__':
    unittest.main()

"""Synthetic admin/booking integration; no real records, emails or provider I/O."""
from datetime import datetime
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts'))
from itsdangerous import URLSafeTimedSerializer
import test_mos_public_booking as public
from mos_public_contract import presign_quote
from mos_vehicle_damage import history, open_damages


class DamageAdminTests(unittest.TestCase):
    def setUp(self):
        self.fixture = public.PublicTests()
        self.fixture.setUp()
        self.portal = public.portal
        self.client = self.fixture.client
        self.cfg = self.fixture.cfg
        self.vehicle_id = self.cfg['fleet']['kona']['id']
        self.url = f'/admin/mietfahrzeuge/{self.vehicle_id}/schaeden'
        with self.client.session_transaction() as state:
            state['admin'] = True
        self.form = {'position': 'Stoßfänger hinten links',
                     'description': 'Kratzer von etwa fünf Zentimetern, ohne Verformung.',
                     'operator_name': 'Synthetic Operator', 'request_id': str(uuid4())}

    def records(self):
        db = self.portal.get_db()
        try:
            return history(db, self.vehicle_id)
        finally:
            db.close()

    def test_auth_csrf_and_vehicle_record_link(self):
        stranger = self.portal.app.test_client()
        self.assertEqual(stranger.get(self.url).status_code, 302)
        self.assertEqual(stranger.post(self.url, data=self.form).status_code, 400)
        self.assertEqual(self.client.post(self.url, data=self.form).status_code, 400)
        self.assertEqual(self.records(), [])
        page = self.client.get('/admin/mietfahrzeuge')
        self.assertEqual(page.status_code, 200)
        self.assertIn(self.url, page.get_data(as_text=True))

    def test_create_idempotent_repair_history_and_no_delete(self):
        first = self.fixture.post(self.url, self.form)
        second = self.fixture.post(self.url, self.form)
        self.assertEqual(first.status_code, 303)
        self.assertEqual(second.location, first.location)
        self.assertEqual(len(self.records()), 1)
        record = self.records()[0]
        self.assertIsNone(record['resolved_at'])
        page = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('Kratzer von etwa fünf Zentimetern', page)
        self.assertIn('Synthetic Operator', page)
        target = self.url + '/' + record['id'] + '/behoben'
        repair = {'operator_name': 'Workshop Operator', 'note': 'Reparaturbeleg SYNTHETIC-123'}
        self.fixture.post(target, repair)
        self.assertIsNone(self.records()[0]['resolved_at'])
        self.fixture.post(target, {**repair, 'repaired': 'yes'})
        repaired = self.records()[0]
        self.assertTrue(repaired['resolved_at'])
        self.assertEqual(repaired['description'], record['description'])
        self.assertEqual(repaired['resolution_note'], repair['note'])
        db = self.portal.get_db()
        try:
            self.assertEqual(open_damages(db, self.vehicle_id), [])
        finally:
            db.close()
        self.assertIn('Behobene Schäden', self.client.get(self.url).get_data(as_text=True))

    def test_same_id_different_content_is_not_silently_overwritten(self):
        self.fixture.post(self.url, self.form)
        response = self.fixture.post(self.url, {**self.form, 'description': 'Geänderter Schaden'},)
        self.assertEqual(response.status_code, 303)
        self.assertEqual(len(self.records()), 1)
        self.assertEqual(self.records()[0]['description'], self.form['description'])

    def test_damage_is_in_quote_before_signature_and_only_for_its_vehicle(self):
        self.fixture.post(self.url, self.form)
        token, page = self.fixture.quote('kona')
        self.assertIn(self.form['description'], page.get_data(as_text=True))
        q = URLSafeTimedSerializer(self.portal.app.secret_key, salt='mos-public-quote-v1').loads(token)['quote']
        self.assertEqual(q['previous_damage_snapshot'][0]['position'], self.form['position'])
        self.assertNotIn('operator_name', q['previous_damage_snapshot'][0])
        _, other = self.fixture.quote('i10')
        self.assertNotIn(self.form['description'], other.get_data(as_text=True))
        response = self.fixture.checkout(token)
        self.assertEqual(response.status_code, 303)
        db = self.portal.get_db()
        try:
            payload = json.loads(db.execute('SELECT payload FROM miet_checkout_holds').fetchone()['payload'])
        finally:
            db.close()
        self.assertEqual(payload['quote']['previous_damage_snapshot'], q['previous_damage_snapshot'])

    def test_changed_damage_rejects_stale_signed_offer_before_provider(self):
        token, _ = self.fixture.quote('kona')
        self.fixture.post(self.url, self.form)
        gateway = self.portal.app.extensions['mos_public_booking']['gateway']
        with patch.object(gateway, 'create', side_effect=AssertionError('No provider call')) as create:
            response = self.fixture.checkout(token)
        self.assertEqual(response.status_code, 409)
        create.assert_not_called()
        db = self.portal.get_db()
        try:
            self.assertEqual(db.execute('SELECT COUNT(*) AS n FROM miet_checkout_holds').fetchone()['n'], 0)
        finally:
            db.close()

    def test_vehicle_lock_rechecks_snapshot_after_quote_check(self):
        token, _ = self.fixture.quote('kona')
        q = URLSafeTimedSerializer(self.portal.app.secret_key, salt='mos-public-quote-v1').loads(token)['quote']
        customer = {'name': 'Synthetic Customer', 'email': 'synthetic@example.test',
                    'telefon': '06261 1234567', 'geburtsdatum': '1980-01-01'}
        signed = presign_quote(q, customer, self.fixture.signature())
        self.fixture.post(self.url, self.form)
        service = self.portal.app.extensions['mos_public_booking']['service']
        with self.assertRaisesRegex(ValueError, 'Vorschäden wurden geändert'):
            service.reserve('synthetic-request-' + str(uuid4()), self.vehicle_id,
                            datetime.fromisoformat(q['start_slot']).date().isoformat(),
                            datetime.fromisoformat(q['end_slot']).date().isoformat(), customer, signed)

    def test_new_damage_does_not_rewrite_old_contract_and_admin_shows_current_state(self):
        hold_id = self.fixture.paid_hold()
        db = self.portal.get_db()
        try:
            hold = dict(db.execute('SELECT * FROM miet_checkout_holds WHERE id=?', (hold_id,)).fetchone())
            before = dict(db.execute('SELECT * FROM miet_checkout_contracts WHERE hold_id=?', (hold_id,)).fetchone())
        finally:
            db.close()
        response = self.fixture.post(self.url, {**self.form, 'hold_id': hold_id})
        self.assertIn('hold_id=' + hold_id, response.location)
        page = self.client.get('/mietwagen-test/admin?hold_id=' + hold_id)
        self.assertEqual(page.status_code, 200)
        self.assertIn(self.form['description'], page.get_data(as_text=True))
        db = self.portal.get_db()
        try:
            self.assertEqual(dict(db.execute('SELECT * FROM miet_checkout_contracts WHERE hold_id=?', (hold_id,)).fetchone()), before)
            self.assertEqual(db.execute('SELECT payload FROM miet_checkout_holds WHERE id=?', (hold_id,)).fetchone()['payload'], hold['payload'])
            self.assertEqual(db.execute('SELECT COUNT(*) AS n FROM miet_checkout_handovers').fetchone()['n'], 0)
        finally:
            db.close()


if __name__ == '__main__':
    unittest.main()

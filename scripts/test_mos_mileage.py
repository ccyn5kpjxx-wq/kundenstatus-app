"""Synthetic, offline mileage calculation, audit and admin route regressions."""

from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
import sys
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts'))
from mos_mileage import calculate, parse_odometer, settlement


QUOTE = {'rental_cents': 11700, 'included_km': 450, 'extra_km_cents': 25,
         'start_slot': '2026-12-01T10:00:00+01:00', 'end_slot': '2026-12-04T10:00:00+01:00'}


class CalculationTests(unittest.TestCase):
    def test_exact_frozen_allowance_and_one_extra_kilometer(self):
        below = calculate(QUOTE, 12000, 12010)
        self.assertEqual(below['driven_km'], 10)
        self.assertEqual(below['extra_km'], 0)
        self.assertEqual(below['total_cents'], 11700)
        self.assertEqual(calculate(QUOTE, 12000, 12450)['extra_cents'], 0)
        self.assertEqual(calculate(QUOTE, 12000, 12451), {
            'handover_km': 12000, 'return_km': 12451, 'driven_km': 451,
            'included_km': 450, 'extra_km': 1, 'extra_km_cents': 25,
            'extra_cents': 25, 'total_cents': 11725})

    def test_zero_is_valid_only_when_explicit_and_never_used_for_missing(self):
        self.assertEqual(parse_odometer('0', label='Übergabe'), 0)
        self.assertEqual(calculate(QUOTE, 0, 0)['driven_km'], 0)
        self.assertEqual(calculate(QUOTE, 0, 451)['extra_cents'], 25)
        for value in (None, '', '  ', '1.5', '12,5', '1e3', '-1', '+1', '１２３', '2000001', True, 12.5):
            with self.subTest(value=value), self.assertRaises(ValueError):
                parse_odometer(value, label='Rückgabe')

    def test_only_integer_nonnegative_readings_and_ordered_odometer(self):
        for value in (None, '', '12', 12.5, True, False, -1, 2000001):
            for position in ('handover', 'return'):
                with self.subTest(value=value, position=position), self.assertRaises(ValueError):
                    calculate(QUOTE, value if position == 'handover' else 0,
                              value if position == 'return' else 2000000)
        with self.assertRaisesRegex(ValueError, 'nicht unter'):
            calculate(QUOTE, 12001, 12000)

    def test_price_and_allowance_must_come_as_valid_frozen_integers(self):
        for key in ('rental_cents', 'included_km', 'extra_km_cents'):
            for value in (None, True, -1, '25', 25.0):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    calculate({**QUOTE, key: value}, 1000, 1500)
        self.assertEqual(calculate({**QUOTE, 'extra_km_cents': 40}, 1000, 1500)['extra_cents'], 2000)
        self.assertEqual(calculate({**QUOTE, 'extra_km_cents': 0, 'included_km': 0}, 1000, 1500)['extra_cents'], 0)


class SettlementTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = sqlite3.Row
        self.addCleanup(self.db.close)
        self.db.executescript('''
            CREATE TABLE mietvorgaenge(id INTEGER PRIMARY KEY,status TEXT);
            INSERT INTO mietvorgaenge VALUES(7,'zurueck');
            CREATE TABLE miet_checkout_handovers(hold_id TEXT,mietvorgang_id INTEGER,
                odometer_km INTEGER,handed_at TEXT);
            CREATE TABLE miet_checkout_returns(hold_id TEXT,mietvorgang_id INTEGER,
                odometer_km INTEGER,returned_at TEXT,recorded_at TEXT,extra_km_review_cents INTEGER);
            INSERT INTO miet_checkout_handovers VALUES('synthetic',7,12000,'2026-12-01T09:05:00+00:00');
            INSERT INTO miet_checkout_returns VALUES('synthetic',7,12451,'2026-12-04T09:00:00+00:00',
                '2026-12-04T09:05:00+00:00',25);
        ''')

    def settle(self):
        return settlement(self.db, 'synthetic', QUOTE, 7)

    def test_matching_audits_return_calculation_without_any_write(self):
        statements = []
        self.db.set_trace_callback(statements.append)
        self.assertEqual(self.settle(), calculate(QUOTE, 12000, 12451))
        self.assertTrue(all(sql.lstrip().upper().startswith('SELECT') for sql in statements))

    def test_missing_audits_require_real_protocol_instead_of_zero(self):
        for table in ('miet_checkout_handovers', 'miet_checkout_returns'):
            with self.subTest(table=table):
                self.db.execute('SAVEPOINT missing')
                self.db.execute('DELETE FROM ' + table)
                with self.assertRaisesRegex(ValueError, 'protokoll'):
                    self.settle()
                self.db.execute('ROLLBACK TO missing')
                self.db.execute('RELEASE missing')

    def test_both_rental_ids_and_closed_rental_must_match(self):
        for table in ('miet_checkout_handovers', 'miet_checkout_returns'):
            self.db.execute('UPDATE ' + table + ' SET mietvorgang_id=8')
            with self.assertRaisesRegex(ValueError, 'gehören nicht'):
                self.settle()
            self.db.execute('UPDATE ' + table + ' SET mietvorgang_id=7')
        self.db.execute("UPDATE mietvorgaenge SET status='aktiv'")
        with self.assertRaisesRegex(ValueError, 'abgeschlossen'):
            self.settle()

    def test_missing_fractional_or_rollback_odometer_is_never_billable(self):
        for value in (None, 12000.5, -1, 11999):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.db.execute('UPDATE miet_checkout_returns SET odometer_km=?', (value,))
                self.settle()

    def test_invalid_or_inconsistent_audit_time_is_not_billable(self):
        for column, value in (('handed_at', 'invalid'), ('handed_at', '2026-12-01T09:05:00'),
                              ('handed_at', '2026-12-01T08:00:00+00:00'),
                              ('returned_at', '2026-12-01T09:00:00+00:00'),
                              ('recorded_at', '2026-12-04T08:00:00+00:00')):
            table = 'miet_checkout_handovers' if column == 'handed_at' else 'miet_checkout_returns'
            with self.subTest(column=column, value=value):
                self.db.execute('SAVEPOINT times')
                self.db.execute('UPDATE ' + table + ' SET ' + column + '=?', (value,))
                with self.assertRaises(ValueError):
                    self.settle()
                self.db.execute('ROLLBACK TO times')
                self.db.execute('RELEASE times')

    def test_review_amount_cannot_silently_disagree_with_measured_kilometers(self):
        for value in (None, 0, 26):
            self.db.execute('UPDATE miet_checkout_returns SET extra_km_review_cents=?', (value,))
            with self.assertRaisesRegex(ValueError, 'Mehrkilometerbetrag'):
                self.settle()


class AdminMileageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import test_mos_public_booking as public
        cls.public = public

    def setUp(self):
        self.fixture = self.public.PublicTests()
        self.fixture.setUp()
        self.portal = self.public.portal
        self.hold_id = self.fixture.paid_hold()
        self.state = self.portal.app.extensions['mos_public_booking']
        self.hold = self.state['service'].read(self.hold_id)
        self.quote = json.loads(self.hold['payload'])['quote']
        with self.fixture.client.session_transaction() as state:
            state['admin'] = True

    def captured(self):
        with patch('mos_public_booking.render_template', return_value='captured') as render:
            response = self.fixture.client.get('/mietwagen-test/admin?hold_id=' + self.hold_id)
        self.assertEqual(response.status_code, 200)
        return render.call_args.kwargs['holds'][0]

    def test_admin_context_has_missing_readings_without_invented_zero(self):
        hold = self.captured()
        self.assertIsNone(hold['handover_odometer_km'])
        self.assertIsNone(hold['return_odometer_km'])
        self.assertIsNone(hold['mileage'])
        self.assertIn('Übergabeprotokoll', hold['mileage_error'])
        self.assertFalse(hold['invoice_existing'])

    def test_admin_context_includes_measured_mileage_and_legacy_invoice_access(self):
        start = datetime.fromisoformat(self.quote['start_slot'])
        end = datetime.fromisoformat(self.quote['end_slot'])
        return_km = 1000 + self.quote['included_km'] + 1
        db = self.portal.get_db()
        try:
            db.execute('''INSERT INTO miet_checkout_handovers VALUES (?,?,?,?,?,?,1,1,1,1)''',
                (self.hold_id, self.hold['mietvorgang_id'], (start + timedelta(minutes=5)).isoformat(),
                 'Synthetic Operator', 1000, 'SYNTHETIC-HANDOVER'))
            db.execute('''INSERT INTO miet_checkout_returns VALUES (?,?,?,?,?,?,1,1,1,0,0,?,?,0,?)''',
                (self.hold_id, self.hold['mietvorgang_id'], end.isoformat(), (end + timedelta(minutes=5)).isoformat(),
                 'Synthetic Operator', return_km, 'SYNTHETIC-RETURN', 'Mehrkilometer offen', self.quote['extra_km_cents']))
            db.execute("UPDATE mietvorgaenge SET status='zurueck' WHERE id=?", (self.hold['mietvorgang_id'],))
            db.execute('''INSERT INTO miet_checkout_invoices
                (hold_id,mietvorgang_id,source_sha256,invoice_json,invoice_sha256,state,created_at,updated_at)
                VALUES (?,?,'synthetic','{}','synthetic','draft',?,?)''',
                (self.hold_id, self.hold['mietvorgang_id'], end.isoformat(), end.isoformat()))
            db.commit()
        finally:
            db.close()
        hold = self.captured()
        self.assertEqual(hold['handover_odometer_km'], 1000)
        self.assertEqual(hold['return_odometer_km'], return_km)
        self.assertEqual(hold['mileage'], calculate(self.quote, 1000, return_km))
        self.assertEqual(hold['mileage_error'], '')
        self.assertTrue(hold['invoice_existing'])

    def test_invalid_http_odometer_stops_before_provider_or_vehicle_lock(self):
        db = self.portal.get_db()
        try:
            payload = json.loads(self.hold['payload'])
            payload['quote']['test_only'] = False
            db.execute('UPDATE miet_checkout_holds SET payload=? WHERE id=?', (json.dumps(payload), self.hold_id))
            db.commit()
        finally:
            db.close()
        fields = {'receipt_confirmed': 'yes', 'license_checked': 'yes', 'fuel_full': 'yes',
                  'condition_recorded': 'yes', 'operator_name': 'Synthetic Operator', 'protocol_ref': 'SYNTHETIC',
                  'returned_at': (datetime.now(ZoneInfo('Europe/Berlin')) - timedelta(minutes=1)).strftime('%Y-%m-%dT%H:%M')}

        def test_db():
            db = sqlite3.connect(self.portal.DB)
            db.row_factory = sqlite3.Row
            return db

        with (patch.dict(self.state['cfg'], {'mode': 'live'}), patch.object(self.portal, 'USE_POSTGRES', True),
              patch.object(self.portal, 'get_db', side_effect=test_db),
              patch.object(self.state['service'], 'verify_charged_deposit', side_effect=AssertionError('No provider check')) as paid,
              patch.object(self.state['service'], 'reconcile_deposit', side_effect=AssertionError('No provider check')) as auth,
              patch.object(self.state['service'], 'locked', side_effect=AssertionError('No write lock')) as lock):
            for route in ('uebergabe', 'rueckgabe'):
                for value in (None, '', '1.5', 'text', '-1', '2000001'):
                    data = {**fields, **({'odometer_km': value} if value is not None else {})}
                    with self.subTest(route=route, value=value):
                        response = self.fixture.post('/mietwagen-test/admin/' + self.hold_id + '/' + route, data)
                        self.assertEqual(response.status_code, 409)
                        self.assertIn('Kilometerstand', response.get_data(as_text=True))
            paid.assert_not_called()
            auth.assert_not_called()
            lock.assert_not_called()


if __name__ == '__main__':
    unittest.main()

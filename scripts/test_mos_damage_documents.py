"""Synthetic damage documents, frozen contracts and historical byte preservation."""

from base64 import b64encode
from datetime import datetime, timezone
from io import BytesIO
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import patch
from uuid import uuid4

from jinja2 import Environment, FileSystemLoader
from pypdf import PdfReader

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'scripts'))
import mos_public_contract as contract
from mos_damage_document import EMPTY_DAMAGE_TEXT, render_handover_damage_pdf
from mos_vehicle_damage import POLICY, add_damage, normalize_snapshot, snapshot_hash
from test_mos_contract_deposit import quote, signature
from werkstatt_kontakt import public_workshop_contact


CUSTOMER = {'name': 'Synthetischer Mieter', 'email': 'synthetic@example.invalid'}
DAMAGE = normalize_snapshot([{'id': 'synthetic-damage-001', 'position': 'Stoßfänger hinten',
    'description': 'Synthetischer Kratzer links, ungefähr drei Zentimeter.',
    'recorded_at': '2026-12-01T10:00:00+00:00'}])


def text(pdf):
    return '\n'.join(page.extract_text() or '' for page in PdfReader(BytesIO(pdf)).pages)


def signed_offer(damage):
    q = {**quote(authorized=False), 'lessor_address': contract.LESSOR_ADDRESS,
         'vehicle_damage_policy': POLICY, 'previous_damage_snapshot': damage}
    return {'customer': CUSTOMER, 'quote': contract.presign_quote(q, CUSTOMER,
        'data:image/png;base64,' + b64encode(signature()).decode('ascii'))}


def annex_document(damage=DAMAGE, booked=None):
    booked = [] if booked is None else booked
    changed = snapshot_hash(damage) != snapshot_hash(booked)
    return {'policy': POLICY, 'hold_id': 'SYNTHETIC-HOLD', 'vehicle_id': 3, 'rental_id': 7,
        'customer_name': CUSTOMER['name'], 'vehicle_name': 'Synthetischer Mietwagen',
        'vehicle_plate': 'TEST-123', 'contract_sha256': 'a' * 64,
        'signed_contract_at': '2026-11-30T10:00:00+00:00', 'handover_odometer_km': 12345,
        'operator_name': 'Synthetic Operator', 'reviewed_at': '2026-12-02T10:00:00+00:00',
        'previous_damage_snapshot': damage, 'previous_damage_sha256': snapshot_hash(damage),
        'signed_previous_damage_snapshot': booked, 'needs_signature': changed,
        'signed_at': '2026-12-02T10:00:00+00:00' if changed else ''}


class PublicDamageDocumentTests(unittest.TestCase):
    def test_new_damage_snapshot_is_bound_and_changes_invalidate_signature(self):
        payload = signed_offer(DAMAGE)
        frozen, _, _ = contract.signed_payload(payload)
        self.assertEqual(frozen['previous_damage_snapshot'], DAMAGE)
        self.assertEqual(frozen['vehicle_damage_policy'], POLICY)
        for change in ('description', 'delete', 'policy'):
            altered = json.loads(json.dumps(payload))
            if change == 'description':
                altered['quote']['previous_damage_snapshot'][0]['description'] += ' verändert'
            elif change == 'delete':
                altered['quote']['previous_damage_snapshot'] = []
            else:
                del altered['quote']['vehicle_damage_policy']
            with self.subTest(change=change), self.assertRaises(ValueError):
                contract.signed_payload(altered)

    def test_policy_list_and_public_only_canonical_shape_are_required(self):
        base = signed_offer(DAMAGE)
        for fields in ({'vehicle_damage_policy': 'unknown'}, {'previous_damage_snapshot': None},
                       {'previous_damage_snapshot': [{**DAMAGE[0], 'operator_name': 'must not leak'}]},
                       {'previous_damage_snapshot': [{**DAMAGE[0], 'recorded_at': '2026-12-01T11:00:00+01:00'}]}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                contract.snapshot({'quote': {**base['quote'], **fields}, 'customer': CUSTOMER})

    def test_new_public_pdf_has_documented_damage_and_empty_list_qualification(self):
        for damage in (DAMAGE, []):
            payload = signed_offer(damage)
            frozen, digest, png = contract.signed_payload(payload)
            pdf = contract.render_pdf(frozen, payload['quote']['signed_at'], png, digest,
                payload['quote']['signature_record_hash'], 'SYNTHETIC')
            contents = text(pdf)
            self.assertIn('Dokumentierte Vorschäden', contents)
            if damage:
                self.assertIn(DAMAGE[0]['description'], contents)
                self.assertNotIn(EMPTY_DAMAGE_TEXT, contents)
            else:
                self.assertIn(EMPTY_DAMAGE_TEXT, contents.replace('\n', ' '))

    def test_quote_displays_damage_before_signature_and_stored_contract_shows_frozen_list(self):
        env = Environment(loader=FileSystemLoader(ROOT / 'templates'), autoescape=True)
        env.filters['mos_slot'] = lambda value: value
        env.globals.update(url_for=lambda endpoint, **kw: '/synthetic', csrf_field=lambda: '')
        payload = signed_offer(DAMAGE)
        frozen, digest, _ = contract.signed_payload(payload)
        page = env.get_template('mos_public/quote.html').render(q=payload['quote'], token='synthetic', prefill={},
            change_url='/synthetic', live=False, booking_config={}, config={}, werkstatt_oeffentlich=public_workshop_contact())
        self.assertLess(page.index(DAMAGE[0]['description']), page.index('id="contract-sign-form"'))
        page = env.get_template('mos_public/contract.html').render(contract=frozen,
            signed={'contract_sha256': digest}, h={'id': 'synthetic', 'status': 'confirmed'}, account={}, signed_local='Test')
        self.assertIn(DAMAGE[0]['description'], page)

    def test_legacy_contract_retains_golden_hash_and_has_no_new_fields(self):
        old = contract.snapshot({'quote': quote(authorized=False), 'customer': {'name': 'Testkunde', 'email': 'test@example.invalid'}})
        self.assertEqual(contract.snapshot_hash(old), '65d7976149047741da131a8fabfb6b2ea4f0f2b22d4ee15495bb3a6a0f3b4d48')
        self.assertNotIn('vehicle_damage_policy', old)
        self.assertNotIn('previous_damage_snapshot', old)


class HandoverDamagePdfTests(unittest.TestCase):
    def test_changed_list_needs_new_signature_and_prints_contract_and_operator_reference(self):
        document = annex_document()
        with self.assertRaisesRegex(ValueError, 'neue Unterschrift'):
            render_handover_damage_pdf(document)
        contents = text(render_handover_damage_pdf(document, signature()))
        for value in ('Übergabeprotokoll / Anlage zum Mietvertrag', '12345 km', 'Synthetic Operator',
                      'a' * 64, DAMAGE[0]['description'], 'Neue Unterschrift des Mieters zur Übergabe'):
            self.assertIn(value, contents)
        self.assertIn('noch eine Zahlungsfreigabe', contents)

    def test_unchanged_list_needs_no_additional_signature_and_rejects_reused_bytes(self):
        document = annex_document(DAMAGE, DAMAGE)
        self.assertIn('zusätzliche Kundenunterschrift', text(render_handover_damage_pdf(document)))
        with self.assertRaisesRegex(ValueError, 'Buchungsunterschrift'):
            render_handover_damage_pdf(document, signature())

    def test_inconsistent_hash_signature_need_or_missing_contract_is_rejected(self):
        for changes in ({'previous_damage_sha256': 'b' * 64}, {'needs_signature': False},
                        {'contract_sha256': ''}, {'handover_odometer_km': None}, {'reviewed_at': '2026-12-02T10:00'}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                render_handover_damage_pdf({**annex_document(), **changes}, signature())

    def test_pdf_signature_must_match_the_frozen_new_signature_when_supplied(self):
        with self.assertRaisesRegex(ValueError, 'neue Unterschrift passt nicht'):
            render_handover_damage_pdf({**annex_document(), 'signature_png_base64': 'different-signature'}, signature())

    def test_maximum_list_generates_multipage_public_contract_and_annex(self):
        damage = normalize_snapshot([{'id': f'synthetic-{n:03}', 'position': f'Position {n:02}',
            'description': ('Synthetische ausführliche Zustandsbeschreibung ohne echte Kundendaten. ' * 12).strip(),
            'recorded_at': '2026-12-01T10:00:00+00:00'} for n in range(32)])
        payload = signed_offer(damage)
        frozen, digest, png = contract.signed_payload(payload)
        public = contract.render_pdf(frozen, payload['quote']['signed_at'], png, digest,
            payload['quote']['signature_record_hash'], 'SYNTHETIC-MULTIPAGE')
        annex = render_handover_damage_pdf(annex_document(damage), signature())
        for pdf in (public, annex):
            self.assertGreater(len(PdfReader(BytesIO(pdf)).pages), 2)
            contents = text(pdf)
            for n in range(32):
                self.assertIn(f'Position {n:02}', contents)


class ManualDamageDocumentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import test_mietvertrag_address as manual
        cls.manual = manual

    def setUp(self):
        self.fixture = self.manual.RentalAddressTests()
        self.fixture.setUp()
        self.portal = self.manual.portal

    def add(self):
        db = self.portal.get_db()
        try:
            row = add_damage(db, self.fixture.vehicle_id, position='Stoßfänger hinten',
                description='Synthetischer Vorschaden für manuelle Vertragsprüfung.', operator_name='Synthetic Operator',
                request_key=str(uuid4()), now=datetime(2026, 12, 1, tzinfo=timezone.utc))
            db.commit()
            return row
        finally:
            db.close()

    def test_new_manual_draft_preview_hash_snapshot_and_pdf_include_current_damage(self):
        with self.portal.app.test_request_context('/'):
            before = self.portal.mietvertrag_entwurf_hash(self.fixture.rental(), self.fixture.vehicle)
        self.add()
        with self.portal.app.test_request_context('/'):
            after = self.portal.mietvertrag_entwurf_hash(self.fixture.rental(), self.fixture.vehicle)
            snapshot = self.portal.mietvertrag_snapshot_erstellen(self.fixture.rental(), self.fixture.vehicle, None, {})
            pdf = self.portal.make_mietvertrag_pdf(self.fixture.rental(), self.fixture.vehicle, snapshot=snapshot).getvalue()
        self.assertNotEqual(before, after)
        self.assertEqual(snapshot['kontext']['vehicle_damage_policy'], POLICY)
        self.assertIn('Synthetischer Vorschaden für manuelle Vertragsprüfung.', text(pdf))
        page = self.fixture.client.get(self.fixture.url).get_data(as_text=True)
        self.assertIn('Synthetischer Vorschaden für manuelle Vertragsprüfung.', page)
        # A later ledger change must not alter an already supplied snapshot.
        with patch('mos_vehicle_damage.open_damages', side_effect=AssertionError('Frozen snapshot must not reload current ledger')):
            with self.portal.app.test_request_context('/'):
                copied = self.portal.make_mietvertrag_pdf(self.fixture.rental(), self.fixture.vehicle, snapshot=snapshot).getvalue()
        self.assertIn('Synthetischer Vorschaden für manuelle Vertragsprüfung.', text(copied))

    def test_fixed_legacy_preview_snapshot_and_pdf_remain_unchanged(self):
        version, pdf = self.fixture.freeze_historical_contract()
        self.add()
        with patch('mos_vehicle_damage.open_damages', side_effect=AssertionError('Legacy signed contract must not reload ledger')):
            response = self.fixture.client.get(self.fixture.url)
            self.assertEqual(response.status_code, 200)
            self.assertNotIn('Synthetischer Vorschaden für manuelle Vertragsprüfung.', response.get_data(as_text=True))
            self.assertEqual(self.fixture.client.get(self.fixture.url + '.pdf').data, pdf)
        self.assertEqual(self.portal.get_mietvertrag_version(self.fixture.rental_id, 1), version)

    def test_stale_manual_sign_page_is_rejected_before_freezing_or_storing_signature(self):
        with (self.portal.app.test_request_context('/'),
              patch.object(self.portal, 'MIETVERTRAG_RECHTLICH_FREIGEGEBEN', True),
              patch.object(self.portal, 'MIETVERTRAG_TEXT_VERSION', 'synthetic-damage-v1'),
              patch.object(self.portal, 'mietvertrag_signatur_fehler', return_value=[])):
            before = self.portal.mietvertrag_entwurf_hash(self.fixture.rental(), self.fixture.vehicle)
            self.add()
            with patch.object(self.portal, 'store_mietvertrag_unterschrift_bytes') as store:
                with self.assertRaisesRegex(ValueError, 'angezeigten Vertragsdaten haben sich geändert'):
                    self.portal.persistiere_mietvertrag_unterschrift(self.fixture.rental_id,
                        'data:image/png;base64,' + b64encode(signature()).decode('ascii'),
                        expected_draft_hash=before, expected_version=1, expected_text_version='synthetic-damage-v1')
                store.assert_not_called()


if __name__ == '__main__':
    unittest.main()

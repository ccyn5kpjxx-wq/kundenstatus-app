"""Trailer policy, NULL odometers, immutable return and invoice regressions."""
import ast
from copy import deepcopy
from datetime import timedelta
import json
from pathlib import Path
import re
import socket
import sqlite3
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/'scripts'))
from mos_booking.fleet import (LISTINGS,is_trailer_quote,validate_vehicle_policy,
    matches_listing_model,valid_booking_fleet)
from mos_mileage import (calculate,settlement,parse_quote_odometer,quote_odometer,
    validate_calculation,ensure_optional_odometer)
from mos_return import init_schema as return_schema,record as return_record
from mos_public_contract import presign_quote
import test_mos_handover as handover_fixture
import test_mos_rental_invoice as invoice_fixture
import test_mos_return as return_fixture


MARKERS={'slug':'eduard-4020','vehicle_kind':'trailer','mileage_policy':'not_applicable',
         'included_km':None,'extra_km_cents':None}
SPEC={'gross_weight_kg':3000,'bed_length_m':'4.06','bed_width_m':'2.00','axles':2,'ramps':True}


class TrailerPolicyTests(unittest.TestCase):
    def test_exact_frozen_policy_and_model_requirements(self):
        self.assertIn('eduard-4020',LISTINGS)
        self.assertTrue(is_trailer_quote(MARKERS));self.assertTrue(validate_vehicle_policy(MARKERS))
        self.assertTrue(matches_listing_model('eduard-4020','Eduard 4020 GD 3000 kg'))
        self.assertTrue(matches_listing_model('eduard-4020','Eduard 4020GD 3.000 kg'))
        self.assertFalse(matches_listing_model('eduard-4020','Eduard 4020 GD 2000 kg'))
        self.assertTrue(valid_booking_fleet({'kona':{'id':1},'i10':{'id':2},'eduard-4020':{'id':3}}))
        for key in ('slug','vehicle_kind','mileage_policy'):
            broken={k:v for k,v in MARKERS.items() if k!=key}
            self.assertFalse(is_trailer_quote(broken))
            with self.assertRaises(ValueError):validate_vehicle_policy(broken)
        for changes in ({'slug':'kona'},{'included_km':0},{'extra_km_cents':0},{'vehicle_kind':'car'},
                        {'mileage_policy':'ignore'}):
            with self.subTest(changes=changes),self.assertRaises(ValueError):validate_vehicle_policy({**MARKERS,**changes})

    def test_absence_is_explicit_and_never_a_fabricated_zero(self):
        q={**MARKERS,'rental_cents':7000}
        self.assertIsNone(parse_quote_odometer(q,None,label='Übergabe'))
        self.assertIsNone(parse_quote_odometer(q,'',label='Übergabe'))
        for value in (0,'0',12,'12',False):
            with self.subTest(value=value),self.assertRaises(ValueError):parse_quote_odometer(q,value,label='Übergabe')
        result=calculate(q,None,None)
        self.assertIsNone(result['driven_km']);self.assertIsNone(result['extra_km'])
        self.assertEqual((result['extra_cents'],result['total_cents']),(0,7000))
        self.assertEqual(validate_calculation(q,result),result)
        with self.assertRaises(ValueError):calculate(q,0,None)
        with self.assertRaises(ValueError):validate_calculation(q,{**result,'extra_cents':False})
        with self.assertRaises(ValueError):quote_odometer({'rental_cents':7000},None,label='Übergabe')
        self.assertEqual(calculate({'included_km':10,'extra_km_cents':25,'rental_cents':7000},1,12)['extra_cents'],25)


class TrailerOperationTests(unittest.TestCase):
    def setUp(self):
        self.fixture=handover_fixture.HandoverTests();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db
        self.quote={**self.fixture.quote,**MARKERS,'rental_cents':7000,'daily_cents':7000}
        self.fixture.contract.update({key:self.quote[key] for key in ('slug','vehicle_kind','mileage_policy')})
        canonical=json.dumps(self.fixture.contract,ensure_ascii=False,sort_keys=True,separators=(',',':'))
        from hashlib import sha256
        self.db.execute('UPDATE miet_checkout_contracts SET contract_json=?,contract_sha256=?',
            (canonical,sha256(canonical.encode()).hexdigest()))
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(json.dumps({'quote':self.quote}),))

    def test_real_handover_and_return_persist_null_and_still_require_audits(self):
        row=self.fixture.handover(odometer_km=None,fuel_full=False)
        self.assertIsNone(row['odometer_km']);self.assertEqual(row['fuel_full'],0)
        self.db.execute('ALTER TABLE mietvorgaenge ADD COLUMN geaendert_am TEXT')
        return_schema(self.db)
        returned=return_record(self.db,'h1',returned_at=self.fixture.end,operator_name='Trailer Operator',
            odometer_km=None,fuel_full=False,condition_recorded=True,damage_free=True,charges_resolved=True,
            no_objection=True,protocol_ref='TRAILER-RETURN',note='',now=self.fixture.end+timedelta(minutes=1))
        self.assertIsNone(returned['odometer_km']);self.assertEqual(returned['extra_km_review_cents'],0)
        result=settlement(self.db,'h1',self.quote,7)
        self.assertIsNone(result['handover_km']);self.assertIsNone(result['return_km'])
        self.assertEqual(result['total_cents'],7000)
        self.db.execute("DELETE FROM miet_checkout_returns WHERE hold_id='h1'")
        with self.assertRaisesRegex(ValueError,'Rückgabeprotokoll'):settlement(self.db,'h1',self.quote,7)

    def test_fake_reading_or_missing_vehicle_permission_blocks_handover(self):
        with self.assertRaises(ValueError):self.fixture.handover(odometer_km=0,fuel_full=False)
        with self.assertRaises(ValueError):self.fixture.handover(odometer_km=None,license_checked=False,fuel_full=False)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM miet_checkout_handovers').fetchone()[0],0)

    def test_contract_marker_disagreement_blocks_trailer_handover(self):
        self.fixture.contract.pop('mileage_policy')
        from hashlib import sha256
        canonical=json.dumps(self.fixture.contract,ensure_ascii=False,sort_keys=True,separators=(',',':'))
        self.db.execute('UPDATE miet_checkout_contracts SET contract_json=?,contract_sha256=?',
            (canonical,sha256(canonical.encode()).hexdigest()))
        with self.assertRaisesRegex(ValueError,'unterschriebenen Vertrag'):
            self.fixture.handover(odometer_km=None,fuel_full=False)


class TrailerClearanceTests(unittest.TestCase):
    def setUp(self):
        self.fixture=return_fixture.ReturnTests();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db

    def test_disputed_trailer_return_clearance_and_readiness_preserve_not_applicable_fuel(self):
        from mos_return import (record_clearance,record_vehicle_readiness,
            deposit_release_eligible,vehicle_blocked)
        q=json.loads(self.db.execute('SELECT payload FROM miet_checkout_holds').fetchone()['payload'])['quote']
        q.update(MARKERS)
        q.update(long_rental_deposit_policy='paid_at_booking_v1',deposit_method='charge_with_rent_refund_after_return',
            days=10,daily_cents=7000,rental_cents=70000,amount_cents=120000,deposit_cents=50000,
            deposit_charged_cents=50000,deposit_authorized_cents=0,checkout_deposit=True,
            end_slot=(self.fixture.start+timedelta(days=10)).isoformat())
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(json.dumps({'quote':q}),))
        self.db.execute('UPDATE miet_checkout_handovers SET odometer_km=NULL')
        returned=self.fixture.returned_record(odometer_km=None,fuel_full=False,
            damage_free=False,no_objection=False,note='Schaden und Zeitanteil gesondert klären')
        self.assertEqual(returned['fuel_full'],0)
        self.assertTrue(vehicle_blocked(self.db,3));self.assertFalse(deposit_release_eligible(self.db,'h1',7))
        clear=dict(operator_name='Trailer Operator',evidence_ref='TRAILER-CLEARANCE',
            note='Schaden und Zeitforderung abschließend mit Beleg geklärt',fuel_resolved=False,
            damage_resolved=True,time_km_resolved=True,now=self.fixture.now+timedelta(minutes=1))
        ready=dict(operator_name='Trailer Operator',evidence_ref='TRAILER-READY',
            note='Schaden repariert, gereinigt und sichere Vermietbarkeit geprüft',fuel_ready=False,
            damage_ready=True,cleaned=True,safe_to_rent=True,now=self.fixture.now+timedelta(minutes=2))
        for value in (None,0,'no'):
            with self.subTest(value=value),self.assertRaises(ValueError):
                record_clearance(self.db,'h1',**{**clear,'fuel_resolved':value})
            with self.subTest(value=value),self.assertRaises(ValueError):
                record_vehicle_readiness(self.db,'h1',**{**ready,'fuel_ready':value})
        with self.assertRaises(ValueError):record_clearance(self.db,'h1',**{**clear,'damage_resolved':False})
        with self.assertRaises(ValueError):record_vehicle_readiness(self.db,'h1',**{**ready,'safe_to_rent':False})
        cleared=record_clearance(self.db,'h1',**clear)
        self.assertEqual(cleared['fuel_resolved'],0)
        self.assertTrue(deposit_release_eligible(self.db,'h1',7));self.assertTrue(vehicle_blocked(self.db,3))
        released=record_vehicle_readiness(self.db,'h1',**ready)
        self.assertEqual(released['fuel_ready'],0);self.assertFalse(vehicle_blocked(self.db,3))
        self.assertTrue(deposit_release_eligible(self.db,'h1',7))
        self.assertEqual(self.db.execute('SELECT no_objection FROM miet_checkout_returns').fetchone()[0],0)
        self.db.execute('UPDATE miet_checkout_return_clearances SET damage_resolved=0')
        self.assertFalse(deposit_release_eligible(self.db,'h1',7))

    def test_car_clearance_and_readiness_still_require_a_true_fuel_confirmation(self):
        from mos_return import record_clearance,record_vehicle_readiness
        self.fixture.returned_record(fuel_full=False,no_objection=False,note='Tankstand und Beleg offen')
        with self.assertRaises(ValueError):record_clearance(self.db,'h1',operator_name='Car Operator',
            evidence_ref='CAR-CLEARANCE',note='Tank noch ungeklärt',fuel_resolved=False,
            damage_resolved=True,time_km_resolved=True,now=self.fixture.now+timedelta(minutes=1))
        with self.assertRaises(ValueError):record_vehicle_readiness(self.db,'h1',operator_name='Car Operator',
            evidence_ref='CAR-READY',note='Tank noch ungeklärt',fuel_ready=False,
            damage_ready=True,cleaned=True,safe_to_rent=True,now=self.fixture.now+timedelta(minutes=2))


class NullableAuditMigrationTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.row_factory=sqlite3.Row;self.addCleanup(self.db.close)

    def test_sqlite_old_rows_constraints_custom_columns_indexes_and_triggers_survive_once(self):
        for table in ('miet_checkout_handovers','miet_checkout_returns'):
            self.db.execute(f'''CREATE TABLE {table}(hold_id TEXT PRIMARY KEY,mietvorgang_id INTEGER UNIQUE,
                odometer_km INTEGER NOT NULL,protocol_ref TEXT,custom_audit TEXT DEFAULT 'original')''')
            self.db.execute(f"INSERT INTO {table} VALUES('historic',7,12345,'SIGNED-OLD','signed-proof')")
            self.db.execute(f'CREATE INDEX {table}_protocol ON {table}(protocol_ref)')
            self.db.execute(f'''CREATE TRIGGER {table}_immutable BEFORE DELETE ON {table}
                BEGIN SELECT RAISE(ABORT,'audit retained'); END''')
            before=dict(self.db.execute(f'SELECT * FROM {table}').fetchone())
            ensure_optional_odometer(self.db,table)
            self.assertEqual(dict(self.db.execute(f'SELECT * FROM {table}').fetchone()),before)
            self.db.execute(f"INSERT INTO {table}(hold_id,mietvorgang_id,odometer_km) VALUES('trailer',8,NULL)")
            self.assertIsNone(self.db.execute(f"SELECT odometer_km FROM {table} WHERE hold_id='trailer'").fetchone()[0])
            with self.assertRaises(sqlite3.IntegrityError):
                self.db.execute(f"INSERT INTO {table}(hold_id,mietvorgang_id,odometer_km) VALUES('duplicate',7,NULL)")
            with self.assertRaisesRegex(sqlite3.IntegrityError,'audit retained'):self.db.execute(f"DELETE FROM {table} WHERE hold_id='historic'")
            trace=[];self.db.set_trace_callback(trace.append);ensure_optional_odometer(self.db,table);self.db.set_trace_callback(None)
            self.assertFalse(any('DROP TABLE' in sql for sql in trace))
            self.assertIsNotNone(self.db.execute("SELECT name FROM sqlite_master WHERE type='index' AND name=?",(table+'_protocol',)).fetchone())

    def test_failed_sqlite_migration_rolls_back_every_schema_and_row_change(self):
        table='miet_checkout_handovers'
        self.db.execute(f'CREATE TABLE {table}(hold_id TEXT PRIMARY KEY,odometer_km INTEGER NOT NULL)')
        self.db.execute(f"INSERT INTO {table} VALUES('old',123)")
        class FailDrop:
            def execute(_,sql,params=()):
                if sql.startswith('DROP TABLE'):raise RuntimeError('Synthetic failed migration')
                return self.db.execute(sql,params)
        with self.assertRaises(RuntimeError):ensure_optional_odometer(FailDrop(),table)
        self.assertEqual(self.db.execute(f'SELECT odometer_km FROM {table}').fetchone()[0],123)
        self.assertEqual(next(row['notnull'] for row in self.db.execute(f'PRAGMA table_info({table})') if row['name']=='odometer_km'),1)
        self.assertIsNone(self.db.execute("SELECT name FROM sqlite_master WHERE name=?",(table+'_optional_odo',)).fetchone())

    def test_actual_postgres_adapter_uses_idempotent_drop_not_null(self):
        tree=ast.parse((ROOT/'app.py').read_text(encoding='utf-8-sig'))
        names={'PostgresCursor','PostgresConnection','get_insert_table_name','convert_sqlite_sql_to_postgres'}
        nodes=[node for node in tree.body if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in names]
        namespace={'re':re,'DbRow':dict,'timed_database_call':lambda _:lambda f:f}
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-app-pg-adapter','exec'),namespace)
        statements=[];nullable=['NO']
        class Cursor:
            rowcount=1;description=None
            def __enter__(self):return self
            def __exit__(self,*_):return False
            def execute(self,query,params):
                statements.append((query,params));self.description=None
                if 'information_schema.columns' in query:self.description=[SimpleNamespace(name='is_nullable')]
                if 'DROP NOT NULL' in query:nullable[0]='YES'
            def fetchall(self):return [(nullable[0],)] if self.description else []
        adapter=namespace['PostgresConnection'](SimpleNamespace(cursor=Cursor))
        ensure_optional_odometer(adapter,'miet_checkout_handovers');ensure_optional_odometer(adapter,'miet_checkout_handovers')
        self.assertEqual(sum('DROP NOT NULL' in sql for sql,_ in statements),1)
        self.assertFalse(any('RETURNING' in sql for sql,_ in statements))


class TrailerInvoiceTests(unittest.TestCase):
    def setUp(self):
        self.fixture=invoice_fixture.RentalInvoiceTests();self.fixture.setUp();self.addCleanup(self.fixture.doCleanups)
        q={**self.fixture.quote,**MARKERS,'trailer_spec':SPEC,'rental_cents':7000,'daily_cents':7000,'days':1,
            'trailer_early_performance_required':True,'trailer_early_performance':True,
            'vehicle_name':LISTINGS['eduard-4020'],'amount_cents':0,'deposit_charged_cents':0,
            'payment_method':'onsite','deposit_method':'pay_at_pickup','checkout_deposit':False}
        q.pop('long_rental_deposit_policy')
        q['end_slot']=(self.fixture.now+timedelta(days=1)).isoformat()
        payload={**self.fixture.payload,'quote':presign_quote(q,self.fixture.customer,self.fixture.signature)}
        self.fixture.update('UPDATE miet_checkout_holds SET payload=?,payment_intent=NULL',(json.dumps(payload),))
        self.fixture.update('UPDATE miet_checkout_handovers SET odometer_km=NULL')
        self.fixture.update('UPDATE miet_checkout_returns SET odometer_km=NULL,returned_at=?,recorded_at=?',
            ((self.fixture.now+timedelta(days=1)).isoformat(),(self.fixture.now+timedelta(days=1,minutes=1)).isoformat()))

    def test_invoice_requires_real_return_and_uses_only_signed_rent_without_zero_readings(self):
        service=self.fixture.service
        context=service.context('hold-one')
        self.assertTrue(context['eligible']);self.assertEqual(context['invoice_total_cents'],7000)
        self.assertIsNone(context['mileage']['handover_km'])
        row=service.prepare('hold-one',self.fixture.address)
        self.assertEqual(row['state'],'draft')
        lines=self.fixture.provider.posts[0][2]['lineItems']
        self.assertEqual(len(lines),1);self.assertEqual(lines[0]['unitPrice']['grossAmount'],70)
        self.assertIn('Anhängermiete',lines[0]['name']);self.assertNotIn('Mehrkilometer',json.dumps(lines))
        self.assertEqual(service.prepare('hold-one',self.fixture.address)['remote_id'],row['remote_id'])
        self.assertEqual(len(self.fixture.provider.posts),1)

    def test_missing_return_or_fabricated_zero_never_reaches_lexware(self):
        self.fixture.update('UPDATE miet_checkout_returns SET odometer_km=0')
        with self.assertRaises(ValueError):self.fixture.service.prepare('hold-one',self.fixture.address)
        self.assertEqual(self.fixture.provider.calls,[])
        self.fixture.update('DELETE FROM miet_checkout_returns')
        with self.assertRaises(ValueError):self.fixture.service.prepare('hold-one',self.fixture.address)
        self.assertEqual(self.fixture.provider.calls,[])

    def test_complete_real_trailer_handover_damage_annex_return_and_invoice(self):
        from base64 import b64encode
        from hashlib import sha256
        from io import BytesIO
        from pypdf import PdfReader
        from mos_contract_delivery import init_schema as delivery_schema
        from mos_handover import record as handover_record
        from mos_public_contract import signed_payload,canonical,render_pdf
        from mos_vehicle_damage import (POLICY,init_schema as damage_schema,add_damage,
            handover_context,prepare_handover_damage,read_handover_damage)
        from test_mos_vehicle_damage import signature
        db=self.fixture.portal.get_db();self.addCleanup(db.close)
        db.execute('CREATE TABLE mietfahrzeuge(id INTEGER PRIMARY KEY)')
        db.execute('INSERT INTO mietfahrzeuge VALUES(3)')
        for column in ('rueckgabe_datum','start_datum','geaendert_am'):
            db.execute('ALTER TABLE mietvorgaenge ADD COLUMN '+column+' TEXT')
        db.execute('ALTER TABLE miet_checkout_holds ADD COLUMN session_id TEXT')
        db.execute('''CREATE TABLE miet_checkout_contracts (hold_id TEXT PRIMARY KEY,
            contract_json TEXT,contract_sha256 TEXT,pdf_base64 TEXT,pdf_sha256 TEXT,
            signed_at TEXT,signature_png_base64 TEXT)''')
        delivery_schema(db);damage_schema(db)
        db.execute('DELETE FROM miet_checkout_handovers');db.execute('DELETE FROM miet_checkout_returns')
        db.execute("UPDATE mietvorgaenge SET status='aktiv',rueckgabe_datum='',start_datum='11.12.2026'")
        payload=json.loads(db.execute('SELECT payload FROM miet_checkout_holds').fetchone()['payload'])
        q={**payload['quote'],'vehicle_damage_policy':POLICY,'previous_damage_snapshot':[]}
        q=presign_quote(q,self.fixture.customer,self.fixture.signature)
        payload={**payload,'quote':q};frozen_quote=deepcopy(q)
        contract,digest,png=signed_payload(payload)
        pdf=render_pdf(contract,q['signed_at'],png,digest,q['signature_record_hash'],'hold-one')
        pdf_hash=sha256(pdf).hexdigest();signed=invoice_fixture.datetime.fromisoformat(q['signed_at'])
        handed=signed+timedelta(minutes=1)
        db.execute('UPDATE miet_checkout_holds SET payload=?',(json.dumps(payload),))
        db.execute('INSERT INTO miet_checkout_contracts VALUES(?,?,?,?,?,?,?)',
            ('hold-one',canonical(contract),digest,b64encode(pdf).decode(),pdf_hash,q['signed_at'],q['signature_png_base64']))
        db.execute('''INSERT INTO miet_checkout_contract_delivery
            (hold_id,pdf_sha256,recipient,status,enqueued_at,accepted_at)
            VALUES('hold-one',?,?,'sent',?,?)''',
            (pdf_hash,self.fixture.customer['email'],q['signed_at'],(signed+timedelta(seconds=30)).isoformat()))
        add_damage(db,3,position='Linker Kotflügel',description='Kratzer nach Onlinebuchung dokumentiert',
            operator_name='Synthetic Operator',source_hold_id='hold-one',now=signed+timedelta(seconds=20))
        hold=dict(db.execute('SELECT * FROM miet_checkout_holds').fetchone())
        context=handover_context(db,hold,q);self.assertTrue(context['needs_signature'])
        args=dict(reviewed=True,expected_hash=context['current_hash'],handover_odometer_km=None,
            operator_name='Synthetic Operator',now=handed)
        with self.assertRaises(ValueError):prepare_handover_damage(db,hold,q,**args)
        with self.assertRaisesRegex(ValueError,'frühere Buchungsunterschrift'):
            prepare_handover_damage(db,hold,q,signature_data=self.fixture.signature,**args)
        annex=prepare_handover_damage(db,hold,q,signature_data=signature(fresh=True),**args)
        first=handover_record(db,SimpleNamespace(),'hold-one',operator_name='Synthetic Operator',
            odometer_km=None,protocol_ref='TRAILER-HANDOVER',receipt_confirmed=True,
            license_checked=True,fuel_full=False,condition_recorded=True,
            onsite_rent_received=True,onsite_deposit_received=True,onsite_receipt_ref='TRAILER-PAYMENT',
            damage_handover=annex,now=handed)
        self.assertIsNone(first['odometer_km'])
        stored=read_handover_damage(db,'hold-one')
        self.assertTrue(stored['payload']['needs_signature'])
        self.assertIsNone(stored['payload']['handover_odometer_km'])
        self.assertNotEqual(stored['payload']['signature_png_base64'],q['signature_png_base64'])
        document_text='\n'.join(page.extract_text() or '' for page in PdfReader(BytesIO(stored['pdf_bytes'])).pages)
        self.assertIn('Kratzer nach Onlinebuchung dokumentiert',document_text)
        self.assertNotIn('Kilometerstand',document_text)
        end=invoice_fixture.datetime.fromisoformat(q['end_slot'])
        returned=return_record(db,'hold-one',returned_at=end,operator_name='Synthetic Operator',
            odometer_km=None,fuel_full=False,condition_recorded=True,damage_free=True,
            charges_resolved=True,no_objection=True,protocol_ref='TRAILER-RETURN',now=end+timedelta(minutes=1))
        self.assertIsNone(returned['odometer_km']);self.assertEqual(returned['extra_km_review_cents'],0)
        self.assertEqual(json.loads(db.execute('SELECT payload FROM miet_checkout_holds').fetchone()['payload'])['quote'],frozen_quote)
        db.commit()
        row=self.fixture.service.prepare('hold-one',self.fixture.address)
        self.assertEqual(row['state'],'draft')
        lines=self.fixture.provider.posts[0][2]['lineItems']
        self.assertEqual(len(lines),1);self.assertEqual(lines[0]['unitPrice']['grossAmount'],70)
        self.fixture.update('DELETE FROM miet_checkout_returns')
        self.assertEqual(self.fixture.service.prepare('hold-one',self.fixture.address)['remote_id'],row['remote_id'])
        self.assertEqual(len(self.fixture.provider.posts),1)


if __name__=='__main__':unittest.main()

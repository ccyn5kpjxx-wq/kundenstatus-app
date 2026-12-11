"""Synthetic vehicle-damage persistence, fresh signatures and audit integrity."""
import ast
from base64 import b64decode,b64encode
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from io import BytesIO
import json
from pathlib import Path
import re
import socket
import sqlite3
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

from PIL import Image,ImageDraw

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from mos_vehicle_damage import (POLICY,add_damage,resolve_damage,open_damages,history,
    normalize_snapshot,snapshot_hash,handover_context,prepare_handover_damage,
    validate_handover_damage,persist_handover_damage,read_handover_damage,init_schema)
from mos_public_contract import presign_quote,signed_payload,canonical,snapshot_hash as contract_hash


def signature(*,fresh=False):
    image=Image.new('RGBA',(700,180),(255,255,255,0))
    points=[(30,110),(80,40),(130,120),(220,55)]
    if fresh:points=[(20,90),(95,35),(140,100),(240,55),(300,90)]
    ImageDraw.Draw(image).line(points,fill=(20,30,40,255),width=5)
    stream=BytesIO();image.save(stream,'PNG')
    return 'data:image/png;base64,'+b64encode(stream.getvalue()).decode()


class VehicleDamageTests(unittest.TestCase):
    def setUp(self):
        no_network=patch.object(socket.socket,'connect',side_effect=AssertionError('Network forbidden'))
        no_network.start();self.addCleanup(no_network.stop)
        self.db=sqlite3.connect(':memory:');self.db.row_factory=sqlite3.Row;self.addCleanup(self.db.close)
        self.statements=[];self.db.set_trace_callback(self.statements.append)
        self.db.executescript('''CREATE TABLE mietfahrzeuge(id INTEGER PRIMARY KEY);
            INSERT INTO mietfahrzeuge VALUES(3); INSERT INTO mietfahrzeuge VALUES(4);
            CREATE TABLE miet_checkout_holds(id TEXT PRIMARY KEY,mietfahrzeug_id INTEGER,
                mietvorgang_id INTEGER,status TEXT,payload TEXT);
            CREATE TABLE mietvorgaenge(id INTEGER PRIMARY KEY,mietfahrzeug_id INTEGER,status TEXT);
            CREATE TABLE miet_checkout_handovers(hold_id TEXT PRIMARY KEY,mietvorgang_id INTEGER,
                odometer_km INTEGER,operator_name TEXT,handed_at TEXT);
            CREATE TABLE miet_checkout_cancellations(id TEXT PRIMARY KEY);
            CREATE TABLE miet_checkout_contracts(hold_id TEXT PRIMARY KEY,contract_json TEXT,contract_sha256 TEXT,signed_at TEXT,signature_png_base64 TEXT);''')
        init_schema(self.db)
        self.moment=datetime.now(timezone.utc)+timedelta(minutes=1)
        self.old_signature=signature();self.new_signature=signature(fresh=True)
        self.quote={'vehicle_id':3,'vehicle_name':'Synthetischer Mietwagen','vehicle_plate':'TEST-MOS','vehicle_vin':'',
            'rental_cents':39000,'amount_cents':89000,'deposit_charged_cents':50000,'deposit_cents':50000,
            'deposit_authorized_cents':0,'deposit_method':'charge_with_rent_refund_after_return',
            'long_rental_deposit_policy':'paid_at_booking_v1','checkout_deposit':True,
            'start_slot':(self.moment-timedelta(hours=1)).isoformat(),
            'end_slot':(self.moment+timedelta(days=10)).isoformat(),'days':10,'daily_cents':3900,
            'currency':'eur','rules_version':'synthetic-damage-v1','terms_text':'Nur synthetische Mietbedingungen.',
            'included_km':1500,'extra_km_cents':25,'deductible_cents':100000,'test_only':False}
        self.customer={'name':'Synthetischer Mietkunde','email':'synthetic@example.invalid'}
        self.hold,self.q=self.booking('hold-one',11,self.quote)
        self.db.commit()

    def booking(self,hold_id,rental_id,quote):
        q=presign_quote(quote,self.customer,self.old_signature)
        hold={'id':hold_id,'mietfahrzeug_id':quote['vehicle_id'],'mietvorgang_id':rental_id,
              'status':'confirmed','payload':json.dumps({'quote':q,'customer':self.customer})}
        self.db.execute('INSERT INTO mietvorgaenge VALUES(?,?,?)',(rental_id,quote['vehicle_id'],'aktiv'))
        self.db.execute('INSERT INTO miet_checkout_holds VALUES(?,?,?,?,?)',tuple(hold[key] for key in
            ('id','mietfahrzeug_id','mietvorgang_id','status','payload')))
        return hold,q

    def add(self,**changes):
        return add_damage(self.db,3,position=changes.pop('position','Stoßfänger hinten'),
            description=changes.pop('description','Oberflächlicher Kratzer links'),
            operator_name=changes.pop('operator_name','Synthetischer Mitarbeiter'),
            now=changes.pop('now',self.moment),**changes)

    def prepare(self,**changes):
        context=handover_context(self.db,self.hold,self.q)
        args={'reviewed':True,'expected_hash':context['current_hash'],'handover_odometer_km':12000,
              'operator_name':'Synthetischer Mitarbeiter','now':self.moment}
        args.update(changes)
        return prepare_handover_damage(self.db,self.hold,self.q,**args)

    def physical_handover(self,payload):
        self.db.execute('INSERT INTO miet_checkout_handovers VALUES(?,?,?,?,?)',
            (payload['hold_id'],payload['rental_id'],payload['handover_odometer_km'],
             payload['operator_name'],payload['reviewed_at']))

    def save(self,payload,*,pdf=b'%PDF-1.7 synthetic annex\n%%EOF'):
        self.physical_handover(payload)
        return persist_handover_damage(self.db,payload['hold_id'],rental_id=payload['rental_id'],payload=payload,pdf_bytes=pdf)

    def test_persistent_vehicle_facts_carry_forward_across_bookings_without_private_fields(self):
        damage=self.add(source_hold_id='hold-one')
        public=open_damages(self.db,3)
        self.assertEqual(len(public),1);self.assertEqual(set(public[0]),{'id','position','description','recorded_at'})
        self.assertNotIn('Synthetischer Mitarbeiter',json.dumps(public))
        second,q=self.booking('hold-two',12,{**self.quote,'vehicle_damage_policy':POLICY,'previous_damage_snapshot':public})
        self.assertEqual(handover_context(self.db,second,q)['current'],public)
        self.assertFalse(handover_context(self.db,second,q)['needs_signature'])
        self.assertEqual(history(self.db,3)[0]['source_hold_id'],'hold-one')
        self.assertEqual(history(self.db,3)[0]['id'],damage['id'])

    def test_vehicle_isolation_and_source_hold_binding(self):
        self.add()
        self.assertEqual(open_damages(self.db,4),[])
        with self.assertRaises(ValueError):
            add_damage(self.db,4,position='Vorne',description='Kratzer',operator_name='Mitarbeiter',source_hold_id='hold-one')
        with self.assertRaises(ValueError):resolve_damage(self.db,4,open_damages(self.db,3)[0]['id'],operator_name='Mitarbeiter',note='Behoben')

    def test_repair_excludes_future_snapshot_retains_original_contract_and_history(self):
        damage=self.add();public=open_damages(self.db,3)
        hold,q=self.booking('signed-damages',12,{**self.quote,'vehicle_damage_policy':POLICY,'previous_damage_snapshot':public})
        before=deepcopy(q);original_hash=q['signed_contract_hash']
        repaired=resolve_damage(self.db,3,damage['id'],operator_name='Reparateur',note='Poliert und geprüft',now=self.moment+timedelta(hours=1))
        self.assertTrue(repaired['resolved_at']);self.assertEqual(open_damages(self.db,3),[])
        self.assertEqual(history(self.db,3)[0]['description'],damage['description'])
        self.assertEqual(q,before);self.assertEqual(q['signed_contract_hash'],original_hash)
        self.assertTrue(handover_context(self.db,hold,q)['needs_signature'])
        resolve_damage(self.db,3,damage['id'],operator_name='Reparateur',note='Poliert und geprüft')
        with self.assertRaises(ValueError):resolve_damage(self.db,3,damage['id'],operator_name='Anderer Mitarbeiter',note='Anderer Grund')

    def test_same_request_key_deduplicates_and_changed_content_is_rejected(self):
        key=str(uuid4());first=self.add(request_key=key)
        self.assertEqual(self.add(request_key=key,now=self.moment+timedelta(hours=1))['id'],first['id'])
        for changes in ({'description':'Anderer Kratzer'},{'operator_name':'Andere Person'},{'source_hold_id':'hold-one'}):
            with self.subTest(changes=changes),self.assertRaises(ValueError):self.add(request_key=key,**changes)
        self.assertNotEqual(self.add(request_key=str(uuid4()))['id'],first['id'])
        self.assertEqual(len(history(self.db,3)),2)
        with self.assertRaises(ValueError):self.add(request_key=False)

    def test_bounded_canonical_snapshot_rejects_private_fields_duplicates_and_invalid_times(self):
        row={'id':'synthetic','position':'Hinten','description':'Kratzer','recorded_at':'2026-12-11T12:00:00+01:00'}
        canonical_row=normalize_snapshot([row])[0]
        self.assertEqual(canonical_row['recorded_at'],'2026-12-11T11:00:00+00:00')
        self.assertEqual(snapshot_hash([row]),snapshot_hash([canonical_row]))
        for items in ([{**row,'operator_name':'Private Person'}],[row,row],[{**row,'recorded_at':'2026-12-11'}],
                      [{**row,'description':'x'*1001}],tuple([row])):
            with self.subTest(items=items),self.assertRaises(ValueError):normalize_snapshot(items)
        for number in range(32):self.add(position=f'Position {number}')
        with self.assertRaisesRegex(ValueError,'32 offene'):self.add()

    def test_no_change_uses_explicit_review_without_reusing_booking_signature(self):
        payload=self.prepare()
        self.assertFalse(payload['needs_signature']);self.assertEqual(payload['signature_png_base64'],'')
        self.assertEqual(payload['signed_at'],'');self.assertEqual(payload['signed_previous_damage_snapshot'],[])
        with self.assertRaisesRegex(ValueError,'ausdrücklich'):self.prepare(reviewed=False)

    def test_changed_damage_needs_new_signature_and_rejects_prior_booking_signature(self):
        self.add()
        with self.assertRaisesRegex(ValueError,'neue Unterschrift'):self.prepare()
        with self.assertRaisesRegex(ValueError,'Buchungsunterschrift'):self.prepare(signature_data=self.old_signature)
        with self.assertRaises(ValueError):self.prepare(signature_data='data:image/png;base64,broken')
        payload=self.prepare(signature_data=self.new_signature)
        self.assertTrue(payload['needs_signature']);self.assertEqual(payload['customer_name'],self.customer['name'])
        self.assertNotEqual(payload['signature_png_base64'],self.q['signature_png_base64'])
        self.assertEqual(payload['contract_sha256'],self.q['signed_contract_hash'])

    def test_booking_signature_reencoded_as_a_different_png_is_still_not_new(self):
        self.add()
        from PIL.PngImagePlugin import PngInfo
        metadata=PngInfo();metadata.add_text('encoding','synthetic alternative PNG container')
        stream=BytesIO()
        with Image.open(BytesIO(b64decode(self.q['signature_png_base64']))) as image:
            image.save(stream,'PNG',compress_level=9,pnginfo=metadata)
        encoded=b64encode(stream.getvalue()).decode()
        self.assertNotEqual(encoded,self.q['signature_png_base64'])
        with self.assertRaisesRegex(ValueError,'Buchungsunterschrift'):
            self.prepare(signature_data='data:image/png;base64,'+encoded)

    def test_historical_empty_plate_is_preserved_in_the_frozen_annex(self):
        self.quote['vehicle_plate']=''
        q=presign_quote(self.quote,self.customer,self.old_signature)
        self.hold['payload']=json.dumps({'quote':q,'customer':self.customer});self.q=q
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(self.hold['payload'],))
        payload=self.prepare()
        self.assertEqual(payload['vehicle_plate'],'')
        self.assertEqual(self.save(payload)['payload']['vehicle_plate'],'')

    def test_stale_list_quote_and_old_review_are_rejected(self):
        before=handover_context(self.db,self.hold,self.q)['current_hash'];self.add()
        with self.assertRaisesRegex(ValueError,'neu laden'):self.prepare(expected_hash=before,signature_data=self.new_signature)
        payload=self.prepare(signature_data=self.new_signature)
        self.add(position='Tür rechts')
        with self.assertRaisesRegex(ValueError,'erneut prüfen'):
            validate_handover_damage(self.db,self.hold,self.q,payload,now=self.moment)
        payload=self.prepare(signature_data=self.new_signature)
        with self.assertRaisesRegex(ValueError,'unmittelbar'):
            validate_handover_damage(self.db,self.hold,self.q,payload,now=self.moment+timedelta(minutes=11))
        forged={**self.q,'rental_cents':1}
        with self.assertRaisesRegex(ValueError,'Vertragsfassung'):
            prepare_handover_damage(self.db,self.hold,forged,reviewed=True,
                expected_hash=snapshot_hash(open_damages(self.db,3)),signature_data=self.new_signature,
                handover_odometer_km=12000,operator_name='Mitarbeiter',now=self.moment)

    def test_persistence_requires_actual_matching_handover_and_pdf_when_changed(self):
        self.add();payload=self.prepare(signature_data=self.new_signature)
        with self.assertRaisesRegex(ValueError,'PDF'):persist_handover_damage(self.db,'hold-one',rental_id=11,payload=payload)
        with self.assertRaisesRegex(ValueError,'tatsächlich'):
            persist_handover_damage(self.db,'hold-one',rental_id=11,payload=payload,pdf_bytes=b'%PDF-1.7 test\n%%EOF')
        self.physical_handover({**payload,'handover_odometer_km':12001})
        with self.assertRaisesRegex(ValueError,'Übergabedaten'):
            persist_handover_damage(self.db,'hold-one',rental_id=11,payload=payload,pdf_bytes=b'%PDF-1.7 test\n%%EOF')

    def test_idempotent_frozen_annex_survives_future_repairs_and_detects_tampering(self):
        damage=self.add();payload=self.prepare(signature_data=self.new_signature)
        row=self.save(payload);old_pdf=row['pdf_bytes']
        self.assertEqual(persist_handover_damage(self.db,'hold-one',rental_id=11,payload=payload,pdf_bytes=old_pdf)['payload_sha256'],row['payload_sha256'])
        with self.assertRaises(ValueError):persist_handover_damage(self.db,'hold-one',rental_id=11,payload={**payload,'handover_odometer_km':12001},pdf_bytes=old_pdf)
        resolve_damage(self.db,3,damage['id'],operator_name='Reparateur',note='Poliert und geprüft',now=self.moment+timedelta(hours=1))
        self.assertEqual(read_handover_damage(self.db,'hold-one')['pdf_bytes'],old_pdf)
        self.assertEqual(read_handover_damage(self.db,'hold-one')['payload']['previous_damage_snapshot'],payload['previous_damage_snapshot'])
        self.db.execute("UPDATE miet_checkout_handover_damages SET pdf_base64=?",(b64encode(b'%PDF-other\n%%EOF').decode(),))
        with self.assertRaisesRegex(ValueError,'Prüfsumme'):read_handover_damage(self.db,'hold-one')

    def test_annex_and_physical_handover_rollback_together_on_failed_validation(self):
        self.add();self.db.commit();payload=self.prepare(signature_data=self.new_signature)
        with self.assertRaises(ValueError):
            with self.db:
                self.physical_handover(payload)
                persist_handover_damage(self.db,'hold-one',rental_id=11,payload=payload,pdf_bytes=b'invalid')
        self.assertIsNone(self.db.execute('SELECT hold_id FROM miet_checkout_handovers').fetchone())
        self.assertIsNone(read_handover_damage(self.db,'hold-one'))

    def test_legacy_signed_contract_fallback_does_not_change_quote_or_old_hash(self):
        contract,digest,_=signed_payload(json.loads(self.hold['payload']))
        legacy={key:value for key,value in self.q.items() if key not in
                ('signature_png_base64','signed_at','signed_contract_hash','signature_record_hash')}
        hold={**self.hold,'payload':json.dumps({'quote':legacy,'customer':self.customer})}
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(hold['payload'],))
        self.db.execute('INSERT INTO miet_checkout_contracts VALUES(?,?,?,?,?)',
            ('hold-one',canonical(contract),digest,self.q['signed_at'],self.q['signature_png_base64']))
        self.add()
        with self.assertRaisesRegex(ValueError,'Buchungsunterschrift'):
            prepare_handover_damage(self.db,hold,legacy,reviewed=True,
                expected_hash=snapshot_hash(open_damages(self.db,3)),signature_data=self.old_signature,
                handover_odometer_km=12000,operator_name='Mitarbeiter',now=self.moment)
        prepared=prepare_handover_damage(self.db,hold,legacy,reviewed=True,
            expected_hash=snapshot_hash(open_damages(self.db,3)),signature_data=self.new_signature,
            handover_odometer_km=12000,operator_name='Mitarbeiter',now=self.moment)
        self.assertEqual(prepared['contract_sha256'],digest)
        self.assertNotIn('vehicle_damage_policy',legacy)
        self.assertEqual(contract_hash(contract),digest)

    def test_actual_annex_renderer_roundtrip_preserves_pdf_and_new_signature(self):
        from mos_damage_document import render_handover_damage_pdf
        self.add();payload=self.prepare(signature_data=self.new_signature)
        raw_signature=b64decode(payload['signature_png_base64'])
        pdf=render_handover_damage_pdf(payload,signaturebytes=raw_signature)
        stored=self.save(payload,pdf=pdf)
        self.assertEqual(stored['pdf_bytes'],pdf)
        self.assertEqual(stored['signature_bytes'],raw_signature)
        self.assertTrue(pdf.startswith(b'%PDF-'))

    def test_real_handover_record_renders_and_persists_annex_in_the_physical_transaction(self):
        from hashlib import sha256
        from mos_handover import init_schema as handover_schema,record
        from mos_contract_delivery import init_schema as delivery_schema
        for column,kind in (('payment_intent','TEXT'),('session_id','TEXT')):
            self.db.execute(f'ALTER TABLE miet_checkout_holds ADD COLUMN {column} {kind}')
        for column,kind in (('rueckgabe_datum',"TEXT DEFAULT ''"),('start_datum',"TEXT DEFAULT ''")):
            self.db.execute(f'ALTER TABLE mietvorgaenge ADD COLUMN {column} {kind}')
        for column,kind in (('protocol_ref','TEXT'),('customer_receipt_confirmed','INTEGER'),
                            ('license_checked','INTEGER'),('fuel_full','INTEGER'),('condition_recorded','INTEGER')):
            self.db.execute(f'ALTER TABLE miet_checkout_handovers ADD COLUMN {column} {kind}')
        self.db.execute('ALTER TABLE miet_checkout_contracts ADD COLUMN pdf_base64 TEXT')
        self.db.execute('ALTER TABLE miet_checkout_contracts ADD COLUMN pdf_sha256 TEXT')
        handover_schema(self.db);delivery_schema(self.db)
        quote={**self.quote,'payment_method':'onsite','deposit_method':'pay_at_pickup',
               'amount_cents':0,'deposit_charged_cents':0,'checkout_deposit':False,
               'vehicle_damage_policy':POLICY,'previous_damage_snapshot':[]}
        quote.pop('long_rental_deposit_policy')
        self.q=presign_quote(quote,self.customer,self.old_signature)
        self.hold['payload']=json.dumps({'quote':self.q,'customer':self.customer})
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(self.hold['payload'],))
        contract,digest,_=signed_payload(json.loads(self.hold['payload']))
        contract_pdf=b'%PDF-1.7 synthetic original booking contract\n%%EOF'
        pdf_hash=sha256(contract_pdf).hexdigest()
        self.db.execute('''INSERT INTO miet_checkout_contracts
            (hold_id,contract_json,contract_sha256,signed_at,signature_png_base64,pdf_base64,pdf_sha256)
            VALUES(?,?,?,?,?,?,?)''',('hold-one',canonical(contract),digest,self.q['signed_at'],
                self.q['signature_png_base64'],b64encode(contract_pdf).decode(),pdf_hash))
        accepted=(self.moment-timedelta(seconds=10)).isoformat()
        self.db.execute('''INSERT INTO miet_checkout_contract_delivery
            (hold_id,pdf_sha256,recipient,status,enqueued_at,accepted_at)
            VALUES(?,?,?,'sent',?,?)''',('hold-one',pdf_hash,self.customer['email'],accepted,accepted))
        self.add();self.db.commit()
        payload=self.prepare(signature_data=self.new_signature)
        with self.db:
            result=record(self.db,SimpleNamespace(),'hold-one',damage_handover=payload,
                operator_name=payload['operator_name'],odometer_km=payload['handover_odometer_km'],
                protocol_ref='SYNTHETIC-HANDOVER',receipt_confirmed=True,license_checked=True,
                fuel_full=True,condition_recorded=True,onsite_rent_received=True,
                onsite_deposit_received=True,onsite_receipt_ref='SYNTHETIC-CASH-RECEIPT',
                now=self.moment+timedelta(seconds=1))
        self.assertEqual(result['mietvorgang_id'],11)
        frozen=read_handover_damage(self.db,'hold-one')
        self.assertEqual(frozen['payload'],payload);self.assertTrue(frozen['pdf_bytes'].startswith(b'%PDF-'))
        self.assertEqual(self.db.execute('SELECT status FROM miet_checkout_contract_delivery').fetchone()['status'],'sent')

    def test_actual_postgres_adapter_never_appends_nonexistent_id_to_annex_insert(self):
        self.add();payload=self.prepare(signature_data=self.new_signature);self.save(payload)
        inserts=[sql for sql in self.statements if sql.lstrip().startswith(('INSERT INTO mietfahrzeug_schaeden','INSERT INTO miet_checkout_handover_damages'))]
        tree=ast.parse((ROOT/'app.py').read_text(encoding='utf-8-sig'))
        names={'PostgresCursor','PostgresConnection','get_insert_table_name','convert_sqlite_sql_to_postgres'}
        nodes=[node for node in tree.body if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in names]
        namespace={'re':re,'DbRow':dict,'timed_database_call':lambda _:lambda f:f}
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-app-pg-adapter','exec'),namespace)
        statements=[]
        class Cursor:
            rowcount=1;description=None
            def __enter__(self):return self
            def __exit__(self,*_):return False
            def execute(self,query,params):statements.append(query)
            def fetchall(self):return []
        self.assertEqual(len(inserts),2)
        for sql in inserts:namespace['PostgresConnection'](SimpleNamespace(cursor=Cursor)).execute(sql)
        self.assertTrue(all('RETURNING' in sql for sql in statements))
        self.assertIn('RETURNING hold_id',statements[-1]);self.assertNotIn('RETURNING id',statements[-1])


if __name__=='__main__':unittest.main()

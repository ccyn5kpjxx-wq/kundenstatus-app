"""Isolated MOS invoice drafts: real signed quotes, stubbed Lexware, no sockets."""
import ast
from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from decimal import Decimal
from functools import wraps
from io import BytesIO
import json
from pathlib import Path
import re
import socket
import sqlite3
import sys
import tempfile
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs
from uuid import uuid4

from flask import Flask,abort,session
from PIL import Image,ImageDraw

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from mos_public_contract import presign_quote
from mos_handover import init_schema as init_handover_schema
from mos_return import init_schema as init_return_schema
from mos_rental_invoice import (RentalInvoiceService,RentalInvoiceError,LexwareRentalInvoices,
    register_mos_rental_invoices,init_schema,build_invoice_payload)
from shop_lexware_invoices import ShopLexwareError
from werkstatt_kontakt import public_workshop_contact


class StubProvider:
    def __init__(self):self.rows={};self.calls=[];self.lose_reply=False
    def request(self,method,path,*,payload=None,query=''):
        self.calls.append((method,path,deepcopy(payload),query))
        if method=='GET' and path=='/v1/voucherlist':
            day=parse_qs(query.lstrip('?'))['voucherDateFrom'][0]
            content=[{'id':key,'voucherType':'invoice','totalAmount':row['totalPrice']['totalGrossAmount']}
                for key,row in self.rows.items() if row['voucherDate'][:10]==day]
            return {'content':content,'last':True,'totalElements':len(content),'number':0}
        if method=='POST' and path=='/v1/invoices':
            if query:raise AssertionError('No finalize query is permitted')
            key=str(uuid4());row=deepcopy(payload)
            row.update(id=key,voucherStatus='draft',voucherNumber='')
            row['totalPrice']['totalGrossAmount']=float(sum(Decimal(str(p['quantity']))*Decimal(str(p['unitPrice']['grossAmount'])) for p in row['lineItems']))
            self.rows[key]=row
            if self.lose_reply:raise ShopLexwareError('lexware_invoice_response_unavailable')
            return {'id':key}
        if method=='GET' and path.startswith('/v1/invoices/'):
            return deepcopy(self.rows[path.rsplit('/',1)[1]])
        raise AssertionError((method,path))
    @property
    def posts(self):return [call for call in self.calls if call[0]=='POST']


class StubAdapter(LexwareRentalInvoices):
    def __init__(self,provider):self.provider=provider;self.portal=SimpleNamespace()
    def configured(self):return True
    def _request(self,*args,**kwargs):return self.provider.request(*args,**kwargs)


class RentalInvoiceTests(unittest.TestCase):
    def setUp(self):
        self.no_network=patch.object(socket.socket,'connect',side_effect=AssertionError('Network forbidden'))
        self.no_network.start();self.addCleanup(self.no_network.stop)
        directory=tempfile.TemporaryDirectory(prefix='mos-rental-invoice-');self.addCleanup(directory.cleanup)
        self.path=Path(directory.name)/'synthetic.sqlite3';self.statements=[]
        def db():
            con=sqlite3.connect(self.path,timeout=10);con.row_factory=sqlite3.Row
            con.set_trace_callback(self.statements.append);return con
        self.portal=SimpleNamespace(get_db=db,USE_POSTGRES=False)
        self.provider=StubProvider();self.adapter=StubAdapter(self.provider)
        self.now=datetime.now(timezone.utc)
        self.service=RentalInvoiceService(self.portal,self.adapter,clock=lambda:self.now)
        con=db()
        con.executescript('''CREATE TABLE miet_checkout_holds
            (id TEXT PRIMARY KEY,mietvorgang_id INTEGER,mietfahrzeug_id INTEGER,payload TEXT,status TEXT,payment_intent TEXT);
            CREATE TABLE mietvorgaenge(id INTEGER PRIMARY KEY,mietfahrzeug_id INTEGER,status TEXT);
            CREATE TABLE miet_checkout_cancellations(id TEXT PRIMARY KEY);''')
        init_schema(con)
        from mos_withdrawal import init_schema as withdrawal_schema
        withdrawal_schema(con)
        init_handover_schema(con);init_return_schema(con)
        image=Image.new('RGBA',(700,180),(255,255,255,0))
        ImageDraw.Draw(image).line([(30,110),(80,40),(130,120),(220,55)],fill=(20,30,40,255),width=5)
        output=BytesIO();image.save(output,'PNG');self.signature='data:image/png;base64,'+b64encode(output.getvalue()).decode()
        self.quote={'rental_cents':39000,'amount_cents':89000,'deposit_charged_cents':50000,
            'deposit_cents':50000,'deposit_authorized_cents':0,'deposit_method':'charge_with_rent_refund_after_return',
            'long_rental_deposit_policy':'paid_at_booking_v1','checkout_deposit':True,
            'vehicle_id':3,'vehicle_name':'Synthetischer Mietwagen','vehicle_plate':'TEST-MOS','vehicle_vin':'',
            'start_slot':self.now.isoformat(),'end_slot':(self.now+timedelta(days=10)).isoformat(),
            'days':10,'daily_cents':3900,'currency':'eur','rules_version':'synthetic-v1',
            'terms_text':'Nur synthetische Mietbedingungen.','included_km':1500,'extra_km_cents':25,
            'deductible_cents':100000,'test_only':False}
        self.customer={'name':'Synthetischer Mietkunde','email':'synthetic@example.invalid'}
        self.payload={'customer':self.customer,'quote':presign_quote(self.quote,self.customer,self.signature)}
        con.execute("INSERT INTO mietvorgaenge VALUES(11,3,'zurueck')")
        con.execute("INSERT INTO miet_checkout_holds VALUES('hold-one',11,3,?,'confirmed','pi_synthetic')",(json.dumps(self.payload),))
        con.execute('''INSERT INTO miet_checkout_handovers VALUES
            ('hold-one',11,?,'Synthetic Operator',1000,'SYNTHETIC-HANDOVER',1,1,1,1)''',(self.now.isoformat(),))
        con.execute('''INSERT INTO miet_checkout_returns VALUES
            ('hold-one',11,?,?,'Synthetic Operator',2000,1,1,1,1,1,'SYNTHETIC-RETURN','',0,0)''',
            ((self.now+timedelta(days=10)).isoformat(),(self.now+timedelta(days=10,minutes=1)).isoformat()))
        con.commit();con.close()
        self.address={'name':'Synthetischer Mietkunde','street':'Teststraße 1','zip':'74821','city':'Mosbach'}

    def update(self,sql,params=()):
        db=self.portal.get_db()
        try:db.execute(sql,params);db.commit()
        finally:db.close()

    def test_preview_uses_signed_rent_and_does_not_contact_provider(self):
        context=self.service.context('hold-one')
        self.assertEqual(context['quote']['rental_cents'],39000)
        self.assertEqual(context['billing']['name'],self.customer['name'])
        self.assertEqual(context['mileage']['extra_km'],0);self.assertEqual(context['invoice_total_cents'],39000)
        self.assertIsNone(context['invoice']);self.assertEqual(self.provider.calls,[])

    def test_draft_excludes_deposit_is_unique_and_has_no_final_number(self):
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'draft');self.assertEqual(row['voucher_number'],'')
        self.assertEqual(len(self.provider.posts),1)
        payload=self.provider.posts[0][2]
        self.assertEqual(payload['lineItems'][0]['unitPrice']['grossAmount'],390.0)
        self.assertIn('Kaution',payload['remark']);self.assertNotIn('?finalize',self.provider.posts[0][3])
        again=self.service.prepare('hold-one',{**self.address,'name':'Must not change'})
        self.assertEqual(row['remote_id'],again['remote_id']);self.assertEqual(len(self.provider.posts),1)

    def test_missing_handover_return_invalid_odometer_and_incomplete_return_block_before_claim(self):
        cases=[("DELETE FROM miet_checkout_handovers",'Übergabe'),
               ("DELETE FROM miet_checkout_returns",'Rückgabe'),
               ("UPDATE miet_checkout_returns SET odometer_km=999",'Kilometer'),
               ("UPDATE miet_checkout_returns SET odometer_km=2000.5",'Kilometer'),
               ("UPDATE miet_checkout_returns SET mietvorgang_id=999",'Rückgabe'),
               ("UPDATE mietvorgaenge SET status='aktiv'",'Rückgabe')]
        for sql,label in cases:
            with self.subTest(sql=sql):
                db=self.portal.get_db()
                try:
                    db.execute('BEGIN');db.execute(sql)
                    # Preserve a disposable fixture copy instead of committing
                    # conflicting cases into each other's source records.
                    snapshot='\n'.join(db.iterdump());db.rollback()
                finally:db.close()
                case_path=self.path.with_name('case.sqlite3')
                if case_path.exists():case_path.unlink()
                case=sqlite3.connect(case_path);case.executescript(snapshot);case.close()
                def connect():
                    db=sqlite3.connect(case_path);db.row_factory=sqlite3.Row;return db
                service=RentalInvoiceService(SimpleNamespace(get_db=connect,USE_POSTGRES=False),self.adapter)
                context=service.context('hold-one')
                self.assertFalse(context['eligible']);self.assertTrue(context['mileage_error'])
                with self.assertRaises((RentalInvoiceError,ValueError)):service.prepare('hold-one',self.address)
                self.assertIsNone(service.context('hold-one')['invoice'])
                self.assertEqual(self.provider.calls,[])

    def test_excess_kilometers_add_exact_signed_unit_price_and_freeze_audit(self):
        self.update('UPDATE miet_checkout_returns SET odometer_km=2700,extra_km_review_cents=5000')
        self.portal.app=SimpleNamespace(config={'MOS_PUBLIC_BOOKING':{'extra_km_cents':999}})
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'draft')
        lines=self.provider.posts[0][2]['lineItems']
        self.assertEqual(len(lines),2)
        self.assertEqual((lines[1]['quantity'],lines[1]['unitPrice']['grossAmount'],lines[1]['unitPrice']['taxRatePercentage']),(200,0.25,19))
        self.assertIn('Übergabe 1000 km; Rückgabe 2700 km;',lines[1]['description'])
        context=self.service.context('hold-one')
        self.assertEqual(context['invoice_total_cents'],44000)
        self.assertEqual(context['mileage']['extra_cents'],5000)
        self.service.prepare('hold-one',self.address);self.assertEqual(len(self.provider.posts),1)

    def test_withdrawal_arriving_after_claim_blocks_first_lexware_post(self):
        from mos_withdrawal import submit
        self.portal.app=SimpleNamespace(secret_key='synthetic-withdrawal-only')
        original=self.service._assert_frozen_mileage
        def declaration_then_check(hold_id):
            submit(self.portal,{'name':'Synthetischer Mietkunde','email':'synthetic@example.invalid',
                'contract_reference':hold_id},'synthetic-invoice-withdrawal-key',ip='test')
            return original(hold_id)
        with patch.object(self.service,'_assert_frozen_mileage',side_effect=declaration_then_check):
            row=self.service.prepare('hold-one',self.address)
        self.assertEqual(self.provider.posts,[])
        self.assertEqual(row['state'],'unknown')
        self.assertIsNone(row['remote_id'])

    def test_fractional_unit_euros_keep_exact_integer_cent_total(self):
        self.quote['extra_km_cents']=29
        self.payload['quote']=presign_quote(self.quote,self.customer,self.signature)
        self.update('UPDATE miet_checkout_holds SET payload=?',(json.dumps(self.payload),))
        self.update('UPDATE miet_checkout_returns SET odometer_km=2517,extra_km_review_cents=493')
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'draft')
        self.assertEqual(self.service.context('hold-one')['invoice_total_cents'],39493)
        self.assertEqual(self.provider.posts[0][2]['lineItems'][1]['quantity'],17)

    def test_inconsistent_return_charge_and_changed_source_after_claim_do_not_contact_provider(self):
        self.update('UPDATE miet_checkout_returns SET odometer_km=2700')
        with self.assertRaises((RentalInvoiceError,ValueError)):self.service.prepare('hold-one',self.address)
        self.assertEqual(self.provider.calls,[])
        self.update('UPDATE miet_checkout_returns SET odometer_km=2000')
        check=self.service._assert_frozen_mileage
        def changed(hold_id):
            self.update('UPDATE miet_checkout_returns SET odometer_km=2100')
            return check(hold_id)
        with patch.object(self.service,'_assert_frozen_mileage',side_effect=changed):
            row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'unknown');self.assertEqual(self.provider.calls,[])

    def test_existing_invoice_keeps_frozen_mileage_when_later_records_change(self):
        row=self.service.prepare('hold-one',self.address)
        self.update('UPDATE miet_checkout_returns SET odometer_km=2700,extra_km_review_cents=5000')
        context=self.service.context('hold-one')
        self.assertEqual(context['mileage']['return_km'],2000)
        self.assertEqual(context['invoice_total_cents'],39000)
        self.assertEqual(self.service.prepare('hold-one',self.address)['remote_id'],row['remote_id'])
        self.assertEqual(len(self.provider.posts),1)

    def test_legacy_invoice_without_mileage_audit_stays_recoverable_and_printable(self):
        row=self.service.prepare('hold-one',self.address)
        self.update('DELETE FROM miet_checkout_invoice_mileage')
        self.update('DELETE FROM miet_checkout_handovers');self.update('DELETE FROM miet_checkout_returns')
        self.update("UPDATE mietvorgaenge SET status='aktiv'")
        context=self.service.context('hold-one')
        self.assertIsNone(context['mileage']);self.assertEqual(context['invoice_total_cents'],39000)
        self.assertEqual(self.service.prepare('hold-one',self.address)['remote_id'],row['remote_id'])
        self.assertEqual(self.service.refresh('hold-one')['state'],'draft')
        self.provider.rows[row['remote_id']].update(voucherStatus='open',voucherNumber='RE-LEGACY-11')
        with patch('werkstatt_buero_anbindung.read_official_lexware_file',return_value=b'%PDF-1.7 old original\n%%EOF'),\
                patch('werkstatt_rechnungsquelle._throttle'):
            self.assertEqual(self.service.pdf('hold-one')[1],'Rechnung-RE-LEGACY-11.pdf')
        self.assertEqual(len(self.provider.posts),1)

    def test_missing_address_never_claims_or_posts(self):
        for changes in ({'street':''},{'zip':'123'},{'name':'Injection\nHeader'},{'countryCode':'US'}):
            with self.subTest(changes=changes),self.assertRaises(RentalInvoiceError):
                self.service.prepare('hold-one',{**self.address,**changes})
        self.assertIsNone(self.service.context('hold-one')['invoice']);self.assertEqual(self.provider.posts,[])

    def test_onsite_rental_invoice_uses_rent_even_though_online_payment_is_zero(self):
        q={**self.quote,'amount_cents':0,'deposit_charged_cents':0,'payment_method':'onsite',
           'deposit_method':'pay_at_pickup','checkout_deposit':False}
        q.pop('long_rental_deposit_policy')
        self.payload['quote']=presign_quote(q,self.customer,self.signature)
        self.update('UPDATE miet_checkout_holds SET payload=?,payment_intent=NULL',(json.dumps(self.payload),))
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'draft')
        self.assertEqual(self.provider.posts[0][2]['lineItems'][0]['unitPrice']['grossAmount'],390)
        self.assertNotIn('bereits bezahlt',self.provider.posts[0][2]['remark'].lower())

    def test_changed_unsigned_amount_is_not_used(self):
        self.payload['quote']['rental_cents']=1
        self.update('UPDATE miet_checkout_holds SET payload=?',(json.dumps(self.payload),))
        with self.assertRaises(RentalInvoiceError):self.service.prepare('hold-one',self.address)
        self.assertEqual(self.provider.posts,[])

    def test_test_open_cancelled_or_wrong_rental_cannot_be_invoiced(self):
        for sql in ("UPDATE miet_checkout_holds SET status='pending'", "INSERT INTO miet_checkout_cancellations VALUES('hold-one')",
                    "UPDATE mietvorgaenge SET mietfahrzeug_id=99", "UPDATE miet_checkout_holds SET payment_intent=NULL"):
            with self.subTest(sql=sql):
                self.update(sql)
                with self.assertRaises(RentalInvoiceError):self.service.prepare('hold-one',self.address)
                self.update("UPDATE miet_checkout_holds SET status='confirmed',payment_intent='pi_synthetic'")
                self.update('DELETE FROM miet_checkout_cancellations');self.update('UPDATE mietvorgaenge SET mietfahrzeug_id=3')
        self.assertEqual(self.provider.posts,[])

    def test_lost_post_reply_only_recovers_existing_uuid(self):
        self.provider.lose_reply=True
        unknown=self.service.prepare('hold-one',self.address);self.assertEqual(unknown['state'],'unknown')
        self.service.prepare('hold-one',self.address);self.assertEqual(len(self.provider.posts),1)
        recovered=self.service.refresh('hold-one')
        self.assertEqual(recovered['state'],'draft');self.assertIn(recovered['remote_id'],self.provider.rows)
        self.assertEqual(len(self.provider.posts),1)

    def test_empty_recovery_never_reissues_an_uncertain_post(self):
        self.provider.lose_reply=True;self.service.prepare('hold-one',self.address);self.provider.rows.clear()
        self.assertEqual(self.service.refresh('hold-one')['state'],'unknown')
        self.service.prepare('hold-one',self.address);self.assertEqual(len(self.provider.posts),1)

    def existing_remote(self,*,gross=390):
        context=self.service.context('hold-one')
        payload=build_invoice_payload(context['hold'],context['quote'],self.address,now=self.now,mileage=context['mileage'])
        remote_id=str(uuid4());raw=deepcopy(payload)
        raw.update(id=remote_id,voucherStatus='draft',voucherNumber='')
        raw['totalPrice']['totalGrossAmount']=gross
        raw['lineItems'][0]['unitPrice']['grossAmount']=gross
        self.provider.rows[remote_id]=raw
        return remote_id

    def test_existing_same_reference_with_edited_amount_never_creates_a_second_draft(self):
        remote_id=self.existing_remote(gross=391)
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'unknown');self.assertIsNone(row['remote_id'])
        self.assertEqual(self.provider.posts,[]);self.assertEqual(list(self.provider.rows),[remote_id])
        self.service.prepare('hold-one',self.address)
        with self.assertRaises((RentalInvoiceError,ShopLexwareError)):self.service.refresh('hold-one')
        self.assertEqual(self.provider.posts,[])

    def test_existing_identical_reference_is_adopted_without_another_post(self):
        remote_id=self.existing_remote()
        row=self.service.prepare('hold-one',self.address)
        self.assertEqual(row['state'],'draft');self.assertEqual(row['remote_id'],remote_id)
        self.assertEqual(self.provider.posts,[])

    def test_parallel_clicks_share_the_committed_claim(self):
        entered=Event();release=Event();create=self.adapter.create_invoice
        def delayed(*args,**kwargs):entered.set();release.wait(5);return create(*args,**kwargs)
        with patch.object(self.adapter,'create_invoice',side_effect=delayed),ThreadPoolExecutor(max_workers=2) as pool:
            first=pool.submit(self.service.prepare,'hold-one',self.address)
            self.assertTrue(entered.wait(5))
            second=pool.submit(self.service.prepare,'hold-one',self.address)
            self.assertEqual(second.result(timeout=5)['state'],'preparing')
            release.set();self.assertEqual(first.result(timeout=5)['state'],'draft')
        self.assertEqual(len(self.provider.posts),1)

    def test_second_hold_cannot_invoice_the_same_rental(self):
        self.service.prepare('hold-one',self.address)
        self.update("INSERT INTO miet_checkout_holds SELECT 'hold-two',mietvorgang_id,mietfahrzeug_id,payload,status,payment_intent FROM miet_checkout_holds")
        with self.assertRaises(RentalInvoiceError):self.service.prepare('hold-two',self.address)
        self.assertEqual(len(self.provider.posts),1)

    def test_invoice_payload_corruption_and_remote_changes_fail_closed(self):
        row=self.service.prepare('hold-one',self.address)
        self.provider.rows[row['remote_id']]['lineItems'][0]['description']='Different rental period'
        with self.assertRaises(RentalInvoiceError):self.service.refresh('hold-one')
        self.assertEqual(self.service.context('hold-one')['invoice']['state'],'unknown')
        self.update("UPDATE miet_checkout_invoices SET invoice_json='{}'")
        with self.assertRaises(RentalInvoiceError):self.service.context('hold-one')

    def test_draft_print_never_creates_or_fabricates_pdf(self):
        self.service.prepare('hold-one',self.address)
        with patch('werkstatt_buero_anbindung.read_official_lexware_file') as file:
            with self.assertRaisesRegex(RentalInvoiceError,'kein Rechnungs-PDF'):self.service.pdf('hold-one')
            file.assert_not_called()
        self.assertEqual(len(self.provider.posts),1)

    def test_manually_finalized_same_uuid_prints_existing_official_pdf(self):
        row=self.service.prepare('hold-one',self.address)
        self.provider.rows[row['remote_id']].update(voucherStatus='open',voucherNumber='RE-SYNTHETIC-11')
        original=b'%PDF-1.7 synthetic accounting original\n%%EOF'
        with patch('werkstatt_buero_anbindung.read_official_lexware_file',return_value=original) as file,\
                patch('werkstatt_rechnungsquelle._throttle'):
            raw,filename=self.service.pdf('hold-one')
            self.assertEqual(raw,original);self.assertEqual(filename,'Rechnung-RE-SYNTHETIC-11.pdf')
            self.assertEqual(file.call_args.args[1],'/v1/invoices/'+row['remote_id']+'/file')
        self.assertEqual(len(self.provider.posts),1)

    def test_actual_postgres_adapter_preserves_natural_key_insert(self):
        self.service.prepare('hold-one',self.address)
        inserts=[text for text in self.statements if text.lstrip().startswith(('INSERT INTO miet_checkout_invoices','INSERT INTO miet_checkout_invoice_mileage'))]
        parsed=ast.parse((ROOT/'app.py').read_text(encoding='utf-8-sig'))
        names={'PostgresCursor','PostgresConnection','get_insert_table_name','convert_sqlite_sql_to_postgres'}
        selected=[node for node in parsed.body if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in names]
        namespace={'re':re,'DbRow':dict,'timed_database_call':lambda _:lambda f:f}
        exec(compile(ast.Module(body=selected,type_ignores=[]),'actual-app-pg-adapter','exec'),namespace)
        statements=[]
        class Cursor:
            rowcount=1;description=None
            def __enter__(self):return self
            def __exit__(self,*_):return False
            def execute(self,query,params):statements.append(query)
            def fetchall(self):return []
        self.assertEqual(len(inserts),2)
        for sql in inserts:namespace['PostgresConnection'](SimpleNamespace(cursor=Cursor)).execute(sql)
        for statement in statements:
            self.assertIn('RETURNING hold_id',statement);self.assertNotIn('RETURNING id',statement)

    def web(self):
        app=Flask(__name__,template_folder=str(ROOT/'templates'),static_folder=str(ROOT/'static'))
        app.secret_key='synthetic-invoice-tests';app.config['MOS_PUBLIC_BOOKING']={'mode':'live'}
        def admin_required(fn):
            @wraps(fn)
            def wrapped(*args,**kwargs):
                if not session.get('admin'):abort(401)
                return fn(*args,**kwargs)
            return wrapped
        app.add_url_rule('/mieten/','mos_public.index',lambda:'Synthetic')
        app.add_url_rule('/mieten/admin','mos_public.admin_bookings',lambda:'Synthetic')
        app.add_url_rule('/impressum','impressum_seite',lambda:'Synthetic')
        app.add_url_rule('/datenschutz','datenschutz_seite',lambda:'Synthetic')
        app.jinja_env.filters['mos_slot']=lambda value:value
        app.jinja_env.globals['csrf_field']=lambda:'<input name="csrf_token" value="synthetic-csrf">'
        app.context_processor(lambda:{'werkstatt_oeffentlich':public_workshop_contact()})
        self.portal.app=app;self.portal.admin_required=admin_required
        register_mos_rental_invoices(self.portal,adapter=self.adapter)
        client=app.test_client()
        with client.session_transaction() as state:state.update(admin=True,csrf_token='synthetic-csrf')
        return app,client

    def test_web_preview_and_explicit_csrf_click_only(self):
        _,client=self.web();url='/mieten/admin/hold-one/rechnung'
        page=client.get(url);self.assertEqual(page.status_code,200)
        self.assertNotIn('TEST · Keine echte',page.get_data(as_text=True));self.assertEqual(self.provider.calls,[])
        self.assertEqual(client.get(url+'/erstellen').status_code,405)
        form={**self.address,'reviewed':'yes','amount_cents':'1'}
        self.assertEqual(client.post(url+'/erstellen',data=form).status_code,400)
        result=client.post(url+'/erstellen',data={**form,'csrf_token':'synthetic-csrf'})
        self.assertEqual(result.status_code,303);self.assertTrue(result.location.startswith('https://app.lexware.de/permalink/invoices/edit/'))
        self.assertEqual(self.provider.posts[0][2]['lineItems'][0]['unitPrice']['grossAmount'],390)
        again=client.post(url+'/erstellen',data={**form,'csrf_token':'synthetic-csrf'})
        self.assertEqual(again.location,result.location);self.assertEqual(len(self.provider.posts),1)
        with client.session_transaction() as state:state.clear()
        self.assertEqual(client.post(url+'/erstellen',data=form).status_code,401)

    def test_draft_print_redirect_explains_limit_and_never_issues_invoice(self):
        _,client=self.web();self.service.prepare('hold-one',self.address)
        response=client.get('/mieten/admin/hold-one/rechnung/drucken',follow_redirects=True)
        self.assertEqual(response.status_code,200)
        self.assertIn('Bitte denselben Entwurf in Lexware prüfen und fertigstellen.',response.get_data(as_text=True))
        self.assertEqual(response.headers['Cache-Control'],'private, no-store, max-age=0')
        self.assertEqual(len(self.provider.posts),1)

    def test_missing_return_page_shows_one_actionable_error_and_no_create_form(self):
        _,client=self.web();self.update('DELETE FROM miet_checkout_returns')
        url='/mieten/admin/hold-one/rechnung'
        for response in (client.get(url),client.post(url+'/erstellen',data={**self.address,
                'csrf_token':'synthetic-csrf','reviewed':'yes'})):
            text=response.get_data(as_text=True)
            self.assertEqual(text.count('fehlt das Rückgabeprotokoll mit Kilometerstand.'),1)
            self.assertIn('Rechnung erst nach dokumentierter Rückgabe möglich.',text)
            self.assertNotIn('<button>Rechnungsentwurf erstellen</button>',text)
        self.assertEqual(self.provider.calls,[])


if __name__=='__main__':unittest.main()

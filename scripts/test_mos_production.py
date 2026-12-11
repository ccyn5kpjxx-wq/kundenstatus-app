"""Production gates and financial logic using isolated SQLite + offline provider only."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timedelta,timezone
from pathlib import Path
from unittest.mock import patch
import hashlib,json,sys,tempfile,unittest,uuid
from zoneinfo import ZoneInfo
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT));sys.path.insert(0,str(ROOT/'scripts'))
def deny(*a,**k):raise AssertionError('External network forbidden')
patch('socket.socket.connect',deny).start();patch('socket.socket.connect_ex',deny).start();patch('socket.create_connection',deny).start()
from run_mos_public_test import build_test_app
TEMP=tempfile.TemporaryDirectory(prefix='mos-production-tests-')
portal=build_test_app(TEMP.name,origin='http://localhost')
portal.app.test_client().get('/mietwagen-test/')
from mos_booking.production import launch_errors,StripeLiveGateway,cancellation_fee,CANCELLATION_POLICY_48H_10_PERCENT
from mos_booking.gateway import StripeTestGateway
from mietwagen_checkout import SharedCheckout
from mos_public_contract import LESSOR_ADDRESS


class ProductionTests(unittest.TestCase):
    def setUp(self):
        portal.app.config.update(TESTING=True)
        portal.app.config['MOS_PUBLIC_BOOKING']['enabled']=True
        portal.app.config['MOS_SHARED_CHECKOUT_ENABLED']=True
        self.state=portal.app.extensions['mos_public_booking'];self.s=self.state['service'];self.g=self.state['gateway'];self.l=self.state['ledger']
        self.start=datetime.now(timezone.utc)+timedelta(days=10)
        db=portal.get_db()
        for table in ['miet_checkout_refunds','miet_checkout_cancellations','miet_checkout_events','miet_checkout_holds','mietvorgaenge']:db.execute('DELETE FROM '+table)
        db.commit();db.close()

    def paid(self,policy=None):
        q={'amount_cents':64700,'rental_cents':14700,'deposit_charged_cents':50000,'currency':'eur',
           'rules_version':'draft:test','daily_cents':4900,'start_slot':self.start.isoformat(),
           'end_slot':(self.start+timedelta(days=3)).isoformat()}
        if policy:q['cancellation_policy']=policy
        h=self.s.reserve(uuid.uuid4().hex,self.state['cfg']['fleet']['kona']['id'],self.start.date().isoformat(),
                         (self.start+timedelta(days=3)).date().isoformat(),{'name':'Test','email':'test@example.invalid'},q)
        session=self.s.create_checkout(h['id']);self.g.pay(session['id']);body,sig=self.g.signed_event(session['id'])
        self.s.handle_signed_event(body,sig,self.state['secret']);return self.s.read(h['id']),q

    def refund(self,rid):
        db=portal.get_db()
        try:return dict(db.execute('SELECT * FROM miet_checkout_refunds WHERE id=?',(rid,)).fetchone())
        finally:db.close()

    def test_launch_denies_missing_evidence_and_c3(self):
        self.assertTrue(launch_errors({}))
        cfg=dict(self.state['cfg']);cfg['fleet']['c3']={'id':999}
        self.assertTrue(any('KONA' in e for e in launch_errors(cfg)))
        del cfg['fleet']['c3']
        with self.assertRaises(ValueError):StripeLiveGateway('rk_live_fake',cfg)

    def test_restricted_test_key_supported_live_rejected(self):
        with patch('stripe.StripeClient') as client:
            StripeTestGateway('rk_test_fake');client.assert_called_once()
        with self.assertRaises(ValueError):StripeTestGateway('rk_live_fake')

    def test_cancellation_boundary_and_deposit_not_fee(self):
        _,q=self.paid()
        new_q={**q,'cancellation_policy':CANCELLATION_POLICY_48H_10_PERCENT}
        self.assertEqual(cancellation_fee(new_q,self.start-timedelta(hours=48)),0)
        self.assertEqual(cancellation_fee(new_q,self.start-timedelta(hours=48)+timedelta(seconds=1)),1470)
        self.assertEqual(cancellation_fee(new_q,self.start),1470)
        # Historical signed bookings had no policy field and retain their old terms.
        self.assertEqual(cancellation_fee(q,self.start-timedelta(hours=24)),0)
        self.assertEqual(cancellation_fee(q,self.start-timedelta(hours=24)+timedelta(seconds=1)),4900)
        self.assertEqual(cancellation_fee(q,self.start),4900)

    def test_new_policy_refunds_rent_less_ten_percent_and_all_charged_deposit(self):
        h,_=self.paid(CANCELLATION_POLICY_48H_10_PERCENT)
        rid=self.l.cancel(h['id'],self.start-timedelta(hours=47))
        self.assertEqual(self.refund(rid)['amount_cents'],63230)

    def test_free_cancel_full_refund_once_and_inventory_free(self):
        h,_=self.paid();rid=self.l.cancel(h['id'],self.start-timedelta(days=2))
        self.assertEqual(self.refund(rid)['amount_cents'],64700)
        self.assertEqual(self.l.process(rid),'succeeded');self.assertEqual(self.l.process(rid),'succeeded')
        self.assertEqual(self.l.cancel(h['id'],self.start-timedelta(days=2)),rid)
        db=portal.get_db()
        self.assertTrue(portal.mietfahrzeug_zeitraum_frei_db(db,h['mietfahrzeug_id'],self.start.date(),(self.start+timedelta(days=3)).date()));db.close()

    def test_queued_reduced_cancellation_refund_waits_for_later_withdrawal_review(self):
        h,_=self.paid()
        rid=self.l.cancel(h['id'],self.start-timedelta(hours=1))
        from mos_withdrawal import submit
        submit(portal,{'name':'Test','email':'test@example.invalid','contract_reference':h['id']},
               'synthetic-late-withdrawal-'+uuid.uuid4().hex,ip='test')
        with patch.object(self.g,'refund') as refund:
            with self.assertRaisesRegex(ValueError,'Widerruf'):
                self.l.process(rid)
            refund.assert_not_called()
        self.assertEqual(self.refund(rid)['status'],'queued')

    def test_late_cancel_and_lesser_damage_credit(self):
        h,_=self.paid();rid=self.l.cancel(h['id'],self.start-timedelta(hours=1))
        self.assertEqual(self.refund(rid)['amount_cents'],59800)
        self.l.process(rid)
        key=uuid.uuid4().hex;credit=self.l.credit(h['id'],4900,'Wiedervermietung: kein Schaden',key)
        self.assertEqual(self.l.process(credit),'succeeded')
        self.assertEqual(self.l.credit(h['id'],4900,'Wiedervermietung: kein Schaden',key),key)
        with self.assertRaises(ValueError):self.l.credit(h['id'],1,'zu viel',uuid.uuid4().hex)

    def test_no_show_requires_sixty_minutes_staffed_check_and_contact_attempt(self):
        berlin=ZoneInfo('Europe/Berlin')
        today=datetime.now(berlin).date()
        monday=today+timedelta(days=(7-today.weekday())%7+7)
        self.start=datetime(monday.year,monday.month,monday.day,9,tzinfo=berlin)
        h,_=self.paid()
        with self.assertRaises(ValueError):self.l.cancel(h['id'],self.start+timedelta(minutes=1))
        evidence=dict(admin=True,no_show=True,staffed_check=True,
                      operator_name='Test Person',contact_attempt='Telefonisch nicht erreicht',
                      contact_attempt_at=self.start+timedelta(minutes=45),
                      review_note='Fahrzeug unberührt auf dem Hof')
        with self.assertRaisesRegex(ValueError,'60 Minuten'):
            self.l.cancel(h['id'],self.start+timedelta(minutes=59),**evidence)
        with self.assertRaisesRegex(ValueError,'Kontaktversuch'):
            self.l.cancel(h['id'],self.start+timedelta(hours=1),
                          **{**evidence,'contact_attempt':''})
        with self.assertRaisesRegex(ValueError,'Kontaktversuch'):
            self.l.cancel(h['id'],self.start+timedelta(hours=1),
                          **{**evidence,'contact_attempt_at':None})
        with self.assertRaisesRegex(ValueError,'Prüfung'):
            self.l.cancel(h['id'],self.start+timedelta(hours=1),
                          **{**evidence,'staffed_check':False})
        rid=self.l.cancel(h['id'],self.start+timedelta(hours=1),**evidence)
        self.assertEqual(self.refund(rid)['amount_cents'],59800)
        db=portal.get_db()
        try:
            row=db.execute('SELECT reason FROM miet_checkout_cancellations WHERE id=?',(h['id'],)).fetchone()
            self.assertIn('Test Person',row['reason'])
            self.assertIn('Telefonisch nicht erreicht',row['reason'])
            self.assertIn(evidence['contact_attempt_at'].isoformat(),row['reason'])
        finally:db.close()
        self.assertEqual(self.l.cancel(h['id'],self.start+timedelta(days=1),admin=True,no_show=True),rid)

    def test_twenty_o_clock_pickup_is_not_no_show_at_twenty_one_without_staffing(self):
        berlin=ZoneInfo('Europe/Berlin')
        today=datetime.now(berlin).date()
        monday=today+timedelta(days=(7-today.weekday())%7+7)
        self.start=datetime(monday.year,monday.month,monday.day,20,tzinfo=berlin)
        h,_=self.paid(CANCELLATION_POLICY_48H_10_PERCENT)
        evidence=dict(admin=True,no_show=True,staffed_check=True,
                      operator_name='Test Person',contact_attempt='Telefonisch nicht erreicht',
                      contact_attempt_at=self.start+timedelta(minutes=45),
                      review_note='Fahrzeug unberührt auf dem Hof')
        with self.assertRaisesRegex(ValueError,'betreuten Werkstatttermin'):
            self.l.cancel(h['id'],self.start+timedelta(hours=1),**evidence)
        rid=self.l.cancel(h['id'],self.start+timedelta(hours=12),**evidence)
        self.assertEqual(self.refund(rid)['amount_cents'],63230)

    def test_timeout_after_refund_retries_identical_operation(self):
        h,_=self.paid();rid=self.l.cancel(h['id']);original=self.g.refund
        def timeout(*args):original(*args);raise TimeoutError()
        with patch.object(self.g,'refund',side_effect=timeout):
            with self.assertRaises(TimeoutError):self.l.process(rid)
        self.assertEqual(self.refund(rid)['status'],'queued')
        self.assertEqual(self.l.process(rid),'succeeded')

    def test_old_unknown_refund_does_not_resubmit(self):
        h,_=self.paid();rid=self.l.cancel(h['id']);db=portal.get_db()
        db.execute('UPDATE miet_checkout_refunds SET created_at=? WHERE id=?',((datetime.now(timezone.utc)-timedelta(days=2)).isoformat(),rid));db.commit();db.close()
        with patch.object(self.g,'refund') as send:
            with self.assertRaises(ValueError):self.l.process(rid)
            send.assert_not_called()

    def test_parallel_cancel_one_ledger_entry(self):
        h,_=self.paid()
        with ThreadPoolExecutor(5) as pool:ids=list(pool.map(lambda _:self.l.cancel(h['id']),range(5)))
        self.assertEqual(len(set(ids)),1)

    def test_deposit_only_after_return(self):
        h,_=self.paid()
        with self.assertRaises(ValueError):self.l.deposit(h['id'],'geprüft')
        db=portal.get_db();db.execute("UPDATE mietvorgaenge SET status='zurueck' WHERE id=?",(h['mietvorgang_id'],));db.commit();db.close()
        rid=self.l.deposit(h['id'],'Rückgabeprotokoll geprüft, keine Abzüge')
        self.assertEqual(self.refund(rid)['amount_cents'],50000)
        self.assertEqual(self.l.process(rid),'succeeded')

    def test_admin_route_requires_authentication(self):
        r=portal.app.test_client().get('/mietwagen-test/admin')
        self.assertNotEqual(r.status_code,200)

    def ready_config(self):
        cfg=json.loads(json.dumps(self.state['cfg']))
        cfg.pop('deposit_timing',None)
        cfg.pop('deposit_authorization_mode',None)
        cfg.update(mode='live',live_enabled=True,origin='https://booking.example.invalid',
            max_days=5,
            terms_version='test-fixture-final-v1',deposit_method='card_authorization_at_booking',
            cancellation_policy=CANCELLATION_POLICY_48H_10_PERCENT,
            privacy_url='https://booking.example.invalid/privacy',merchant_name='Gärtner GmbH Karosserie + Lack',
            merchant_address=LESSOR_ADDRESS,
            merchant_email='test@example.invalid',merchant_phone='+49 1522 0000000')
        cfg['launch']={name:{'approved_by':'TEST FIXTURE','approved_at':'2026-09-22','evidence':'TEST ONLY'}
            for name in ['business_review','legal_review','finance_review','privacy_review','sandbox_acceptance',
                         'postgres_acceptance','contract_delivery_acceptance','checkout_button_acceptance',
                         'order_receipt_acceptance','webhook_reconcile_acceptance','termination_review']}
        cfg['launch']['legal_review'].update(
            terms_version=cfg['terms_version'],
            terms_sha256=hashlib.sha256(cfg['terms_text'].encode('utf-8')).hexdigest())
        cfg['launch']['termination_review']['applies'] = False
        cfg['launch']['insurance']={}
        for slug,v in cfg['fleet'].items():
            v['expected_name']='TEST'
            cfg['launch']['insurance'][slug]={'verified':True,'use':'paid_self_drive','evidence':'TEST ONLY','vehicle_id':v['id']}
        return cfg

    def test_optional_doblo_requires_its_own_insurance_and_exact_xl_identity(self):
        cfg = self.ready_config()
        cfg['fleet']['doblo-xl'] = {'id': 987, 'expected_name': 'Fiat Doblò Maxi 1.5 Diesel', 'daily_cents': 5900}
        errors = launch_errors(cfg)
        self.assertTrue(any('doblo-xl' in error and 'Selbstfahrervermietungsschutz' in error for error in errors))
        cfg['launch']['insurance']['doblo-xl'] = {'verified': True, 'use': 'paid_self_drive',
                                                  'vehicle_id': 987, 'evidence': 'TEST ONLY'}
        self.assertEqual(launch_errors(cfg), [])
        cfg['fleet']['doblo-xl']['expected_name'] = 'Fiat Doblò'
        self.assertTrue(any('Fahrzeugidentität' in error for error in launch_errors(cfg)))
        cfg['fleet']['doblo-xl']['id'] = cfg['fleet']['i10']['id']
        self.assertTrue(any('eindeutige' in error for error in launch_errors(cfg)))

    def test_optional_ducato_requires_matching_fleet_and_insurance_record(self):
        cfg = self.ready_config()
        cfg['fleet']['ducato'] = {'id': 987, 'expected_name': 'Fiat Ducato Kastenwagen Automatik', 'daily_cents': 6900}
        self.assertTrue(any('Selbstfahrervermietungsschutz fehlt: ducato' in error for error in launch_errors(cfg)))
        cfg['launch']['insurance']['ducato'] = dict(cfg['launch']['insurance']['i10'], vehicle_id=987)
        self.assertEqual(launch_errors(cfg), [])
        cfg['fleet']['ducato']['expected_name'] = 'Fiat Doblò XL'
        self.assertTrue(any('Fahrzeugidentität fehlt: ducato' in error for error in launch_errors(cfg)))

    def test_each_launch_gate_independently_required(self):
        cfg=self.ready_config();self.assertEqual(launch_errors(cfg),[])
        old_method=json.loads(json.dumps(cfg));old_method['deposit_method']='charge_with_rent_refund_after_return'
        self.assertTrue(any('Kartenautorisierung' in error for error in launch_errors(old_method)))
        no_policy=json.loads(json.dumps(cfg));del no_policy['cancellation_policy']
        self.assertTrue(any('Stornoregel' in error for error in launch_errors(no_policy)))
        wrong=json.loads(json.dumps(cfg));wrong['merchant_name']='Autovermietung MOS'
        self.assertTrue(any('Vermieter' in error for error in launch_errors(wrong)))
        bad_contact=json.loads(json.dumps(cfg));bad_contact['merchant_phone']='TEST'
        self.assertTrue(any('Vermieterkontakt' in error for error in launch_errors(bad_contact)))
        changed_terms=json.loads(json.dumps(cfg));changed_terms['terms_text']+=' Neue Klausel.'
        self.assertTrue(any('aktuellen Bedingungsfassung' in e for e in launch_errors(changed_terms)))
        unknown_termination=json.loads(json.dumps(cfg));del unknown_termination['launch']['termination_review']['applies']
        self.assertTrue(any('§-312k-Entscheidung' in e for e in launch_errors(unknown_termination)))
        for field in ['business_review','legal_review','finance_review','privacy_review','sandbox_acceptance',
                      'postgres_acceptance','contract_delivery_acceptance','checkout_button_acceptance',
                      'order_receipt_acceptance','webhook_reconcile_acceptance','termination_review','insurance']:
            changed=json.loads(json.dumps(cfg));del changed['launch'][field]
            self.assertTrue(launch_errors(changed),field)
        with patch('stripe.StripeClient') as client:
            StripeLiveGateway('rk_live_TEST_NOT_REAL',cfg);client.assert_called_once()

    def test_deferred_deposit_needs_explicit_payment_plan_approvals(self):
        cfg=self.ready_config()
        cfg['deposit_timing']='before_pickup'
        self.assertEqual(sum('spätere Kaution' in error for error in launch_errors(cfg)),3)
        for name in ('business_review','legal_review','finance_review'):
            cfg['launch'][name]['deposit_timing']='before_pickup'
        self.assertEqual(launch_errors(cfg),[])
        cfg['terms_text']+=' Geänderter Zahlungsplan.'
        self.assertTrue(any('aktuellen Bedingungsfassung' in error for error in launch_errors(cfg)))
        cfg['deposit_timing']='unknown'
        self.assertTrue(any('Unbekannter Zeitpunkt' in error for error in launch_errors(cfg)))

    def test_long_rentals_need_verified_extended_account_support(self):
        cfg=self.ready_config()
        cfg.update(max_days=28,deposit_timing='before_pickup',
                   deposit_authorization_mode='extended_if_available')
        for name in ('business_review','legal_review','finance_review'):
            cfg['launch'][name]['deposit_timing']='before_pickup'
        self.assertTrue(any('erweiterte Kreditkartenautorisierung' in e for e in launch_errors(cfg)))
        cfg['launch']['finance_review']['extended_authorization']={'verified':True,'evidence':'SYNTHETIC TEST ONLY'}
        self.assertEqual(launch_errors(cfg),[])
        cfg['max_days']=29
        self.assertTrue(any('höchstens 28' in e for e in launch_errors(cfg)))

    def test_paid_long_rental_policy_has_its_own_bound_operator_approvals(self):
        cfg=self.ready_config()
        cfg.update(max_days=30,deposit_timing='before_pickup',
                   long_rental_deposit_method='charge_with_rent_refund_after_return')
        for name in ('business_review','legal_review','finance_review'):
            cfg['launch'][name]['deposit_timing']='before_pickup'
        self.assertEqual(sum('Kaution ab sechs' in e for e in launch_errors(cfg)),3)
        for name in ('business_review','legal_review','finance_review'):
            cfg['launch'][name]['long_rental_deposit_method']=cfg['long_rental_deposit_method']
        self.assertEqual(launch_errors(cfg),[])
        cfg['max_days']=31
        self.assertTrue(any('höchstens 30' in e for e in launch_errors(cfg)))

    def test_signed_off_draft_terms_still_block_live_launch(self):
        base=self.ready_config()
        for marker in ('ENTWURF-2026-09-26-02', 'ENTWURF_2026-09-26',
                       'NICHT VERÖFFENTLICHEN', 'Prüffassung', 'TODO_1',
                       '[Vor Veröffentlichung: Schadenregel ergänzen.]',
                       '[Den Annahmezeitpunkt bestimmen.]'):
            with self.subTest(marker=marker):
                cfg=json.loads(json.dumps(base))
                cfg['terms_text']=base['terms_text']+'\n'+marker
                cfg['launch']['legal_review']['terms_sha256']=hashlib.sha256(
                    cfg['terms_text'].encode('utf-8')).hexdigest()
                self.assertTrue(any('Entwurfsmarker' in error for error in launch_errors(cfg)))
        for version in ('draft:final', 'DRAFT_2026-09-26', 'ENTWURF-2026-09-26-02'):
            with self.subTest(version=version):
                cfg=json.loads(json.dumps(base))
                cfg['terms_version']=version
                cfg['launch']['legal_review']['terms_version']=version
                self.assertTrue(any('Entwurfsmarker' in error for error in launch_errors(cfg)))

    def test_live_gateway_never_captures_deposit_authorization(self):
        cfg=self.ready_config()
        with patch('stripe.StripeClient') as client:
            gateway=StripeLiveGateway('rk_live_TEST_NOT_REAL',cfg)
            with self.assertRaisesRegex(ValueError,'nicht als Zahlung'):
                gateway.capture_deposit_intent('pi_test_synthetic',50000,'no-capture')
            client.return_value.v1.payment_intents.capture.assert_not_called()

    def test_live_checkout_split_total_and_mode_bound_webhook(self):
        cfg=self.ready_config()
        with patch('stripe.StripeClient'):
            gateway=StripeLiveGateway('rk_live_TEST_NOT_REAL',cfg)
        service=SharedCheckout(portal,gateway,'https://booking.example.invalid/mieten/status')
        q={'amount_cents':64700,'rental_cents':14700,'deposit_charged_cents':50000,'currency':'eur',
           'rules_version':'fixture-final','daily_cents':4900,'start_slot':self.start.isoformat(),
           'end_slot':(self.start+timedelta(days=3)).isoformat(),'vehicle_name':'KONA TEST','days':3,
           'included_km':450,'extra_km_cents':25}
        h=service.reserve(uuid.uuid4().hex,self.state['cfg']['fleet']['kona']['id'],self.start.date().isoformat(),
             (self.start+timedelta(days=3)).date().isoformat(),{'name':'TEST','email':'test@example.invalid'},q)
        def create(params,key):
            self.assertEqual(sum(i['price_data']['unit_amount'] for i in params['line_items']),64700)
            self.assertEqual(len(params['line_items']),2);self.assertEqual(params['submit_type'],'pay')
            self.assertEqual(params['success_url'],'https://booking.example.invalid/mieten/status/'+h['id'])
            return {'id':'cs_live_TEST_FIXTURE','url':'https://checkout.stripe.com/TEST','livemode':True,'mode':'payment',
                'currency':'eur','amount_total':64700,'client_reference_id':h['id'],'metadata':params['metadata']}
        with patch.object(gateway,'create',side_effect=create):session=service.create_checkout(h['id'])
        self.assertEqual(session['id'],'cs_live_TEST_FIXTURE')
        with self.assertRaises(ValueError):self.s.validate(h,session)


if __name__=='__main__':unittest.main()

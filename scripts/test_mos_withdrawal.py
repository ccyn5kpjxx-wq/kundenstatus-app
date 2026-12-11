"""Synthetic SQLite + blocked SMTP tests for the independent withdrawal intake."""
from functools import wraps
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, main
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
import ast
import json
import re
import sqlite3
import sys
from types import SimpleNamespace
from threading import Barrier

from bs4 import BeautifulSoup
from flask import Flask, abort, session

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import mos_withdrawal as withdrawal

MAIL = {'smtp_configured': True, 'smtp_ssl': True, 'smtp_tls': False,
        'smtp_host': 'example.invalid', 'smtp_port': 465, 'smtp_user': 'sender@example.invalid',
        '_smtp_password': 'synthetic', 'from_address': 'sender@example.invalid', 'display_name': 'Synthetic MOS'}


class Portal:
    USE_POSTGRES = False

    def __init__(self, path):
        self.path = path
        self.app = Flask(__name__, template_folder=str(ROOT / 'templates'))
        self.app.secret_key = 'only-synthetic-secret-with-no-provider-access'
        self.app.config.update(TESTING=True, MOS_WITHDRAWAL_TEST_MAIL=MAIL,
                               MOS_PUBLIC_BOOKING={'origin': 'https://test.example.invalid'})
        self.mail_cfg = MAIL

    def get_db(self):
        db = sqlite3.connect(self.path, timeout=15)
        db.row_factory = sqlite3.Row
        return db

    def get_werkstatt_smtp_config(self):
        return self.mail_cfg

    def admin_required(self, function):
        @wraps(function)
        def guarded(*args, **kwargs):
            if not session.get('admin'):
                abort(403)
            return function(*args, **kwargs)
        return guarded


class WithdrawalTests(TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.portal = Portal(str(Path(self.tmp.name) / 'synthetic.sqlite3'))
        withdrawal.register(self.portal, enabled=True, test_mode=True)
        self.client = self.portal.app.test_client()
        self.send = patch('mos_withdrawal._smtp_send', return_value='sent').start()
        self.addCleanup(patch.stopall)

    def form_data(self, **changes):
        response = self.client.get('/mieten/widerrufen')
        self.assertEqual(response.status_code, 200)
        soup = BeautifulSoup(response.data, 'html.parser')
        data = {x['name']: x.get('value', '') for x in soup.select('input[type="hidden"]')}
        return {**data, 'name': 'Erika Muster', 'email': 'erika@example.invalid',
                'contract_reference': 'Anhänger 15.–16.12.2026', **changes}

    def confirm_data(self, **changes):
        data = self.form_data(**changes)
        preview = self.client.post('/mieten/widerrufen', data=data)
        self.assertEqual(preview.status_code, 200)
        soup = BeautifulSoup(preview.data, 'html.parser')
        return {x['name']: x.get('value', '') for x in soup.select('input[type="hidden"]')}

    def records(self):
        db = self.portal.get_db()
        try:
            return [dict(row) for row in db.execute('SELECT * FROM miet_checkout_withdrawals')]
        finally:
            db.close()

    def test_preview_records_nothing_until_explicit_confirmation(self):
        response = self.client.post('/mieten/widerrufen', data=self.form_data())
        self.assertIn('Widerruf bestätigen', response.get_data(as_text=True))
        self.assertEqual(self.records(), [])
        self.send.assert_not_called()

    def test_unmatched_contract_is_saved_and_acknowledged_with_receipt(self):
        response = self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        self.assertEqual(response.status_code, 200)
        row = self.records()[0]
        self.assertEqual(row['mail_status'], 'sent')
        self.assertEqual(row['review_status'], 'open')
        message = self.send.call_args.args[0]
        self.assertEqual(message['To'], 'erika@example.invalid')
        self.assertIn('Eingang Ihrer MOS-Widerrufserklärung', message['Subject'])
        content = message.get_content()
        for expected in ('Erika Muster', 'Anhänger 15.–16.12.2026', 'Eingang beim Vermieter:',
                         'Widerruf bestätigen', 'Hiermit widerrufe ich'):
            self.assertIn(expected, content)
        self.assertEqual(withdrawal.unresolved_count(self.portal), 0)
        self.assertEqual(withdrawal.pending_count(self.portal), 1)
        soup = BeautifulSoup(response.data, 'html.parser')
        saved = self.client.get(soup.find('a', string='Widerrufserklärung als Textdatei speichern')['href'])
        self.assertEqual(saved.status_code, 200)
        self.assertEqual(saved.get_data(as_text=True), row['declaration_text'])
        self.assertEqual(saved.headers['Cache-Control'], 'no-store')

    def test_repeated_confirmation_is_idempotent_and_does_not_send_twice(self):
        data = self.confirm_data()
        first = self.client.post('/mieten/widerrufen/bestaetigen', data=data)
        second = self.client.post('/mieten/widerrufen/bestaetigen', data=data)
        self.assertEqual((first.status_code, second.status_code), (200, 200))
        self.assertEqual(len(self.records()), 1)
        self.assertEqual(self.send.call_count, 1)

    def test_csrf_and_confirmation_token_tampering_are_rejected(self):
        data = self.form_data()
        bad = self.client.post('/mieten/widerrufen', data={**data, 'csrf_token': 'bad'})
        self.assertEqual(bad.status_code, 400)
        confirmed = self.confirm_data()
        self.assertEqual(self.client.post('/mieten/widerrufen/bestaetigen', data={**confirmed, 'confirmation': 'bad'}).status_code, 400)
        self.assertEqual(self.client.post('/mieten/widerrufen/bestaetigen', data={**confirmed, 'csrf_token': 'bad'}).status_code, 400)
        self.assertEqual(self.records(), [])

    def test_email_header_injection_and_missing_fields_are_rejected(self):
        for changes in ({'email': 'a@example.invalid\r\nBcc: other@example.invalid'},
                        {'name': ''}, {'contract_reference': ''}, {'email': 'not-an-address'}):
            response = self.client.post('/mieten/widerrufen', data=self.form_data(**changes))
            self.assertEqual(response.status_code, 400)
        self.assertEqual(self.records(), [])

    def test_honeypot_and_oversized_body_are_rejected(self):
        data = self.form_data()
        self.assertEqual(self.client.post('/mieten/widerrufen', data={**data, 'website': 'spam'}).status_code, 400)
        self.assertEqual(self.client.post('/mieten/widerrufen', data={**data, 'padding': 'x' * 17000}).status_code, 413)
        self.assertEqual(self.records(), [])

    def test_uncertain_smtp_preserves_declaration_and_never_automatically_retries(self):
        self.send.return_value = 'uncertain'
        response = self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        self.assertEqual(response.status_code, 202)
        self.assertIn('Ihr Widerruf ist bereits gespeichert', response.get_data(as_text=True))
        self.assertEqual(self.records()[0]['mail_status'], 'review')
        result = withdrawal.run_cycle(self.portal, MAIL)
        self.assertEqual(result['unresolved'], 1)
        self.assertEqual(result['sent'], 0)
        self.assertEqual(self.send.call_count, 1)
        self.assertEqual(self.portal.app.test_cli_runner().invoke(args=['mos-withdrawal-check']).exit_code, 1)

    def test_smtp_exception_preserves_receipt_and_is_reviewed(self):
        self.send.side_effect = RuntimeError('synthetic mail failure')
        response = self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        self.assertEqual(response.status_code, 202)
        self.assertEqual(self.records()[0]['mail_status'], 'review')

    def test_mail_outage_queues_and_worker_sends_when_available(self):
        self.portal.app.config['MOS_WITHDRAWAL_TEST_MAIL'] = {}
        response = self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        self.assertEqual(response.status_code, 202)
        self.assertEqual(self.records()[0]['mail_status'], 'queued')
        self.send.assert_not_called()
        result = withdrawal.run_cycle(self.portal, MAIL)
        self.assertEqual(result, {'sent': 1, 'errors': 0, 'unresolved': 0, 'in_progress': 0, 'pending_review': 1})

    def test_known_not_sent_is_retried_after_backoff_without_repeating_uncertain_data(self):
        self.send.return_value = 'not_sent'
        self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        row = self.records()[0]
        self.assertEqual(row['mail_status'], 'queued')
        self.assertTrue(row['next_attempt_at'])
        self.assertEqual(withdrawal.run_cycle(self.portal, MAIL)['sent'], 0)
        self.assertEqual(self.send.call_count, 1)
        db = self.portal.get_db()
        db.execute("UPDATE miet_checkout_withdrawals SET next_attempt_at='' WHERE id=?", (row['id'],))
        db.commit(); db.close()
        self.send.return_value = 'sent'
        self.assertEqual(withdrawal.run_cycle(self.portal, MAIL)['sent'], 1)
        self.assertEqual(self.send.call_count, 2)

    def test_active_sender_is_fenced_and_distinct_from_stale_unknown_outcome(self):
        row, _ = withdrawal.submit(self.portal, {'name': 'Erika', 'email': 'erika@example.invalid', 'contract_reference': 'M-1'}, 'x' * 32, ip='203.0.113.1')
        db = self.portal.get_db()
        db.execute("UPDATE miet_checkout_withdrawals SET mail_status='sending',mail_attempted_at=? WHERE id=?", (withdrawal._now(), row['id']))
        db.commit(); db.close()
        result = withdrawal.run_cycle(self.portal, MAIL)
        self.assertEqual((result['unresolved'], result['in_progress'], result['sent']), (1, 1, 0))
        self.send.assert_not_called()
        db = self.portal.get_db()
        db.execute("UPDATE miet_checkout_withdrawals SET mail_attempted_at='2020-01-01T00:00:00+00:00' WHERE id=?", (row['id'],))
        db.commit(); db.close()
        result = withdrawal.run_cycle(self.portal, MAIL)
        self.assertEqual((result['unresolved'], result['in_progress']), (1, 0))
        self.send.assert_not_called()

    def test_admin_requires_login_and_review_does_not_alter_declaration(self):
        self.client.post('/mieten/widerrufen/bestaetigen', data=self.confirm_data())
        row = self.records()[0]
        self.assertEqual(self.client.get('/mieten/admin/widerrufe').status_code, 403)
        with self.client.session_transaction() as state:
            state['admin'] = True
            csrf = state['csrf_token']
        page = self.client.get('/mieten/admin/widerrufe')
        self.assertIn('Erika Muster', page.get_data(as_text=True))
        endpoint = '/mieten/admin/widerrufe/' + row['id'] + '/pruefung'
        self.assertEqual(self.client.post(endpoint, data={'csrf_token': 'bad'}).status_code, 400)
        response = self.client.post(endpoint, data={'csrf_token': csrf, 'operator': 'Test Werkstatt',
                                                   'note': 'Nur Test: Unterlagen und Rückzahlung separat geprüft.'})
        self.assertEqual(response.status_code, 303)
        after = self.records()[0]
        self.assertEqual(after['review_status'], 'reviewed')
        for key in ('declaration_text', 'declaration_json', 'declaration_sha256', 'received_at', 'submitted_at'):
            self.assertEqual(row[key], after[key])
        self.assertEqual(withdrawal.pending_count(self.portal), 0)

    def test_text_and_json_corruption_stop_delivery_and_receipt(self):
        row, _ = withdrawal.submit(self.portal, {'name': 'Erika', 'email': 'erika@example.invalid', 'contract_reference': 'M-1'}, 'x' * 32, ip='203.0.113.1')
        db = self.portal.get_db()
        data = json.loads(row['declaration_json']); data['name'] = 'Changed'
        db.execute('UPDATE miet_checkout_withdrawals SET declaration_json=? WHERE id=?', (json.dumps(data), row['id']))
        db.commit(); db.close()
        with self.assertRaises(ValueError):
            withdrawal.deliver_one(self.portal, row['id'], MAIL)
        self.send.assert_not_called()

    def test_rate_limit_has_no_plain_ip_and_cannot_use_email_as_blocking_key(self):
        data = {'name': 'Erika', 'email': 'erika@example.invalid', 'contract_reference': 'M-1'}
        for number in range(withdrawal.HOURLY_IP_LIMIT):
            withdrawal.submit(self.portal, data, str(number).zfill(32), ip='203.0.113.12')
        with self.assertRaises(OverflowError):
            withdrawal.submit(self.portal, data, 'x' * 32, ip='203.0.113.12')
        withdrawal.submit(self.portal, data, 'another-sender-' + 'y' * 24, ip='198.51.100.22')
        db = self.portal.get_db()
        self.assertNotIn('203.0.113.12', ''.join(row['bucket'] for row in db.execute('SELECT bucket FROM miet_checkout_withdrawal_limits')))
        db.close()

    def test_concurrent_identical_submits_create_one_declaration(self):
        data = {'name': 'Erika', 'email': 'erika@example.invalid', 'contract_reference': 'M-1'}
        def send_once(_):
            return withdrawal.submit(self.portal, data, 'concurrent-' + 'x' * 24, ip='203.0.113.1')
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(send_once, range(2)))
        self.assertEqual(len(self.records()), 1)
        self.assertEqual(sum(fresh for _, fresh in results), 1)

    def test_concurrent_senders_with_the_same_queued_read_claim_only_one_smtp_delivery(self):
        row,_=withdrawal.submit(self.portal,{'name':'Erika','email':'erika@example.invalid',
            'contract_reference':'M-1'},'concurrent-mail-'+'x'*24,ip='203.0.113.1')
        ready=Barrier(2);build=withdrawal._message
        def both_read_queue(*args,**kwargs):
            message=build(*args,**kwargs)
            ready.wait(timeout=10)
            return message
        with patch.object(withdrawal,'_message',side_effect=both_read_queue):
            with ThreadPoolExecutor(max_workers=2) as pool:
                results=list(pool.map(lambda _:withdrawal.deliver_one(self.portal,row['id'],MAIL),range(2)))
        self.assertCountEqual(results,['sent','not_due'])
        self.assertEqual(self.send.call_count,1)
        after=self.records()[0]
        self.assertEqual(after['mail_status'],'sent');self.assertEqual(after['mail_attempts'],1)

    def test_private_hold_matching_needs_exact_reference_and_email(self):
        data = {'name': 'Erika', 'email': 'erika@example.invalid', 'contract_reference': 'M-11'}
        withdrawal.submit(self.portal, data, 'x' * 32, ip='203.0.113.1')
        hold = {'id': 'private-hold', 'mietvorgang_id': 11, 'payload': json.dumps({'customer': {'email': 'erika@example.invalid'}})}
        db = self.portal.get_db()
        self.assertEqual(len(withdrawal.declarations_for_hold(db, hold)), 1)
        hold['payload'] = json.dumps({'customer': {'email': 'someone@example.invalid'}})
        self.assertEqual(withdrawal.declarations_for_hold(db, hold), [])
        db.close()

    def test_disabled_intake_and_https_origin_gate(self):
        other = Portal(str(Path(self.tmp.name) / 'disabled.sqlite3'))
        withdrawal.register(other, enabled=False, test_mode=True)
        self.assertEqual(other.app.test_client().get('/mieten/widerrufen').status_code, 404)
        live = Portal(str(Path(self.tmp.name) / 'live.sqlite3'))
        withdrawal.register(live, enabled=True)
        client = live.app.test_client()
        self.assertEqual(client.get('/mieten/widerrufen').status_code, 403)
        self.assertEqual(client.get('/mieten/widerrufen', base_url='https://test.example.invalid').status_code, 200)
        self.assertEqual(client.get('/mieten/widerrufen', base_url='https://wrong.example.invalid').status_code, 403)

    def test_actual_postgres_adapter_runs_natural_key_inserts_and_repeated_schema_initialization(self):
        tree=ast.parse((ROOT/'app.py').read_text(encoding='utf-8-sig'))
        names={'PostgresCursor','PostgresConnection','get_insert_table_name','convert_sqlite_sql_to_postgres'}
        nodes=[node for node in tree.body if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in names]
        namespace={'re':re,'DbRow':dict,'timed_database_call':lambda _:lambda function:function}
        exec(compile(ast.Module(body=nodes,type_ignores=[]),'actual-app-pg-adapter','exec'),namespace)
        native=sqlite3.connect(':memory:');self.addCleanup(native.close)
        statements=[]
        class Cursor:
            def __init__(self):self.native=native.cursor()
            def __enter__(self):return self
            def __exit__(self,*_):self.native.close();return False
            def execute(self,sql,params):
                statements.append(sql)
                # Execute the SQL after the actual production adapter has
                # decided whether to append RETURNING id. SQLite supports
                # these CREATE/UPSERT/RETURNING forms too, and rejects a
                # synthetic id on the natural-key budget table.
                self.native.execute(sql.replace('%s','?'),params)
                self.rowcount=self.native.rowcount
                self.description=([SimpleNamespace(name=item[0]) for item in self.native.description]
                                  if self.native.description else None)
            def fetchall(self):return self.native.fetchall()
        driver=SimpleNamespace(cursor=Cursor,commit=native.commit,rollback=native.rollback)
        db=namespace['PostgresConnection'](driver,close_on_close=False)
        withdrawal.init_schema(db);withdrawal.init_schema(db)
        now='2026-12-11T12:00:00+00:00'
        for _ in range(withdrawal.HOURLY_IP_LIMIT):withdrawal._limit(db,'synthetic-secret','203.0.113.1',now)
        with self.assertRaises(OverflowError):withdrawal._limit(db,'synthetic-secret','203.0.113.1',now)
        self.assertEqual(native.execute('SELECT attempts FROM miet_checkout_withdrawal_limits').fetchone()[0],withdrawal.HOURLY_IP_LIMIT)
        native.commit()
        portal=SimpleNamespace(get_db=lambda:db,USE_POSTGRES=True,app=self.portal.app)
        data={'name':'Erika','email':'erika@example.invalid','contract_reference':'M-1'}
        row,fresh=withdrawal.submit(portal,data,'adapter-request-'+'x'*24,ip='198.51.100.22',now=now)
        self.assertTrue(fresh);self.assertEqual(row['mail_status'],'queued')
        replay,repeated=withdrawal.submit(portal,data,'adapter-request-'+'x'*24,ip='198.51.100.22',now=now)
        self.assertFalse(repeated);self.assertEqual(replay['id'],row['id'])
        self.assertEqual(withdrawal.deliver_one(portal,row['id'],MAIL),'sent')
        self.assertEqual(withdrawal.deliver_one(portal,row['id'],MAIL),'sent')
        self.assertEqual(self.send.call_count,1)
        inserts=[sql for sql in statements if sql.startswith('INSERT INTO miet_checkout_withdrawal_limits')]
        self.assertTrue(inserts);self.assertTrue(all('RETURNING bucket' in sql for sql in inserts))
        self.assertFalse(any('RETURNING id' in sql for sql in inserts))


if __name__ == '__main__':
    main()

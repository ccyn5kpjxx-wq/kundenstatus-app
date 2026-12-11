"""Disposable database tests: no app import, network, finance or real customer."""
from datetime import datetime, timezone
import ast
import json
from pathlib import Path
import re
import sqlite3
import sys
from types import SimpleNamespace
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from mos_admin_records import init_schema, archive_state, archive_booking, customer_contact, save_contact

NOW=datetime(2026,12,11,12,tzinfo=timezone.utc)


class AdminRecordsTests(unittest.TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:');self.db.row_factory=sqlite3.Row
        self.db.execute('''CREATE TABLE mietvorgaenge(id INTEGER PRIMARY KEY,status TEXT,rueckgabe_datum TEXT,
            kunde_name TEXT,kunde_telefon TEXT,kunde_email TEXT,notiz TEXT,geaendert_am TEXT)''')
        self.db.execute('''CREATE TABLE miet_checkout_holds(id TEXT PRIMARY KEY,mietvorgang_id INTEGER,
            mietfahrzeug_id INTEGER,payload TEXT,status TEXT)''')
        self.db.execute('CREATE TABLE miet_checkout_handovers(hold_id TEXT PRIMARY KEY)')
        init_schema(self.db)
        self.payload={'customer':{'name':'Synthetischer Mieter','email':'mieter@example.invalid'},
                      'quote':{'start_slot':'2026-11-25T10:00:00+01:00','end_slot':'2026-11-27T10:00:00+01:00','test_only':False}}
        self.db.execute("INSERT INTO mietvorgaenge VALUES(1,'aktiv','','Synthetischer Mieter','','mieter@example.invalid','Originalnotiz','')")
        self.db.execute("INSERT INTO miet_checkout_holds VALUES('hold',1,1,?,'confirmed')",(json.dumps(self.payload),))
        self.hold=dict(self.db.execute('SELECT * FROM miet_checkout_holds').fetchone())
        self.source=self.hold['payload']

    def tearDown(self):self.db.close()

    def archive(self,**kwargs):
        return archive_booking(self.db,'hold',action='archive',operator_name='Test Operator',
                               reason='Rückkehr durch Betreiber ausdrücklich bestätigt.',now=NOW,**kwargs)

    def test_legacy_return_needs_explicit_confirmation(self):
        self.assertTrue(archive_state(self.db,self.hold,now=NOW)['legacy_return_archivable'])
        with self.assertRaises(ValueError):self.archive()
        self.assertEqual(self.db.execute('SELECT status FROM mietvorgaenge').fetchone()[0],'aktiv')
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM miet_checkout_booking_archives').fetchone()[0],0)

    def test_archive_preserves_signed_source_and_records_unknown_actual_return(self):
        self.archive(returned_confirmed=True)
        rental=self.db.execute('SELECT * FROM mietvorgaenge').fetchone()
        self.assertEqual(rental['status'],'zurueck');self.assertEqual(rental['rueckgabe_datum'],'')
        self.assertIn('Originalnotiz',rental['notiz']);self.assertIn('nicht erfasst',rental['notiz'])
        self.assertEqual(self.db.execute('SELECT payload FROM miet_checkout_holds').fetchone()[0],self.source)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM miet_checkout_holds').fetchone()[0],1)
        self.assertTrue(archive_state(self.db,self.hold,now=NOW)['archived_at'])

    def test_retries_are_idempotent_and_restore_does_not_reopen_rental(self):
        self.archive(returned_confirmed=True);self.archive(returned_confirmed=True)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM miet_checkout_admin_events').fetchone()[0],1)
        archive_booking(self.db,'hold',action='restore',operator_name='Test Operator',reason='Wieder in der Übersicht anzeigen.',now=NOW)
        self.assertIsNone(archive_state(self.db,self.hold,now=NOW)['archived_at'])
        self.assertEqual(self.db.execute('SELECT status FROM mietvorgaenge').fetchone()[0],'zurueck')

    def test_documented_handover_requires_actual_return_protocol(self):
        self.db.execute("INSERT INTO miet_checkout_handovers VALUES('hold')")
        self.assertFalse(archive_state(self.db,self.hold,now=NOW)['archive_allowed'])
        with self.assertRaises(ValueError):self.archive(returned_confirmed=True)

    def test_future_booking_cannot_be_hidden_as_legacy_return(self):
        p=json.loads(self.source);p['quote']['end_slot']='2026-12-20T10:00:00+01:00'
        self.db.execute('UPDATE miet_checkout_holds SET payload=?',(json.dumps(p),))
        with self.assertRaises(ValueError):self.archive(returned_confirmed=True)

    def test_completed_booking_archives_without_inventing_return(self):
        self.db.execute("UPDATE mietvorgaenge SET status='zurueck',rueckgabe_datum='27.11.2026'")
        self.archive()
        self.assertEqual(self.db.execute('SELECT rueckgabe_datum FROM mietvorgaenge').fetchone()[0],'27.11.2026')

    def test_contact_update_is_separate_and_rejects_underage_before_writes(self):
        with self.assertRaises(ValueError):
            save_contact(self.db,'hold',telefon='06261 1234567',geburtsdatum='2006-01-01',operator_name='Test Operator',now=NOW)
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM miet_checkout_admin_contacts').fetchone()[0],0)
        save_contact(self.db,'hold',telefon='06261 1234567',geburtsdatum='1980-01-01',operator_name='Test Operator',now=NOW)
        contact=customer_contact(self.db,self.hold,self.payload)
        self.assertEqual(contact['phone'],'06261 1234567');self.assertEqual(contact['geburtsdatum'],'1980-01-01')
        self.assertEqual(self.db.execute('SELECT payload FROM miet_checkout_holds').fetchone()[0],self.source)

    def test_actor_and_reason_are_required(self):
        for actor,reason in [('', 'Rückkehr bestätigt'),('Test','x')]:
            with self.assertRaises(ValueError):
                archive_booking(self.db,'hold',action='archive',operator_name=actor,reason=reason,returned_confirmed=True,now=NOW)

    def test_actual_postgres_adapter_uses_explicit_natural_returning_keys(self):
        statements=[];self.db.set_trace_callback(statements.append)
        self.archive(returned_confirmed=True)
        save_contact(self.db,'hold',telefon='06261 1234567',geburtsdatum='1980-01-01',operator_name='Test Operator',now=NOW)
        parsed=ast.parse((Path(__file__).resolve().parents[1]/'app.py').read_text(encoding='utf-8-sig'))
        names={'PostgresCursor','PostgresConnection','get_insert_table_name','convert_sqlite_sql_to_postgres'}
        selected=[node for node in parsed.body if isinstance(node,(ast.ClassDef,ast.FunctionDef)) and node.name in names]
        namespace={'re':re,'DbRow':dict,'timed_database_call':lambda _:lambda f:f}
        exec(compile(ast.Module(body=selected,type_ignores=[]),'actual-app-pg-adapter','exec'),namespace)
        converted=[]
        class Cursor:
            rowcount=1;description=None
            def __enter__(self):return self
            def __exit__(self,*_):return False
            def execute(self,query,params):converted.append(query)
            def fetchall(self):return []
        for table in ('miet_checkout_booking_archives','miet_checkout_admin_contacts'):
            query=next(sql for sql in statements if sql.startswith('INSERT INTO '+table))
            namespace['PostgresConnection'](SimpleNamespace(cursor=Cursor)).execute(query)
        self.assertEqual(len(converted),2)
        for query in converted:
            self.assertIn('RETURNING hold_id',query);self.assertNotIn('RETURNING id',query)


if __name__=='__main__':unittest.main()

"""Partner-PDFs in echten ZIP-Sicherungen, nur mit isolierten Testdaten."""
import base64
from contextlib import closing
from copy import deepcopy
from hashlib import sha256
import json
import sqlite3
import unittest
import zipfile

import smoke_test as isolated

p = isolated.portal
TABLE = "partner_rechnungsarchiv"
PDF = b"%PDF-1.4\n% synthetic archive invoice\n%%EOF\n"


class PartnerArchiveBackupTests(unittest.TestCase):
    def setUp(self):
        with closing(p.get_db()) as db, db:
            partner = db.execute("SELECT id FROM autohaeuser ORDER BY id LIMIT 1").fetchone()["id"]
            db.execute("DELETE FROM partner_rechnungsarchiv")
            self.pk = db.execute(
                """INSERT INTO partner_rechnungsarchiv
                   (autohaus_id,belegnummer,belegdatum,size,sha256,file_base64,freigegeben)
                   VALUES (?,?,?,?,?,?,1)""",
                (partner, "RE-TEST", "2026-01-03", len(PDF), sha256(PDF).hexdigest(),
                 base64.b64encode(PDF).decode("ascii")),
            ).lastrowid
        self.before = self.row()
        self.archive = zipfile.ZipFile(p.create_backup_package("synthetic-partner-invoice"))
        self.addCleanup(self.archive.close)
        self.export = json.loads(self.archive.read("backup.json"))
        self.names = self.archive.namelist()
        self.snapshot = isolated.TEMP_DIR / f"partner-{self.pk}.db"
        self.snapshot.write_bytes(self.archive.read("auftraege.db"))
        p.hydrate_imported_sqlite_backup_blobs(self.snapshot, self.archive, self.names, self.export)

    def row(self):
        with closing(p.get_db()) as db:
            return dict(db.execute("SELECT * FROM partner_rechnungsarchiv WHERE id=?", (self.pk,)).fetchone())

    def test_roundtrip(self):
        refs = p.backup_binary_reference_map(self.export)
        ref = refs[(TABLE, self.pk, "file_base64")]
        self.assertEqual(self.archive.read(ref["zip_path"]), PDF)
        for name in ("backup.json", "auftraege.db"):
            self.assertNotIn(base64.b64encode(PDF), self.archive.read(name))
        with closing(p.get_db()) as db, db:
            db.execute("DELETE FROM partner_rechnungsarchiv")
        p.import_backup_json_rows_into_current_database(self.export, self.archive, self.names)
        self.assertEqual(self.row(), self.before)
        p.import_sqlite_rows_into_current_database(self.snapshot)
        self.assertEqual(self.row(), self.before)

    def test_missing_original_or_stale_access(self):
        with self.assertRaisesRegex(ValueError, "Originaldatei"):
            p.validate_backup_binary_reference_completeness(self.export, {})
        for name, value in (("sha256", "0" * 64), ("autohaus_id", 99999), ("freigegeben", 0)):
            stale = deepcopy(self.export)
            stale["tables"][TABLE][0][name] = value
            with self.subTest(field=name), self.assertRaises(ValueError):
                p.import_backup_json_rows_into_current_database(stale, self.archive, self.names)
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("UPDATE partner_rechnungsarchiv SET file_base64='eA=='")
        with self.assertRaisesRegex(ValueError, "Partnerrechnungen"):
            p.import_sqlite_rows_into_current_database(self.snapshot)
        self.assertEqual(self.row(), self.before)

    def test_legacy_backups_only_when_target_has_no_originals(self):
        legacy = deepcopy(self.export)
        del legacy["tables"][TABLE]
        legacy["binary_blobs"] = []
        with self.assertRaisesRegex(ValueError, "Tabellen fehlen"):
            p.validate_backup_binary_reference_completeness(legacy, {})
        legacy["schema_features"].remove("partner_rechnungsarchiv_v1")
        p.validate_backup_binary_reference_completeness(legacy, {})
        with closing(sqlite3.connect(self.snapshot)) as db, db:
            db.execute("DROP TABLE partner_rechnungsarchiv")
        with self.assertRaisesRegex(ValueError, "Partnerrechnungen"):
            p.import_backup_json_rows_into_current_database(legacy, self.archive, self.names)
        with self.assertRaisesRegex(ValueError, "Partnerrechnungen"):
            p.ensure_kundenflotten_state_for_import(imported_db=self.snapshot)
        self.assertEqual(self.row(), self.before)
        with closing(p.get_db()) as db, db:
            db.execute("DELETE FROM partner_rechnungsarchiv")
        p.ensure_kundenflotten_state_for_import(imported_db=self.snapshot)
        p.import_backup_json_rows_into_current_database(legacy, self.archive, self.names)


if __name__ == "__main__":
    unittest.main()

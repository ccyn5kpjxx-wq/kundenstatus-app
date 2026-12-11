"""Manual rental address regression, with disposable data and no external network."""
from base64 import b64encode
from io import BytesIO
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from PIL import Image, ImageDraw
from pypdf import PdfReader

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))


def deny_network(*args, **kwargs):
    raise AssertionError("External network forbidden in isolated address test")


for name in ("socket.socket.connect", "socket.socket.connect_ex", "socket.create_connection"):
    patch(name, deny_network).start()

from run_mos_public_test import build_test_app  # noqa: E402

if "app" in sys.modules:
    raise RuntimeError("Run this isolated regression in a separate Python process")

TEMP = tempfile.TemporaryDirectory(prefix="mietvertrag-address-test-")
portal = build_test_app(TEMP.name, origin="http://localhost")
OLD_ADDRESS = "Binauer Höhe 4, 74821 Mosbach-Lohrbach"
OLD_PLACE = "Betriebsgelände des Vermieters, 74821 Mosbach-Lohrbach"
CURRENT_ADDRESS = "Alte Neckarelzer Straße 18/1, 74821 Mosbach"


def pdf_text(data):
    return " ".join(" ".join(page.extract_text().split()) for page in PdfReader(BytesIO(data)).pages)


class RentalAddressTests(unittest.TestCase):
    def setUp(self):
        portal.app.config["TESTING"] = True
        self.client = portal.app.test_client()
        with self.client.session_transaction() as session:
            session["admin"] = True
        db = portal.get_db()
        try:
            vehicle = db.execute("SELECT id FROM mietfahrzeuge ORDER BY id LIMIT 1").fetchone()
            self.vehicle_id = int(vehicle["id"])
            self.rental_id = db.execute(
                """INSERT INTO mietvorgaenge
                (mietfahrzeug_id,kunde_name,kunde_email,start_datum,end_datum,status,
                 vertrag_status,vertrag_version,erstellt_am,geaendert_am)
                VALUES (?,?,?,'14.12.2026','16.12.2026','aktiv','entwurf',1,?,?)""",
                (self.vehicle_id, "Synthetischer Testmieter", "rental@example.invalid", portal.now_str(), portal.now_str()),
            ).lastrowid
            db.commit()
        finally:
            db.close()
        self.vehicle = portal.get_mietfahrzeug(self.vehicle_id)
        self.url = f"/admin/mietvorgang/{self.rental_id}/vertrag"

    def update(self, **fields):
        db = portal.get_db()
        try:
            db.execute(
                "UPDATE mietvorgaenge SET " + ",".join(name + "=?" for name in fields) + " WHERE id=?",
                (*fields.values(), self.rental_id),
            )
            db.commit()
        finally:
            db.close()

    def rental(self):
        return portal.get_mietvorgang(self.rental_id)

    def freeze_historical_contract(self):
        self.update(vertrag_status="bestaetigt", vertrag_felder_json=json.dumps({"uebergabeort": OLD_PLACE}))
        image = Image.new("RGB", (200, 80), "white")
        ImageDraw.Draw(image).line([(20, 50), (50, 20), (100, 60), (170, 25)], fill="black", width=4)
        signature = BytesIO()
        image.save(signature, "PNG")
        signature_bytes = signature.getvalue()
        signature_meta = {
            "name": "Synthetischer Testmieter", "ort": "Testort", "am": portal.now_str(),
            "sha256": portal.sha256_bytes(signature_bytes),
        }
        with portal.app.test_request_context("/"), patch.object(portal, "MIETVERTRAG_VERMIETER_ADRESSE", OLD_ADDRESS):
            snapshot = portal.mietvertrag_snapshot_erstellen(self.rental(), self.vehicle, None, signature_meta)
            pdf_bytes = portal.make_mietvertrag_pdf(self.rental(), self.vehicle, snapshot=snapshot).getvalue()
        snapshot_raw = portal.canonical_json(snapshot)
        snapshot_hash = portal.sha256_text(snapshot_raw)
        self.update(vertrag_snapshot_json=snapshot_raw, vertrag_snapshot_hash=snapshot_hash,
                    vertrag_pdf_hash=portal.sha256_bytes(pdf_bytes))
        db = portal.get_db()
        try:
            db.execute(
                """INSERT INTO mietvertrag_versionen
                (mietvorgang_id,version,text_version,status,snapshot_json,snapshot_sha256,pdf_base64,pdf_sha256,
                 unterschrift_base64,unterschrift_sha256,unterschrift_name,unterschrift_ort,unterschrift_am,
                 rechtlich_freigegeben,erstellt_am)
                VALUES (?,1,?,'bestaetigt',?,?,?,?,?,?,?,?,?,1,?)""",
                (self.rental_id, snapshot["text_version"], snapshot_raw, snapshot_hash,
                 b64encode(pdf_bytes).decode("ascii"), portal.sha256_bytes(pdf_bytes),
                 b64encode(signature_bytes).decode("ascii"), signature_meta["sha256"],
                 signature_meta["name"], signature_meta["ort"], signature_meta["am"], portal.now_str()),
            )
            db.commit()
        finally:
            db.close()
        version = portal.get_mietvertrag_version(self.rental_id, 1)
        self.assertEqual(portal.mietvertrag_version_integritaetsfehler(version), "")
        return version, pdf_bytes

    def test_new_draft_html_context_and_pdf_use_current_address(self):
        self.assertEqual(portal.MIETVERTRAG_VERMIETER_ADRESSE, CURRENT_ADDRESS)
        with portal.app.test_request_context("/"):
            context = portal.mietvertrag_kontext(self.rental(), self.vehicle)
        self.assertEqual(context["vermieter_adresse"], CURRENT_ADDRESS)
        self.assertEqual(context["uebergabeort"], "Betriebsgelände des Vermieters, " + CURRENT_ADDRESS)
        response = self.client.get(self.url)
        self.assertEqual(response.status_code, 200)
        page = response.get_data(as_text=True)
        self.assertIn(CURRENT_ADDRESS, page)
        self.assertNotIn(OLD_ADDRESS, page)
        self.assertNotIn(OLD_PLACE, page)
        response = self.client.get(self.url + ".pdf")
        self.assertEqual(response.status_code, 200)
        text = pdf_text(response.data)
        self.assertIn(CURRENT_ADDRESS, text)
        self.assertIn("Betriebsgelände des Vermieters, " + CURRENT_ADDRESS, text)
        self.assertNotIn("Mosbach-Lohrbach", text)

    def test_exact_former_standard_is_refreshed_without_writing_the_draft(self):
        self.update(vertrag_felder_json=json.dumps({"uebergabeort": OLD_PLACE}))
        before = self.rental()
        values = portal.mietvertrag_felder_werte(before, self.vehicle)
        self.assertEqual(values["uebergabeort"], portal.MIETVERTRAG_UEBERGABEORT_STANDARD)
        self.assertEqual(self.rental(), before)

    def test_custom_place_and_fixed_historical_fields_are_preserved(self):
        custom = "Abholung beim Kunden, Musterstraße 7, Teststadt"
        self.update(vertrag_felder_json=json.dumps({"uebergabeort": custom}))
        self.assertEqual(portal.mietvertrag_felder_werte(self.rental())["uebergabeort"], custom)
        self.update(vertrag_status="unterschrieben", vertrag_felder_json=json.dumps({"uebergabeort": OLD_PLACE}))
        self.assertEqual(portal.mietvertrag_felder_werte(self.rental())["uebergabeort"], OLD_PLACE)

    def test_fixed_preview_and_pdf_preserve_historical_snapshot_and_bytes(self):
        version, original_pdf = self.freeze_historical_contract()
        before_rental = self.rental()
        with patch.object(portal, "make_mietvertrag_pdf", side_effect=AssertionError("Signed PDF must not regenerate")):
            response = self.client.get(self.url)
            self.assertEqual(response.status_code, 200)
            page = response.get_data(as_text=True)
            preview = page.split("Vertragsvorschau</h2>", 1)[1].split("Fixiertes PDF öffnen", 1)[0]
            self.assertIn(OLD_ADDRESS, preview)
            self.assertNotIn(CURRENT_ADDRESS, preview)
            for path in (self.url + ".pdf", self.url + "/version/1.pdf"):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.data, original_pdf)
        self.assertEqual(self.rental(), before_rental)
        self.assertEqual(portal.get_mietvertrag_version(self.rental_id, 1), version)

    def test_new_version_updates_default_and_retains_previous_signed_record(self):
        version, original_pdf = self.freeze_historical_contract()
        new_version = portal.neue_mietvertrag_version(
            self.rental_id, "Aktuelle Abholadresse", expected_version=1,
            expected_snapshot_hash=version["snapshot_sha256"],
        )
        self.assertEqual(new_version, 2)
        self.assertEqual(portal.mietvertrag_felder_werte(self.rental())["uebergabeort"], portal.MIETVERTRAG_UEBERGABEORT_STANDARD)
        current_page = self.client.get(self.url).get_data(as_text=True)
        self.assertIn(CURRENT_ADDRESS, current_page)
        self.assertEqual(portal.get_mietvertrag_version(self.rental_id, 1), version)
        self.assertEqual(self.client.get(self.url + "/version/1.pdf").data, original_pdf)


if __name__ == "__main__":
    unittest.main()

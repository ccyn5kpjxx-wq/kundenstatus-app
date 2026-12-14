"""Explicit, two-step portal release of original ZUGFeRD invoices by an admin."""
import base64
from collections import Counter
from datetime import datetime
from hashlib import sha256
from io import BytesIO
import re
from uuid import uuid4
from xml.etree import ElementTree as ET
import zipfile

from flask import abort, make_response, render_template, request, session


class ImportErrorMessage(ValueError):
    pass


def _normalized(value):
    return " ".join((value or "").casefold().split())


def _invoice_date(pdf, number, partner):
    import fitz

    try:
        if not pdf.startswith(b"%PDF-"):
            raise ValueError()
        with fitz.open(stream=pdf, filetype="pdf") as doc:
            if doc.needs_pass or doc.embfile_names() != ["factur-x.xml"] or doc.page_count < 1:
                raise ValueError()
            if doc.embfile_info(0)["size"] > 1024 * 1024:
                raise ValueError()
            xml = doc.embfile_get(0).decode("utf-8-sig")
        if "<!" in xml or len(xml) > 1024 * 1024:
            raise ValueError()
        root = ET.fromstring(xml)
        header, = root.findall("./{*}ExchangedDocument")
        buyer, = root.findall(".//{*}ApplicableHeaderTradeAgreement/{*}BuyerTradeParty")
        if header.findtext("{*}ID") != number or header.findtext("{*}TypeCode") != "380":
            raise ValueError()
        date = header.findtext("{*}IssueDateTime/{*}DateTimeString", "")
        if not re.fullmatch(r"[0-9]{8}", date):
            raise ValueError()
        issued = datetime.strptime(date, "%Y%m%d").date().isoformat()
    except Exception as exc:
        raise ImportErrorMessage(f"{number} ist keine passende ZUGFeRD-Rechnung.") from exc
    if (not partner["name"] or _normalized(buyer.findtext("{*}Name")) != _normalized(partner["name"])
            or not partner["plz"] or buyer.findtext("{*}PostalTradeAddress/{*}PostcodeCode") != partner["plz"]):
        raise ImportErrorMessage(f"{number} hat einen anderen Empfänger oder eine abweichende PLZ.")
    return issued


def _read_package(raw, partner):
    invoices = {}
    try:
        with zipfile.ZipFile(BytesIO(raw)) as z:
            if not 1 <= len(z.infolist()) <= 200:
                raise ImportErrorMessage("Bitte 1 bis 200 Originale auswählen.")
            for entry in z.infolist():
                match = re.fullmatch(r"(RE[0-9]{3,12})-(archiv|[1-9][0-9]{0,8})\.pdf", entry.orig_filename)
                if (not match or entry.compress_type != zipfile.ZIP_STORED or entry.flag_bits & 1
                        or entry.file_size != entry.compress_size or not 0 < entry.file_size <= 8 * 1024**2):
                    raise ImportErrorMessage("Dateiname, Dateigröße oder ZIP-Format ungültig.")
                number, target = match.groups()
                if number in invoices:
                    raise ImportErrorMessage(f"{number} ist mehrfach im Paket.")
                pdf = z.read(entry)
                invoices[number] = (int(target) if target != "archiv" else None,
                                    _invoice_date(pdf, number, partner), pdf, sha256(pdf).hexdigest())
    except (zipfile.BadZipFile, NotImplementedError, EOFError, UnicodeError) as exc:
        raise ImportErrorMessage("Das ZIP-Paket ist ungültig.") from exc
    return invoices


def _plan(p, db, partner_id, invoices):
    lock = " FOR UPDATE" if p.USE_POSTGRES else ""
    orders = {}
    for row in db.execute("SELECT id, rechnung_nummer FROM auftraege WHERE autohaus_id=?" + lock,
                          (partner_id,)).fetchall():
        orders[row["id"]] = (row["rechnung_nummer"] or "").strip().upper()
    existing = {}
    for row in db.execute("""
        SELECT d.id,d.auftrag_id,d.stored_name,d.original_name,d.size,d.kategorie,d.quelle,
               d.kunde_sichtbar,d.versicherung_sichtbar,d.partner_sichtbar,d.sichtbarkeit_geprueft,d.mime_type
        FROM dateien d JOIN auftraege a ON a.id=d.auftrag_id WHERE a.autohaus_id=?
        AND d.quelle IN ('intern','werkstatt','lexware') AND d.kategorie IN ('rechnung','standard')
        AND LOWER(d.original_name) LIKE ?
        """ + lock, (partner_id, "%.pdf")).fetchall():
        name = row["original_name"].upper()
        if "ENTWURF" in name:
            continue
        for number in set(re.findall(r"(?<![A-Z0-9])RE[0-9]{3,12}(?![0-9])", name)) & invoices.keys():
            if number in existing:
                raise ImportErrorMessage(f"{number} ist im Portal mehrfach vorhanden.")
            existing[number] = dict(row)
    archive = {row["belegnummer"]: row for row in db.execute(
        "SELECT belegnummer,sha256,freigegeben FROM partner_rechnungsarchiv WHERE autohaus_id=?" + lock,
        (partner_id,)).fetchall()}
    plan = []
    for number, (oid, issued, pdf, digest) in invoices.items():
        doc, old = existing.get(number), archive.get(number)
        if ((oid is not None and oid not in orders)
                or (re.fullmatch(r"RE[0-9]+", orders.get(oid, "")) and orders[oid] != number)
                or any(n == number and i != oid for i, n in orders.items())
                or (doc and doc["auftrag_id"] != oid) or (old and oid is not None)):
            raise ImportErrorMessage(f"{number} passt nicht zur Auftragszuordnung.")
        if old:
            if old["sha256"] != digest or not old["freigegeben"]:
                raise ImportErrorMessage(f"{number} hat einen abweichenden oder gesperrten Archivbeleg.")
            action = "Bereits sichtbar"
        elif not oid:
            action = "Ins Archiv"
        elif not doc:
            action = "Neu am Auftrag"
        else:
            path = p.upload_file_path(doc)
            data = path.read_bytes() if path and path.is_file() else p.load_datei_backup_bytes(doc)
            if (doc["mime_type"] or "").split(";", 1)[0].strip().lower() not in ("", "application/pdf", "application/octet-stream"):
                raise ImportErrorMessage(f"{number} hat einen unerwarteten Dateityp.")
            if data is not None and data != pdf:
                raise ImportErrorMessage(f"{number} weicht vom gespeicherten Original ab.")
            if not doc["sichtbarkeit_geprueft"] and (doc["kunde_sichtbar"] or doc["versicherung_sichtbar"]):
                raise ImportErrorMessage(f"{number} hat ungeprüfte weitere Freigaben.")
            if data is None:
                has_backup = db.execute("SELECT id FROM datei_backups WHERE datei_id=?", (doc["id"],)).fetchone()
                if has_backup or doc["size"] != len(pdf) or doc["kunde_sichtbar"] or doc["versicherung_sichtbar"]:
                    raise ImportErrorMessage(f"{number} fehlt. Zuordnung einzeln prüfen.")
                action = "Original ergänzen"
            elif doc["kategorie"] == "rechnung" and doc["sichtbarkeit_geprueft"] and doc["partner_sichtbar"]:
                action = "Bereits sichtbar"
            else:
                action = "Freigeben"
        plan.append((number, oid, issued, action, doc["id"] if doc else None))
    return plan


def _publish(p, db, partner_id, invoices, plan, created):
    for number, oid, issued, action, doc_id in plan:
        if action == "Bereits sichtbar":
            continue
        _, _, pdf, digest = invoices[number]
        if not oid:
            db.execute("""
                INSERT INTO partner_rechnungsarchiv
                (autohaus_id,belegnummer,belegdatum,file_base64,size,sha256,freigegeben)
                VALUES (?,?,?,?,?,?,1)
            """, (partner_id, number, issued, base64.b64encode(pdf).decode("ascii"), len(pdf), digest))
            continue
        if action == "Freigeben":
            db.execute("""UPDATE dateien SET kategorie='rechnung',partner_sichtbar=1,sichtbarkeit_geprueft=1
                          WHERE id=? AND auftrag_id=?""", (doc_id, oid))
            continue
        path = p.UPLOAD_DIR / (uuid4().hex + ".pdf")
        with path.open("xb") as stream:
            created.append(path)
            stream.write(pdf)
        if doc_id:
            db.execute("""UPDATE dateien SET stored_name=?,mime_type='application/pdf',kategorie='rechnung',
                          partner_sichtbar=1,sichtbarkeit_geprueft=1 WHERE id=? AND auftrag_id=?""",
                       (path.name, doc_id, oid))
        else:
            doc_id = db.execute("""
                INSERT INTO dateien (auftrag_id,original_name,stored_name,mime_type,size,quelle,kategorie,
                    hochgeladen_am,sichtbarkeit_geprueft,kunde_sichtbar,partner_sichtbar,versicherung_sichtbar)
                VALUES (?,?,?,'application/pdf',?,'intern','rechnung',?,1,0,1,0)
            """, (oid, f"{number}-Auftrag-{oid}.pdf", path.name, len(pdf), p.now_str())).lastrowid
        if not p.store_datei_backup(db, doc_id, path):
            raise ImportErrorMessage(f"Original für {number} konnte nicht gesichert werden.")


def _process(p, partner, raw, release):
    digest = sha256(raw).hexdigest()
    if release and (request.form.get("bestaetigt") != "1" or request.form.get("paket_hash") != digest):
        raise ImportErrorMessage("Bitte dasselbe geprüfte Paket auswählen und die Freigabe bestätigen.")
    invoices = _read_package(raw, partner)
    db = p.open_fresh_db()
    created = []
    try:
        if not p.USE_POSTGRES:
            db.execute("BEGIN IMMEDIATE")
        locked = db.execute("SELECT id FROM autohaeuser WHERE id=? AND slug=? AND name=? AND plz=?"
                            + (" FOR UPDATE" if p.USE_POSTGRES else ""),
                            (partner["id"], partner["slug"], partner["name"], partner["plz"])).fetchone()
        if not locked:
            raise ImportErrorMessage("Das Autohaus hat sich geändert. Bitte neu prüfen.")
        plan = _plan(p, db, partner["id"], invoices)
        key = sha256(repr((partner["id"], partner["slug"], digest, plan)).encode()).hexdigest()
        if release:
            if session.get("rechnung_pruefung") != key:
                raise ImportErrorMessage("Bitte die aktuelle Zuordnung zuerst prüfen.")
            _publish(p, db, partner["id"], invoices, plan, created)
            db.commit()
            session.pop("rechnung_pruefung", None)
        else:
            db.rollback()
            session["rechnung_pruefung"] = key
    except Exception:
        db.rollback()
        for path in created:
            path.unlink(missing_ok=True)
        raise
    finally:
        db.close()
    return dict(plan=plan, counts=Counter(item[3] for item in plan), digest=digest, released=release)


def register_partner_invoice_import(p):
    @p.app.route("/admin/autohaus/<slug>/rechnungsimport", methods=["GET", "POST"])
    @p.admin_required
    def partner_rechnungsimport(slug):
        if not session.get("admin"):
            abort(403)
        partner = p.get_autohaus_by_slug(slug)
        if not partner:
            abort(404)
        result = {}
        if request.method == "POST":
            try:
                mode = request.form.get("mode")
                package = request.files.get("paket")
                if mode not in {"pruefen", "freigeben"} or not package:
                    raise ImportErrorMessage("Bitte ein ZIP-Paket auswählen.")
                result = _process(p, partner, package.read(), mode == "freigeben")
            except ImportErrorMessage as exc:
                result = dict(error=str(exc))
        response = make_response(render_template("partner_rechnungsimport.html", partner=partner, **result),
                                 400 if "error" in result else 200)
        response.headers["Cache-Control"] = "private, no-store"
        return response

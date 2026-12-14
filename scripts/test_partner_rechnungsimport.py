"""Synthetic ZUGFeRD originals through the admin and partner routes, with no external I/O."""
from hashlib import sha256
from html.parser import HTMLParser
from io import BytesIO
from pathlib import Path
import sys
import unittest
from uuid import uuid4
from xml.sax.saxutils import escape
from zipfile import ZipFile, ZIP_STORED

import fitz

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_kunden_rechnungen import document, initialize, isolated, login, order, p, partner, pdf_bytes, sql


def invoice(buyer, number, *, postcode='12345', type_code='380', date='20250302', note='Demo'):
    xml = f"""<rsm:CrossIndustryInvoice
        xmlns:rsm="urn:un:unece:uncefact:data:standard:CrossIndustryInvoice:100"
        xmlns:ram="urn:un:unece:uncefact:data:standard:ReusableAggregateBusinessInformationEntity:100"
        xmlns:udt="urn:un:unece:uncefact:data:standard:UnqualifiedDataType:100">
        <rsm:ExchangedDocument>
            <ram:ID>{escape(number)}</ram:ID><ram:TypeCode>{type_code}</ram:TypeCode>
            <ram:IssueDateTime><udt:DateTimeString format="102">{date}</udt:DateTimeString></ram:IssueDateTime>
        </rsm:ExchangedDocument>
        <rsm:SupplyChainTradeTransaction><ram:ApplicableHeaderTradeAgreement>
            <ram:BuyerTradeParty><ram:Name>{escape(buyer)}</ram:Name>
                <ram:PostalTradeAddress><ram:PostcodeCode>{postcode}</ram:PostcodeCode></ram:PostalTradeAddress>
            </ram:BuyerTradeParty>
        </ram:ApplicableHeaderTradeAgreement></rsm:SupplyChainTradeTransaction>
    </rsm:CrossIndustryInvoice>"""
    with fitz.open() as pdf:
        pdf.new_page().insert_text((50, 80), f'{note} Rechnung {number}\n{buyer}\n{postcode}')
        pdf.embfile_add('factur-x.xml', xml.encode('utf-8'))
        return pdf.tobytes()


def package(*entries):
    stream = BytesIO()
    with ZipFile(stream, 'w', compression=ZIP_STORED) as archive:
        for name, contents in entries:
            archive.writestr(name, contents)
    return stream.getvalue()


def rows(query, *args):
    db = p.get_db()
    try:
        return [dict(row) for row in db.execute(query, args)]
    finally:
        db.close()


class ImportForm(HTMLParser):
    """Submit the rendered controls, including the confirmation checkbox when present."""
    def __init__(self, html, payload):
        super().__init__()
        self.data = {}
        self.payload = payload
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag in ('input', 'button') and 'name' in attrs:
            self.data[attrs['name']] = ((BytesIO(self.payload), 'originale.zip')
                                        if attrs.get('type') == 'file' else attrs['value'])


class PartnerInvoiceImportTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        initialize()

    def setUp(self):
        self.slug = 'demo-' + uuid4().hex[:8]
        self.buyer = f'Demo Partner {self.slug}'
        self.partner = partner(self.slug)
        self.other_slug = 'other-' + uuid4().hex[:8]
        self.other = partner(self.other_slug)
        sql("UPDATE autohaeuser SET plz='12345' WHERE id IN (?,?)", (self.partner, self.other))
        self.oid, self.token = order(self.partner, archived=True)
        self.foreign, _ = order(self.other)
        self.url = f'/admin/autohaus/{self.slug}/rechnungsimport'
        self.index = f'/partner/{self.slug}/rechnungen'
        self.admin = self.new_admin()
        self.viewer = p.app.test_client()
        login(self.viewer, self.partner)

    def new_admin(self):
        client = p.app.test_client()
        with client.session_transaction() as session:
            session['admin'] = True
        form = client.get(self.url)
        self.assertEqual(form.status_code, 200)
        self.assertIn('csrf_token', form.text)
        self.assertIn('name="paket"', form.text)
        return client

    def post(self, payload, *, release=False, client=None, url=None, **options):
        client = client or self.admin
        form = {'paket': (BytesIO(payload), 'rechnungen.zip'), 'mode': 'pruefen'}
        if release:
            form.update(mode='freigeben', bestaetigt='1', paket_hash=sha256(payload).hexdigest())
        form = isolated.csrf_data(client, form)
        form.update(options)
        return client.post(url or self.url, data=form, content_type='multipart/form-data')

    def check_and_release(self, payload):
        form = self.admin.get(self.url)
        self.assertIn('enctype="multipart/form-data"', form.text)
        preview = self.admin.post(self.url, data=ImportForm(form.text, payload).data)
        self.assertEqual(preview.status_code, 200, preview.text[-1200:])
        release = ImportForm(preview.text, payload).data
        self.assertEqual(release['paket_hash'], sha256(payload).hexdigest())
        self.assertEqual(release['mode'], 'freigeben')
        result = self.admin.post(self.url, data=release)
        self.assertEqual(result.status_code, 200, result.text[-1200:])

    def files(self):
        return rows('SELECT * FROM dateien WHERE auftrag_id IN (?,?) ORDER BY id', self.oid, self.foreign)

    def archive(self):
        return rows('SELECT * FROM partner_rechnungsarchiv WHERE autohaus_id IN (?,?)', self.partner, self.other)

    def test_preview_release_and_retry_keep_order_and_originals_unchanged(self):
        sql("""UPDATE auftraege SET rechnung_nummer='RE9123', rechnung_status='geschrieben',
               bonus_netto_betrag=314.15, rechnung_geschrieben_am='2025-03-02' WHERE id=?""", (self.oid,))
        before = rows('SELECT * FROM auftraege WHERE id=?', self.oid)
        actual = invoice(self.buyer, 'RE9123')
        historic = invoice(self.buyer, 'RE9056')
        payload = package((f'RE9123-{self.oid}.pdf', actual), ('RE9056-archiv.pdf', historic))
        preview = self.post(payload)
        self.assertEqual(preview.status_code, 200, preview.text[-1200:])
        self.assertIn(sha256(payload).hexdigest(), preview.text)
        self.assertEqual((self.files(), self.archive()), ([], []))
        self.assertEqual(self.post(payload, release=True).status_code, 200)
        [item], [older] = self.files(), self.archive()
        self.assertEqual(item['auftrag_id'], self.oid)
        self.assertEqual(item['kategorie'], 'rechnung')
        self.assertTrue(item['partner_sichtbar'] and item['sichtbarkeit_geprueft'])
        self.assertFalse(item['kunde_sichtbar'] or item['versicherung_sichtbar'])
        self.assertEqual(older['autohaus_id'], self.partner)
        self.assertEqual(older['belegdatum'], '2025-03-02')
        self.assertEqual(older['sha256'], sha256(historic).hexdigest())
        self.assertEqual(older['freigegeben'], 1)
        self.check_and_release(payload)
        self.assertEqual((self.files(), self.archive()), ([item], [older]))
        self.assertEqual(rows('SELECT * FROM auftraege WHERE id=?', self.oid), before)
        page = self.viewer.get(self.index)
        self.assertIn('2 Rechnungen', page.text)
        for link, contents in ((str(item['id']), actual), (f"archiv/{older['id']}", historic)):
            with self.viewer.get(f'{self.index}/{link}/download') as result:
                self.assertEqual(result.status_code, 200)
                self.assertEqual(result.data, contents)
        customer = p.app.test_client()
        status = customer.get(f'/status/{self.token}')
        self.assertEqual(status.status_code, 200)
        self.assertNotIn('RE9123', status.text)
        self.assertNotIn('RE9056', status.text)
        self.assertEqual(customer.get(f"/status/{self.token}/rechnungen/{item['id']}").status_code, 404)

    def test_order_reassigned_after_preview_prevents_entire_release(self):
        payload = package(('RE9170-archiv.pdf', invoice(self.buyer, 'RE9170')),
                          (f'RE9171-{self.oid}.pdf', invoice(self.buyer, 'RE9171')))
        self.assertEqual(self.post(payload).status_code, 200)
        sql('UPDATE auftraege SET autohaus_id=? WHERE id=?', (self.other, self.oid))
        self.assertEqual(self.post(payload, release=True).status_code, 400)
        self.assertEqual((self.files(), self.archive()), ([], []))

    def test_admin_only_csrf_and_session_bound_review(self):
        payload = package(('RE9201-archiv.pdf', invoice(self.buyer, 'RE9201')))
        self.assertIn(self.viewer.get(self.url).status_code, {302, 403})
        with self.viewer.session_transaction() as session:
            session['csrf_token'] = uuid4().hex
        self.assertIn(self.post(payload, client=self.viewer, release=True).status_code, {302, 403})
        self.assertEqual(self.post(payload, csrf_token='invalid').status_code, 400)
        self.assertEqual(self.post(payload, release=True).status_code, 400)
        self.assertEqual(self.post(payload).status_code, 200)
        self.assertEqual(self.post(payload, client=self.new_admin(), release=True).status_code, 400)
        other_url = f'/admin/autohaus/{self.other_slug}/rechnungsimport'
        self.assertEqual(self.post(payload, url=other_url, release=True).status_code, 400)
        changed = package(('RE9201-archiv.pdf', invoice(self.buyer, 'RE9201', note='Changed')))
        self.assertEqual(self.post(changed, release=True).status_code, 400)
        for args in ({'bestaetigt': ''}, {'paket_hash': '0' * 64}, {'csrf_token': 'bad'}):
            self.assertEqual(self.post(payload).status_code, 200)
            self.assertEqual(self.post(payload, release=True, **args).status_code, 400)
        self.assertEqual((self.files(), self.archive()), ([], []))

    def test_cross_partner_or_invalid_entry_rejects_whole_batch(self):
        sql("UPDATE auftraege SET rechnung_nummer='RE9301' WHERE id=?", (self.oid,))
        pdf = invoice(self.buyer, 'RE9300')
        invalid = (
            (f'RE9300-{self.foreign}.pdf', pdf),
            (f'RE9300-{self.oid}.pdf', pdf),
            ('RE9300-archiv.pdf', invoice(f'Demo Partner {self.other_slug}', 'RE9300')),
            ('RE9300-archiv.pdf', invoice(self.buyer, 'RE9300', postcode='99999')),
            ('RE9300-archiv.pdf', invoice(self.buyer, 'RE9300', type_code='381')),
            ('RE9300-archiv.pdf', invoice(self.buyer, 'RE9300', date='20250230')),
            ('RE9300-archiv.pdf', pdf_bytes()),
            ('RE9300-archiv.pdf', b'%PDF-broken'),
            ('RE9301-archiv.pdf', pdf),
            ('../RE9300-archiv.pdf', pdf),
        )
        self.assertEqual(self.post(b'not a zip').status_code, 400)
        duplicate = invoice(self.buyer, 'RE9301')
        self.assertEqual(self.post(package(('RE9301-archiv.pdf', duplicate),
                                           (f'RE9301-{self.oid}.pdf', duplicate))).status_code, 400)
        valid = ('RE9302-archiv.pdf', invoice(self.buyer, 'RE9302'))
        for index, bad in enumerate(invalid):
            with self.subTest(case=index):
                payload = package(valid, bad)
                self.assertEqual(self.post(payload).status_code, 400)
                self.assertEqual(self.post(payload, release=True).status_code, 400)
        self.assertEqual((self.files(), self.archive()), ([], []))

    def test_conflicting_original_never_replaces_released_pdf(self):
        original = invoice(self.buyer, 'RE9401')
        old = invoice(self.buyer, 'RE9402')
        self.check_and_release(package((f'RE9401-{self.oid}.pdf', original), ('RE9402-archiv.pdf', old)))
        before = self.files(), self.archive()
        for number, target in (('RE9401', self.oid), ('RE9402', 'archiv')):
            changed = invoice(self.buyer, number, note='Different PDF')
            payload = package((f'{number}-{target}.pdf', changed))
            self.assertEqual(self.post(payload).status_code, 400)
        self.assertEqual((self.files(), self.archive()), before)

    def test_existing_identical_internal_original_is_released_without_duplicate(self):
        pdf = invoice(self.buyer, 'RE9501')
        doc, _ = document(self.oid, f'RE9501-Auftrag-{self.oid}.pdf', released=False,
                          partner_visible=False, customer=False)
        [item] = self.files()
        (p.UPLOAD_DIR / item['stored_name']).write_bytes(pdf)
        sql("UPDATE dateien SET size=? WHERE id=?", (len(pdf), doc))
        payload = package((f'RE9501-{self.oid}.pdf', pdf))
        self.assertEqual(self.post(payload).status_code, 200)
        self.assertNotIn('RE9501', self.viewer.get(self.index).text)
        self.assertEqual(self.post(payload, release=True).status_code, 200)
        [released] = self.files()
        self.assertEqual(released['id'], doc)
        self.assertTrue(released['partner_sichtbar'] and released['sichtbarkeit_geprueft'])
        self.assertFalse(released['kunde_sichtbar'] or released['versicherung_sichtbar'])
        with self.viewer.get(f'{self.index}/{doc}/download') as response:
            self.assertEqual(response.data, pdf)


if __name__ == '__main__':
    unittest.main(verbosity=2)

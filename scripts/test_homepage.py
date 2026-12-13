from pathlib import Path
from datetime import date, datetime
from html.parser import HTMLParser
import sys
from html import unescape
import re
import json
from urllib.parse import parse_qs, urlparse
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import smoke_test as isolated  # noqa: E402

portal = isolated.portal


def print_checks(checks):
    for label, passed in checks.items():
        print(f"[{'OK' if passed else 'FEHLER'}] {label}")


def main():
    portal.app.config["TESTING"] = True
    client = portal.app.test_client()
    response = client.get("/homepage")
    html = response.get_data(as_text=True)
    team_html = client.get("/team").get_data(as_text=True)
    leistungen_html = client.get("/leistungen").get_data(as_text=True)
    partner_html = client.get("/geschaeftspartner").get_data(as_text=True)
    dealer_link = client.get("/autohaeuser")
    dealer_path = "/anfrage?anliegen=autohaus_probeauftrag"
    with patch.object(portal, "PORTAL_BASE_URL", "https://portal.example.test"):
        external_dealer_link = client.get("/autohaeuser")
    css = client.get("/static/homepage/homepage-kompakt.css")
    hero_html = html.split('aria-labelledby="hero-title"', 1)[1].split('</section>', 1)[0]
    heading = re.search(r'<h1\b[^>]*>(.*?)</h1>', hero_html, re.S)
    heading_text = ' '.join(unescape(re.sub(r'<[^>]+>', '', heading[1].replace('<br>', ' '))).split()) if heading else ''
    season_html = html.split('id="aktuell"', 1)[1].split('</section>', 1)[0]
    deck_html = season_html.split('data-current-deck', 1)[1]
    services_html = html.split('id="leistungen"',1)[1].split('</section>',1)[0]
    oil_form = client.get('/anfrage?anliegen=mechanikanfrage&mechanik_kategorie=oelwechsel').get_data(as_text=True)
    care_form = client.get('/anfrage?anliegen=fahrzeugpflege').get_data(as_text=True)
    saison = portal.homepage_jahreszeit()
    image_data = portal.app.jinja_env.get_template("_homepage_image_data.html").module.images
    def image_path(filename):
        return "/static/" + image_data[filename]["src"]
    class DeckMarkup(HTMLParser):
        def __init__(self):
            super().__init__()
            self.cards, self.controls, self.choices = [], [], []
            self.card_links, self.article_stack = [], []
        def handle_starttag(self, tag, attrs):
            data = dict(attrs)
            if "data-current-card" in data:
                self.cards.append(data)
                self.card_links.append([])
            if tag == "article":
                index = len(self.cards) - 1 if "data-current-card" in data else (
                    self.article_stack[-1] if self.article_stack else None)
                self.article_stack.append(index)
            if (tag == "a" and self.article_stack and self.article_stack[-1] is not None
                    and "current-booking" in data.get("class", "").split()):
                self.card_links[self.article_stack[-1]].append(data.get("href", ""))
            if "data-deck-prev" in data or "data-deck-next" in data:
                self.controls.append((tag, data))
            if "data-deck-index" in data:
                self.choices.append((tag, data))
        def handle_endtag(self, tag):
            if tag == "article" and self.article_stack:
                self.article_stack.pop()
    deck = DeckMarkup()
    deck.feed(deck_html)
    def card_link_reachable(href):
        target = urlparse(href)
        allowed_hosts = {"", urlparse(portal.PORTAL_BASE_URL or "").netloc}
        if (target.scheme not in ("", "http", "https") or target.netloc not in allowed_hosts
                or not target.path.startswith("/")):
            return False
        path = target.path + ("?" + target.query if target.query else "")
        return client.get(path).status_code == 200
    shop_links = deck.card_links[0] if deck.cards and deck.cards[0].get("data-card-title") == "Shop" else []
    tire_links = deck.card_links[1] if len(deck.cards) > 1 and deck.cards[1].get("data-card-title") == "Reifen" else []
    tire_destinations = {"reifenshop" if urlparse(href).path == "/shop/reifen" else
                         parse_qs(urlparse(href).query).get("anliegen", [""])[0] for href in tire_links}
    deck_script = client.get("/static/homepage/aktuelles-karten.js")
    checks = {
        "Status 200": response.status_code == 200,
        "Homepage nicht veraltet cachen": "no-store" in response.headers.get("Cache-Control", ""),
        "Hauptueberschrift benennt Werkstattangebot und Ort": html.count("<h1") == 1 and heading_text == "Karosserie & Lack in Mosbach.",
        "Abstimmung mit der Versicherung im Einstieg erklaert": "Abstimmung mit Ihrer Versicherung" in hero_html,
        "Fotoanfrage und Anruf direkt erreichbar": (
            'href="/anfrage?anliegen=auswahl">Reparatur mit Foto anfragen' in hero_html
            and f'href="{portal.public_workshop_contact()["telefon_url"]}"' in hero_html
        ),
        "Shop und Reifenmontage im Einstieg getrennt erreichbar": (
            'href="/shop">Reifen oder Felgen kaufen' in hero_html
            and 'href="/anfrage?anliegen=reifenservice#terminbuchung">Termin mit eigenen Rädern buchen' in hero_html
        ),
        "Shopklick aus dem Einstieg auswertbar": "home-hero-shop" in portal.SHOP_KLICK_ELEMENTE["/"]
        and 'data-shop-click="home-hero-shop"' in hero_html,
        "Alle drei Kundengruppen erreichbar": all(x in html for x in ("Privatkunden", "Autohäuser &amp;", "Werkstätten", "Firmenflotten", "/geschaeftspartner")),
        "Autohaus-Kachel öffnet die erste Fahrzeuganfrage": 'class="audience" href="/autohaeuser"' in html
        and "Erstes Fahrzeug anfragen" in html and dealer_link.status_code == 302 and dealer_link.location == dealer_path,
        "Kurzlink nutzt auch das getrennte Partnerportal": external_dealer_link.location == "https://portal.example.test" + dealer_path,
        "Flotten-Kachel und bestehender Partnerzugang erreichbar": html.count('class="audience" href="/geschaeftspartner"') == 1
        and 'href="/autohaeuser"' in partner_html and 'href="/partner"' in partner_html,
        "Interne Partner-Sprunglinks bleiben erhalten": all(x in partner_html for x in ('href="#autohaeuser"', 'href="#flotten"', 'id="autohaeuser"', 'id="flotten"')),
        "Portalzugang getrennt von Fotoanfrage": 'href="/portale"' in html and "Portale &amp; Zugänge" in html and "/anfrage?anliegen=auswahl" in html,
        "Ausfuehrliche Leistungen ueber Unterseite erreichbar": 'href="/leistungen"' in html and 'id="unsere-arbeiten"' not in html and all(f'id="arbeit-{slug}"' in leistungen_html for slug in ("reifenmontage", "bremsenservice", "oelservice", "inspektion", "lackierung", "karosserie", "smart-repair", "dellen-hagel", "autoglas", "reifenlager", "schadenabwicklung", "mobilitaet")),
        "Werkstatt und Geschichte auf Ueber-uns-Seite": '/team#neue-werkstatt' in html and '/team#unsere-geschichte' in html and all(f'id="{anchor}"' in team_html for anchor in ("neue-werkstatt", "unsere-geschichte")),
        "Zentrales Anfrageformular verlinkt": '/anfrage?anliegen=' in html and "mailto:info@auto-lackierzentrum.de?subject=" not in html,
        "Mobile Navigation und Portale vorhanden": all(x in html for x in ('class="menu-toggle"', 'aria-controls="hauptmenue"', 'class="mobile-portal-link"', "aria-expanded")),
        "Vertrauen und persoenlicher Kontakt gebuendelt": all(x in html for x in ('id="vertrauen"', "Meisterbetrieb für Karosserie", "Margita Höfer", "Google-Bewertungen ansehen")),
        "Unbestaetigte Oeffnungszeiten entfernt": "Mo–Sa:" not in html and '"openingHoursSpecification"' not in html,
        "HU-AU korrekt ueber externen Pruefpartner": "externen Prüfpartner" in html and "externen Prüfpartner" in leistungen_html,
        "Strukturierte Unternehmensdaten": '"@type":"AutoBodyShop"' in html,
        "Sprunglink vorhanden": 'class="skip-link" href="#inhalt"' in html,
        "Hero-Bild vorgeladen": 'rel="preload" as="image"' in html,
        "Saisonfoto im aktuellen Angebot vorhanden": image_path(saison["hero_bild"]) in season_html and (ROOT / "static" / saison["hero_bild"]).is_file() and 'werkstatt-hero-v3.webp' not in html,
        "Reifenbuchung und Leistungen im Saisonbereich": all(x in season_html for x in ('Aktuell bei uns',saison['reifen_titel'],'Termin mit eigenen Rädern buchen','/anfrage?anliegen=reifenservice#terminbuchung','Ölcheck','Aufbereitung')),
        "Acht Themen mit Shopkarte an erster Stelle": [card.get("data-card-title") for card in deck.cards] == ["Shop", "Reifen", "Versicherungsschaden", "Lackierarbeiten", "Bremsen", "Ölcheck", "Aufbereitung", "Leasing-Check"],
        "Alle Karten ohne JavaScript lesbar und verlinkt": bool(deck.cards) and all("hidden" not in card and "inert" not in card for card in deck.cards) and all(links and all(card_link_reachable(href) for href in links) for links in deck.card_links),
        "Reifenkarte bietet Reifenauswahl und Werkstatttermin": {"reifenshop", "reifenservice"} <= tire_destinations,
        "Felgen direkt aus der ersten Shopkarte erreichbar": (
            shop_links == ["/shop/felgen", "/shop"]
            and 'href="/shop">Reifen &amp; Felgen Shop</a>' in html
            and 'data-shop-click="home-felgen" href="/shop/felgen"' in deck_html
            and '1 von 8 · Shop</p>' in deck_html
        ),
        "Kartenpfeile und Themen sind beschriftete native Buttons": len(deck.controls) == 2 and all(tag == "button" and data.get("type") == "button" and data.get("aria-label") and data.get("aria-controls") == "aktuelle-karten" for tag, data in deck.controls) and len(deck.choices) == 8 and all(tag == "button" and data.get("aria-pressed") in ("true", "false") for tag, data in deck.choices),
        "Leasingkarte bietet Check vor Rueckgabe und Smart Repair": all(x in deck_html for x in ('Leasing-Check &amp; Smart Repair','Unnötige Rückgabekosten vermeiden.','Dellen und kleine Lackschäden vorab prüfen.','?anliegen=leasingrueckgabe#kurzanfrage')) and client.get('/static/homepage/karte-leasing-v2-20261021.webp').status_code == 200,
        "Kartenwechsel erreichbar und Status barrierearm": deck_script.status_code == 200 and '/static/homepage/aktuelles-karten.js' in html and 'aria-live="polite" aria-atomic="true" data-deck-status' in deck_html,
        "Bremsenkarte mit Anfragelink und vollstaendigem Bremsenmotiv": '/anfrage?anliegen=bremsenservice#kurzanfrage' in deck_html and 'Bremsen anfragen' in deck_html and 'Bremsentermin online buchen' not in deck_html and image_path('homepage/karte-bremsen-v2-20261021.webp') in deck_html and client.get('/static/homepage/karte-bremsen-v2-20261021.webp').status_code == 200,
        "Newslinks starten mit passendem Anliegen": 'value="oelwechsel" checked' in oil_form and 'name="pflege_kategorie"' in care_form,
        "Leistungsuebersicht bleibt vollstaendig ohne zweiten Buchungsbutton": services_html.count('class="service-item"') == 9 and 'href="/leistungen/reifenservice"' in services_html and 'data-reifen-buchung' not in services_html,
        "Aktuelle Werkstattadresse ohne zukuenftigen Umzugshinweis": "Alte Neckarelzer Straße 18/1" in html and "Binauer" not in html and "Mosbach-Lohrbach" not in html and "1. November 2026" not in html and "01.11.2026" not in html and css.status_code == 200,
        "Team und Partner fuehren denselben Standort": all("Alte Neckarelzer Straße 18/1" in page and "1. November 2026" not in page and "Mosbach-Lohrbach" not in page for page in (team_html, partner_html)),
        "Routenlink mit exakter neuer Zieladresse": parse_qs(urlparse(portal.WERKSTATT_ANFAHRT_URL).query).get("destination") == ["Alte Neckarelzer Straße 18/1, 74821 Mosbach"] and "Route planen" in html and "maps/dir/?api=1" in html,
        "Strukturierte Adresse stimmt mit dem sichtbaren Standort ueberein": json.loads(html.split('<script type="application/ld+json">',1)[1].split("</script>",1)[0])["address"] == {"@type":"PostalAddress","streetAddress":"Alte Neckarelzer Straße 18/1","postalCode":"74821","addressLocality":"Mosbach","addressCountry":"DE"},
        "Lazy Loading ausserhalb des Titelbilds": html.count('loading="lazy"') >= 4,
        "Cookielose Besucherstatistik eingebunden": "/api/besucher" in html and "localStorage" not in html and "document.cookie" not in html,
        "Vorschau nicht indexierbar": 'name="robots" content="noindex, nofollow"' in html,
    }
    print_checks(checks)

    season_checks = {}
    for month, key in enumerate(("winter", "winter", "fruehling", "fruehling", "fruehling", "sommer", "sommer", "sommer", "herbst", "herbst", "herbst", "winter"), 1):
        season_checks[f"Jahreszeit im Monat {month:02d}"] = portal.homepage_jahreszeit(date(2028, month, 1))["key"] == key
    for tag, key in ((date(2028, 2, 29), "winter"), (date(2026, 5, 31), "fruehling"), (date(2026, 8, 31), "sommer"), (date(2026, 11, 30), "herbst")):
        season_checks[f"Saisonende am {tag.isoformat()}"] = portal.homepage_jahreszeit(tag)["key"] == key
    class BerlinBoundary(datetime):
        @classmethod
        def now(cls, tz=None):
            # UTC is still February; the homepage must already show March in Berlin.
            return datetime(2026, 2, 28, 23, 30, tzinfo=portal.timezone.utc).astimezone(tz)
    with patch.object(portal, "datetime", BerlinBoundary):
        season_checks["Saisonwechsel nach Berliner Ortszeit"] = portal.homepage_jahreszeit()["key"] == "fruehling"
    for month, key in ((1, "winter"), (4, "fruehling"), (7, "sommer"), (10, "herbst")):
        expected = portal.homepage_jahreszeit(date(2026, month, 15))
        with patch.object(portal, "homepage_jahreszeit", return_value=expected):
            seasonal_response = client.get("/homepage")
        seasonal_html = seasonal_response.get_data(as_text=True)
        shop_motif = "winterreifen-coupe" if key in ("herbst", "winter") else "reifen-coupe"
        season_photo_path = image_path(expected['hero_bild'])
        season_photo = re.search(r'<img\b[^>]*src="' + re.escape(season_photo_path) + r'"[^>]*>', seasonal_html)
        season_checks[f"Homepage mit vollstaendigen {key}-Motiven"] = (
            seasonal_response.status_code == 200
            and f'data-jahreszeit="{key}"' in seasonal_html
            and season_photo is not None and 'loading="lazy"' in season_photo[0]
            and f'href="{season_photo_path}"' not in seasonal_html.split('</head>', 1)[0]
            and expected['reifen_titel'] in seasonal_html
            and f"/static/shop_v2/{shop_motif}.webp" in seasonal_html
            and f"/static/shop_v2/{shop_motif}-800.webp" in seasonal_html
            and client.get(season_photo_path).status_code == 200
            and all(client.get(f"/static/shop_v2/{shop_motif}{size}.webp").status_code == 200
                    for size in ("", "-800"))
        )
    season_checks["Oel- und Pflegekarten mit erreichbaren Bildern"] = all(
        src in deck_html and client.get(src).status_code == 200
        for src in (image_path('homepage/karte-oelservice-20261021.webp'), '/static/homepage/pflege-rsq8.webp')
    )
    checks.update(season_checks)
    print_checks(season_checks)

    captured = {}
    original_create_lead = portal.create_lead
    original_get_lead = portal.get_lead
    original_backup = portal.schedule_change_backup
    original_lead_mail = portal.sende_website_lead_benachrichtigung
    original_lead_notice = portal.lead_notice
    original_notify_lead_workshop = portal.notify_lead_workshop
    def fake_create_lead(payload, *, notify_wheel_service=True):
        captured["payload"] = payload
        return 991

    def fake_lead_mail(lead_id, payload, anliegen_label=""):
        captured["mail"] = {
            "lead_id": lead_id,
            "payload": payload,
            "anliegen_label": anliegen_label,
        }

    portal.create_lead = fake_create_lead
    portal.get_lead = lambda lead_id: {
        "id": lead_id,
        "kunden_status_url": "https://portal.example.test/lead/test-token",
    }
    portal.schedule_change_backup = lambda _reason: None
    portal.sende_website_lead_benachrichtigung = fake_lead_mail
    portal.lead_notice = lambda *_args, **_kwargs: None
    portal.notify_lead_workshop = lambda *_args, **_kwargs: None
    try:
        form_get = client.get("/anfrage?anliegen=leasingrueckgabe")
        form_html = form_get.get_data(as_text=True)
        farbton_html = client.get("/anfrage?anliegen=farbton").get_data(as_text=True)
        with client.session_transaction() as sess:
            csrf_token = sess.get(portal.CSRF_FIELD_NAME)
        form_post = client.post(
            "/anfrage",
            data={
                portal.CSRF_FIELD_NAME: csrf_token,
                "anliegen": "leasingrueckgabe",
                "besichtigungsart": "vor_ort",
                "name": "Test Kunde",
                "telefon": "0171 1234567",
                "email": "kunde@example.test",
                "fahrzeug": "VW Golf 8",
                "wunschdatum": "",
                "fahrzeug_link": "https://example.test/fahrzeug",
                "nachricht": "Bitte vor Rückgabe prüfen.",
                "website": "",
            },
            follow_redirects=False,
        )
        leasing_payload = dict(captured.get("payload", {}))
        farbton_post = client.post(
            "/anfrage",
            data={
                portal.CSRF_FIELD_NAME: csrf_token,
                "anliegen": "farbton",
                "besichtigungsart": "vor_ort",
                "name": "Test Kunde",
                "telefon": "0171 1234567",
                "email": "kunde@example.test",
                "fahrzeug": "VW Golf 8",
                "wunschdatum": "",
                "fahrzeug_link": "https://example.test/darf-nicht-gespeichert-werden",
                "nachricht": "Beratung zum passenden Farbton.",
                "website": "",
            },
            follow_redirects=False,
        )
        farbton_beschreibung = captured.get("payload", {}).get("beschreibung", "")
        success = client.get(form_post.headers.get("Location", "")) if form_post.status_code == 302 else None
        form_checks = {
            "Anfrageformular Status 200": form_get.status_code == 200,
            "Leasing vorausgewaehlt": 'value="leasingrueckgabe" selected' in form_html,
            "CSRF und Honeypot": 'name="csrf_token"' in form_html and 'name="website"' in form_html,
            "Mehrfachbild-Upload im Standardformular": all(marker in form_html for marker in (
                'enctype="multipart/form-data"', 'name="bilder"', 'multiple', "Bis zu 5 Bilder",
            )),
            "Prueffelder nur fuer Fahrzeugchecks": 'data-anliegen-visible="kaufberatung leasingrueckgabe"' in form_html
            and 'data-anliegen-visible="kaufberatung"' in form_html
            and 'data-anliegen-visible="kaufberatung" hidden' in farbton_html
            and 'data-anliegen-visible="kaufberatung leasingrueckgabe" hidden' in farbton_html,
            "Anfrage PRG": form_post.status_code == 302 and "gesendet=1" in form_post.headers.get("Location", ""),
            "Website-Lead gespeichert": leasing_payload.get("quelle") == "website",
            "Werkstatt per E-Mail benachrichtigt": captured.get("mail", {}).get("lead_id") == 991
            and captured.get("mail", {}).get("payload", {}).get("kunde_email") == "kunde@example.test",
            "Vor-Ort-Aufpreis dokumentiert": "gegen Aufpreis" in leasing_payload.get("beschreibung", ""),
            "Unpassende Pruefwerte verworfen": farbton_post.status_code == 302
            and "Prüfort:" not in farbton_beschreibung
            and "Fahrzeuganzeige:" not in farbton_beschreibung,
            "Keine WhatsApp-Einwilligung behauptet": "keine WhatsApp-Einwilligung" in leasing_payload.get("notiz", ""),
            "Bestaetigung ohne Lead-ID": success is not None and success.status_code == 200 and "Ihre Anfrage ist angekommen" in success.get_data(as_text=True) and "991" not in success.get_data(as_text=True),
        }
    finally:
        portal.create_lead = original_create_lead
        portal.get_lead = original_get_lead
        portal.schedule_change_backup = original_backup
        portal.sende_website_lead_benachrichtigung = original_lead_mail
        portal.lead_notice = original_lead_notice
        portal.notify_lead_workshop = original_notify_lead_workshop
    print_checks(form_checks)

    team_html = client.get("/team").get_data(as_text=True)
    leistungen_html = client.get("/leistungen").get_data(as_text=True)
    category_checks = {
        "Geschaeftsfuehrer auf Teamseite": all(marker in team_html for marker in (
            "Christopher Gärtner", "Geschäftsführer", "homepage/portrait.webp", "member is-lead"
        )),
        "Gruppenfoto auf Teamseite": all(marker in team_html for marker in (
            "team-group", "homepage/team-daniel-hannes-abdul-v2.png", "Daniel, Hannes &amp; Abdul",
            "Gute Arbeit entsteht", "Unser Anspruch bei Gärtner"
        )),
        "Echtes Hannes-Foto in der Einzelkarte": all(marker in team_html for marker in (
            "member is-hannes", "member-photo", 'alt="Hannes, Auszubildender zum Fahrzeuglackierer"'
        )) and "hannes-azubi-fahrzeuglackierer-v2.webp" not in team_html,
        "Teamseite nutzt Anfrageformular": "Dellenreparatur anfragen" in team_html and "/anfrage?anliegen=dellenreparatur" in team_html,
        "Leistungsseite nutzt Anfrageformular": "Anfrage mit Foto" in leistungen_html
        and "/anfrage?anliegen=leasingrueckgabe" in leistungen_html,
        "Autoglas und Schadenabwicklung auf Leistungsseite": all(marker in leistungen_html for marker in (
            "Autoglas", "Glasschäden", 'id="arbeit-autoglas"', 'id="arbeit-schadenabwicklung"',
        )),
        "Leasingrueckgabe und Kaufcheck erreichbar": all(label in leistungen_html for label in (
            "Leasingrückgabe", "Kaufcheck", "/anfrage?anliegen=leasingrueckgabe", "/anfrage?anliegen=kaufberatung"
        )),

    }
    print_checks(category_checks)

    original_public_only = portal.PUBLIC_SITE_ONLY
    original_indexable = portal.PUBLIC_SITE_INDEXABLE
    original_portal_base = portal.PORTAL_BASE_URL
    original_public_base = portal.PUBLIC_BASE_URL
    original_public_hosts = portal.PUBLIC_HOSTS.copy()
    original_datenschutz_freigabe = portal.DATENSCHUTZ_RECHTLICH_FREIGEGEBEN
    try:
        portal.PUBLIC_SITE_ONLY = True
        portal.PUBLIC_SITE_INDEXABLE = False
        portal.PORTAL_BASE_URL = "https://portal.example.test"
        portal.PUBLIC_BASE_URL = "https://www.example.test"
        portal.PUBLIC_HOSTS = {"example.test", "www.example.test"}
        public_client = portal.app.test_client()
        public_home = public_client.get("/")
        public_html = public_home.get_data(as_text=True)
        public_checks = {
            "Public-only Startseite": public_home.status_code == 200,
            "Public-only sperrt Admin": public_client.get("/admin").status_code == 404,
            "Public-only sperrt Formularspeicherung": public_client.get("/anfrage").status_code == 404,
            "Homepage verlinkt persistentes Portal": "https://portal.example.test/anfrage?anliegen=" in public_html,
            "Bremsenanfrage auf oeffentlicher Seite verlinkt Portalhost": 'https://portal.example.test/anfrage?anliegen=bremsenservice#kurzanfrage' in public_html,
            "Vorschau blockiert Suchmaschinen": "Disallow: /" in public_client.get("/robots.txt").get_data(as_text=True),
        }
        portal.PUBLIC_SITE_INDEXABLE = True
        live_home = public_client.get("/", base_url="https://www.example.test")
        live_html = live_home.get_data(as_text=True)
        public_checks["Live-Sitemap vorbereitet"] = (
            public_client.get("/sitemap.xml", base_url="https://www.example.test").status_code == 200
            and "https://www.example.test/team" in public_client.get(
                "/sitemap.xml", base_url="https://www.example.test"
            ).get_data(as_text=True)
        )
        sitemap = public_client.get("/sitemap.xml", base_url="https://www.example.test").get_data(as_text=True)
        for path, heading in (("/shop", "Felgen &amp; Reifen"), ("/shop/felgen", "Felgen kaufen in Mosbach"),
                              ("/shop/reifen", "Reifen kaufen in Mosbach")):
            shop = public_client.get(path, base_url="https://www.example.test")
            shop_html = shop.get_data(as_text=True)
            public_checks[f"Shopseite {path} indexierbar und verlinkt Anfrage"] = (
                shop.status_code == 200 and heading in shop_html
                and 'name="robots" content="index, follow"' in shop_html
                and f'rel="canonical" href="https://www.example.test{path}"' in shop_html
                and f"<loc>https://www.example.test{path}</loc>" in sitemap
                and 'https://portal.example.test/anfrage' in shop_html
                and '<form' not in shop_html
            )
        public_checks["Shop-Vorschau bleibt nicht indexierbar"] = (
            'name="robots" content="noindex, nofollow"' in public_client.get("/shop").get_data(as_text=True)
        )
        public_checks["Oeffentliche Domain indexierbar"] = (
            live_home.status_code == 200
            and 'name="robots" content="index, follow"' in live_html
            and "Disallow: /partner" in public_client.get(
                "/robots.txt", base_url="https://www.example.test"
            ).get_data(as_text=True)
        )
        portal.PUBLIC_SITE_ONLY = False
        shared_client = portal.app.test_client()
        public_host_root = shared_client.get("/", base_url="https://www.example.test")
        for path, mime in (("/favicon.ico", "image/x-icon"), ("/static/homepage/gaertner.ico", "image/"),
                           ("/static/homepage/gaertner.svg", "image/svg+xml"),
                           ("/static/homepage/gaertner-touch.png", "image/png")):
            asset = shared_client.get(path, base_url="https://www.example.test")
            public_checks[f"Öffentliches Seitensymbol {path}"] = (
                asset.status_code == 200 and asset.mimetype.startswith(mime)
                and (path == "/favicon.ico" or path in public_host_root.get_data(as_text=True))
                and (not path.endswith(".ico") or asset.data.startswith(b"\x00\x00\x01\x00\x04\x00"))
            )
            asset.close()
        portal_icon = shared_client.get("/favicon.ico", base_url="https://portal.example.test")
        public_checks["Portalsymbol bleibt separat"] = (
            portal_icon.status_code == 200 and portal_icon.mimetype == "image/png"
        )
        portal_icon.close()
        portal_host_root = shared_client.get("/", base_url="https://portal.example.test")
        public_host_admin = shared_client.get("/admin", base_url="https://www.example.test")
        portal_host_homepage = shared_client.get("/homepage", base_url="https://portal.example.test")
        portal_host_robots = shared_client.get("/robots.txt", base_url="https://portal.example.test")
        portal_host_sitemap = shared_client.get("/sitemap.xml", base_url="https://portal.example.test")
        portal.DATENSCHUTZ_RECHTLICH_FREIGEGEBEN = True
        datenschutz = shared_client.get("/datenschutz", base_url="https://www.example.test")
        datenschutz_html = datenschutz.get_data(as_text=True)
        public_checks["Hauptdomain zeigt Homepage"] = public_host_root.status_code == 200 and "Karosserie, Lack" in public_host_root.get_data(as_text=True)
        public_checks["Portalhost behaelt Portal-Start"] = portal_host_root.status_code == 302 and "/admin" in portal_host_root.headers.get("Location", "")
        public_checks["Hauptdomain sperrt interne Routen"] = public_host_admin.status_code == 404
        public_checks["Portalhost bleibt von Suchmaschinen gesperrt"] = (
            'name="robots" content="noindex, nofollow"' in portal_host_homepage.get_data(as_text=True)
            and "Disallow: /" in portal_host_robots.get_data(as_text=True)
            and portal_host_sitemap.status_code == 404
        )
        public_checks["Datenschutz ohne Entwurfsplatzhalter"] = (
            datenschutz.status_code == 200
            and 'name="robots" content="index, follow"' in datenschutz_html
            and 'rel="canonical" href="https://www.example.test/datenschutz"' in datenschutz_html
            and "Prüffassung" not in datenschutz_html
            and "muss vor der rechtlichen Freigabe" not in datenschutz_html
        )
    finally:
        portal.PUBLIC_SITE_ONLY = original_public_only
        portal.PUBLIC_SITE_INDEXABLE = original_indexable
        portal.PORTAL_BASE_URL = original_portal_base
        portal.PUBLIC_BASE_URL = original_public_base
        portal.PUBLIC_HOSTS = original_public_hosts
        portal.DATENSCHUTZ_RECHTLICH_FREIGEGEBEN = original_datenschutz_freigabe
    print_checks(public_checks)

    all_checks = (checks, form_checks, category_checks, public_checks)
    return 0 if all(all(group.values()) for group in all_checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())

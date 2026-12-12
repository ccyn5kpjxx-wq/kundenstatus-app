"""Regressionen für den Tagesplan. Nur synthetische Aufträge, kein Netz oder Echtbestand."""
from datetime import date, timedelta
import unittest

from smoke_test import portal


HEUTE = date(2026, 12, 14)
GESTERN = HEUTE - timedelta(days=1)
MORGEN = HEUTE + timedelta(days=1)


def auftrag(nummer, status=2, **felder):
    return {
        "id": nummer,
        "status": status,
        "annahme_datum_obj": None,
        "start_datum_obj": None,
        "fertig_datum_obj": None,
        "abholtermin_obj": None,
        "annahme_uhrzeit": "",
        "start_uhrzeit": "",
        "fertig_uhrzeit": "",
        "abhol_uhrzeit": "",
        **felder,
    }


def plan(*auftraege, fertig=(), ueberfaellig=()):
    cockpit = {"heute_fertig": list(fertig), "ueberfaellig": list(ueberfaellig)}
    return portal.cockpit_tagesplan(list(auftraege), cockpit, HEUTE)


def zeilen(eintraege):
    return [(e["auftrag"]["id"], e["art"], e["zeit"]) for e in eintraege]


class CockpitTagesplanTests(unittest.TestCase):
    def test_heute_faellig_bleibt_sichtbar_bis_zur_fertigmeldung(self):
        golf = auftrag(803, 3, fertig_datum_obj=HEUTE, fertig_uhrzeit="13:45")
        tag = plan(golf)
        self.assertEqual(zeilen(tag["offen"]), [(803, "fertig", "13:45")])
        self.assertEqual(tag["erledigt"], [])
        self.assertIs(tag["offen"][0]["auftrag"], golf)
        self.assertIs(tag["fokus"]["auftrag"], golf)

    def test_mehrere_phasen_eines_auftrags_nach_status_trennen(self):
        phasen = ["annahme", "start", "fertig", "rueckgabe"]
        for status, erledigt in ((1, 0), (2, 0), (3, 2), (4, 3), (5, 4)):
            with self.subTest(status=status):
                wagen = auftrag(808, status, annahme_datum_obj=HEUTE, start_datum_obj=HEUTE,
                                fertig_datum_obj=HEUTE, abholtermin_obj=HEUTE)
                tag = plan(wagen)
                self.assertEqual([e["art"] for e in tag["erledigt"]], phasen[:erledigt])
                self.assertEqual([e["art"] for e in tag["offen"]], phasen[erledigt:])
                if status == 5:
                    self.assertIsNone(tag["fokus"])

    def test_zeit_dann_phase_dann_id_und_ohne_uhrzeit_zuletzt(self):
        tag = plan(
            auftrag(101, annahme_datum_obj=HEUTE),
            auftrag(102, 4, abholtermin_obj=HEUTE, abhol_uhrzeit="10:00"),
            auftrag(103, 3, fertig_datum_obj=HEUTE, fertig_uhrzeit="10:00"),
            auftrag(104, start_datum_obj=HEUTE, start_uhrzeit="10:00"),
            auftrag(106, annahme_datum_obj=HEUTE, annahme_uhrzeit="10:00"),
            auftrag(105, annahme_datum_obj=HEUTE, annahme_uhrzeit="10:00"),
            auftrag(107, 4, abholtermin_obj=HEUTE, abhol_uhrzeit="07:30"),
        )
        self.assertEqual(zeilen(tag["offen"]), [
            (107, "rueckgabe", "07:30"), (105, "annahme", "10:00"),
            (106, "annahme", "10:00"), (104, "start", "10:00"),
            (103, "fertig", "10:00"), (102, "rueckgabe", "10:00"),
            (101, "annahme", ""),
        ])
        self.assertEqual(tag["fokus"], tag["offen"][0])

    def test_heutige_fertigmeldungen_auch_ausser_plan_und_nur_einmal(self):
        spaet = auftrag(301, 4, fertig_datum_obj=GESTERN, fertig_uhrzeit="14:15")
        planmaessig = auftrag(302, 4, fertig_datum_obj=HEUTE)
        vorzeitig = auftrag(303, 4, fertig_datum_obj=MORGEN)
        tag = plan(spaet, planmaessig, vorzeitig, fertig=[vorzeitig, spaet, planmaessig])
        self.assertCountEqual(
            [(e["auftrag"]["id"], e["art"]) for e in tag["erledigt"]],
            [(301, "fertig"), (302, "fertig"), (303, "fertig")],
        )
        self.assertEqual(tag["offen"], [])
        self.assertTrue(all(not e["zeit"] for e in tag["erledigt"]))
        self.assertIsNone(tag["fokus"])

    def test_aelteste_ueberfaellige_fertigstellung_kommt_vor_heutigen_terminen(self):
        gestern = auftrag(201, 3, fertig_datum_obj=GESTERN, fertig_uhrzeit="08:00")
        aelter = auftrag(202, 3, fertig_datum_obj=GESTERN - timedelta(days=2),
                         fertig_uhrzeit="16:00")
        morgens = auftrag(203, annahme_datum_obj=HEUTE, annahme_uhrzeit="07:00")
        tag = plan(morgens, gestern, aelter, ueberfaellig=[gestern, aelter])
        self.assertIs(tag["fokus"]["auftrag"], aelter)
        self.assertEqual(tag["fokus"]["art"], "fertig")

    def test_archiv_und_fremde_plantage_erscheinen_nicht(self):
        tag = plan(
            auftrag(401, 2, annahme_datum_obj=HEUTE, archiviert=True),
            auftrag(402, 2, annahme_datum_obj=GESTERN, start_datum_obj=MORGEN),
            auftrag(403, 4, fertig_datum_obj=GESTERN, abholtermin_obj=MORGEN),
        )
        self.assertEqual(tag["offen"], [])
        self.assertEqual(tag["erledigt"], [])
        self.assertIsNone(tag["fokus"])


if __name__ == "__main__":
    unittest.main()

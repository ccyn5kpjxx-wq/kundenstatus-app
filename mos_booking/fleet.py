"""Public model names and inventory identity shared by booking and handoff."""
import re
import unicodedata


LISTINGS = {
    "kona": "Hyundai KONA N Line X",
    "i10": "Hyundai i10",
    "doblo-xl": "Fiat Doblò XL",
    "ducato": "Fiat Ducato Kastenwagen",
    "eduard-4020": "Eduard 4020 GD Anhänger · 3.000 kg",
}
REQUIRED_MODELS = {"kona", "i10"}
TRAILER_SLUG = 'eduard-4020'
TRAILER_KIND = 'trailer'


def is_trailer_quote(quote):
    return (isinstance(quote,dict) and quote.get('slug')==TRAILER_SLUG
            and quote.get('vehicle_kind')==TRAILER_KIND
            and quote.get('mileage_policy')=='not_applicable')


def validate_vehicle_policy(quote):
    if not isinstance(quote,dict):raise ValueError('Fahrzeugart und Kilometerregel müssen geprüft werden.')
    marked=(quote.get('slug')==TRAILER_SLUG or 'vehicle_kind' in quote or 'mileage_policy' in quote)
    if marked and (not is_trailer_quote(quote) or quote.get('included_km') is not None
                   or quote.get('extra_km_cents') is not None):
        raise ValueError('Die Anhängerbuchung benötigt Fahrzeugart, zugehöriges Modell und die ausdrückliche Regel ohne Kilometerabrechnung.')
    return True


def listing_kind(slug):
    if slug not in LISTINGS:raise ValueError('Unbekanntes Mietfahrzeug.')
    return TRAILER_KIND if slug==TRAILER_SLUG else 'car'


def valid_booking_fleet(fleet):
    """Keep mandatory models and accept only distinct, explicitly configured inventory IDs."""
    if not isinstance(fleet, dict) or not REQUIRED_MODELS <= fleet.keys() <= LISTINGS.keys():
        return False
    ids = [vehicle.get("id") if isinstance(vehicle, dict) else None for vehicle in fleet.values()]
    return all(type(vid) is int and vid > 0 for vid in ids) and len(set(ids)) == len(ids)


def is_doblo_xl(name):
    if not isinstance(name, str):
        return False
    normalized = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode().casefold()
    return bool(re.search(r"\bfiat doblo\b.*\b(?:xl|maxi)\b", normalized))


def matches_listing_model(slug, name):
    if slug == TRAILER_SLUG:
        if not isinstance(name,str):return False
        normalized=unicodedata.normalize('NFKD',name).encode('ascii','ignore').decode().casefold()
        return bool(re.search(r'eduard[\s-]*4020[\s-]*gd',normalized)
                    and re.search(r'(?:\b3[ .]?000\s*(?:kg)?\b|\b3(?:[.,]0)?\s*t\b)',normalized))
    if slug == "doblo-xl":
        return is_doblo_xl(name)
    if slug == "ducato":
        return isinstance(name, str) and bool(re.search(r"\bfiat\s+ducato\b", name, re.IGNORECASE))
    return True


def public_vehicle_identifier(value):
    """Keep internal incoming-stock labels out of customer vehicle details."""
    identifier = (value or "").strip()
    return "" if identifier.upper().startswith("IN-ZULAUF-") else identifier

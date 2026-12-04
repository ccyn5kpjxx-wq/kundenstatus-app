"""Public model names and inventory identity shared by booking and handoff."""
import re
import unicodedata


LISTINGS = {
    "kona": "Hyundai KONA N Line X",
    "i10": "Hyundai i10",
    "doblo-xl": "Fiat Doblò XL",
    "ducato": "Fiat Ducato Kastenwagen",
}
REQUIRED_MODELS = {"kona", "i10"}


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
    if slug == "doblo-xl":
        return is_doblo_xl(name)
    if slug == "ducato":
        return isinstance(name, str) and bool(re.search(r"\bfiat\s+ducato\b", name, re.IGNORECASE))
    return True


def public_vehicle_identifier(value):
    """Keep internal incoming-stock labels out of customer vehicle details."""
    identifier = (value or "").strip()
    return "" if identifier.upper().startswith("IN-ZULAUF-") else identifier

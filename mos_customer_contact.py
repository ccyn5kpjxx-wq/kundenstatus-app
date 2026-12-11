"""Validate new public rental contacts without changing historical contracts."""

from datetime import date, datetime, timezone
import re
from zoneinfo import ZoneInfo


CONTACT_POLICY = 'phone_birthdate_v1'
BERLIN = ZoneInfo('Europe/Berlin')
MINIMUM_AGE = 21
MAXIMUM_PLAUSIBLE_AGE = 120


def _local_date(value):
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise ValueError('Der Abholtermin muss erneut geprüft werden.') from None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError('Der Abholtermin muss erneut geprüft werden.')
    return value.astimezone(BERLIN).date()


def age_on(birthday, day):
    """Feb 29 birthdays reach their next age on March 1 in non-leap years."""
    return day.year - birthday.year - ((day.month, day.day) < (birthday.month, birthday.day))


def latest_birthdate(start_slot):
    pickup = _local_date(start_slot)
    try:
        return pickup.replace(year=pickup.year - MINIMUM_AGE).isoformat()
    except ValueError:  # Feb 29 pickup, but the corresponding birth year is not leap.
        return pickup.replace(year=pickup.year - MINIMUM_AGE, day=28).isoformat()


def validate_customer_contact(telefon, geburtsdatum, start_slot, *, now=None):
    """Return normalized contacts, or fail before any hold/payment is created.

    The check confirms syntax and a plausible number, not telephone ownership.
    Callers verifying a signed snapshot pass its frozen signing time as ``now``.
    """
    if not isinstance(telefon, str):
        raise ValueError('Bitte eine erreichbare Telefonnummer angeben.')
    phone = ' '.join(telefon.strip().split())
    digits = ''.join(char for char in phone if '0' <= char <= '9')
    if (re.fullmatch(r'\+?[0-9() /.-]{7,40}', phone) is None
            or not 7 <= len(digits) <= 15 or len(set(digits)) < 2):
        raise ValueError('Bitte eine gültige Telefonnummer mit mindestens sieben Ziffern angeben.')
    if not isinstance(geburtsdatum, str) or re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', geburtsdatum) is None:
        raise ValueError('Bitte ein gültiges Geburtsdatum angeben.')
    try:
        birthday = date.fromisoformat(geburtsdatum)
    except ValueError:
        raise ValueError('Bitte ein gültiges Geburtsdatum angeben.') from None
    today = _local_date(now or datetime.now(timezone.utc))
    pickup = _local_date(start_slot)
    if birthday > today or age_on(birthday, today) > MAXIMUM_PLAUSIBLE_AGE:
        raise ValueError('Bitte ein plausibles Geburtsdatum angeben.')
    age = age_on(birthday, pickup)
    if age < MINIMUM_AGE:
        raise ValueError('Bei Mietbeginn musst du mindestens 21 Jahre alt sein.')
    if age > MAXIMUM_PLAUSIBLE_AGE:
        raise ValueError('Bitte ein plausibles Geburtsdatum angeben.')
    return {'telefon': phone, 'geburtsdatum': birthday.isoformat()}

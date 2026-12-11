"""Company details and current business address for new MOS documents.

Historical signed documents keep their stored, immutable bytes. Registered
seat, court and registration details remain separate from the workshop address.
"""

from werkstatt_kontakt import BUSINESS_ADDRESS as WORKSHOP_ADDRESS

LEGAL_NAME = 'Gärtner GmbH Karosserie + Lack'
BUSINESS_ADDRESS = WORKSHOP_ADDRESS + ', Deutschland'
LEGACY_BUSINESS_ADDRESS = 'Binauer Höhe 4, 74821 Mosbach, Deutschland'
REGISTERED_SEAT = 'Mosbach'
REGISTER_COURT = 'Amtsgericht Mannheim'
REGISTER_NUMBER = 'HRB 754425'
MANAGING_DIRECTOR = 'Christopher Gärtner'


def business_letter_details():
    return ('Sitz: ' + REGISTERED_SEAT + '\n'
            'Registergericht: ' + REGISTER_COURT + '\n'
            'Handelsregister: ' + REGISTER_NUMBER + '\n'
            'Geschäftsführer: ' + MANAGING_DIRECTOR)

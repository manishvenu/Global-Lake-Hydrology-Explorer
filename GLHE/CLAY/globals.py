config = {
    "DEBUG": False,
    "RUN_CLEANLY": False,
    "LAKE_NAME": None,
    "DIRECTORIES": {
        "LAKE_OUTPUT_FOLDER": r"LakeOutputDirectory",
        "UNIT_DEFINITION_FILE_PATH": "config/pint_unit_registry.txt",
        "LOGGING_DIRECTORY": "",
        "OUTPUT_DIRECTORY_SAVE_FILES": "",
        "OUTPUT_DIRECTORY": "",
        "TEMP_DIRECTORY": ".temp",
    },
}

SLC_MAPPING_REVERSE_NAMES = {"p": "precip", "e": "evap", "i": "inflow", "o": "outflow", "l": "water_level"}
SLC_MAPPING_REVERSE_UNITS = {
    "e": "mm/month",
    "i": "m^3/month",
    "p": "mm/month",
    "o": "m^3/month",
    "l": "m",
}
# Potential evapotranspiration (e.g. CRU TS "pet") keeps the "e" code but its
# product name ends with this, so its column reads "e.CRUTS-PET" and the water
# balance leaves it out of E (it is not actual evaporation).
POTENTIAL_ET_SUFFIX = "-PET"
SLC_MAPPING = {
    "e": "e",
    "pet": "e",
    "evap": "e",
    "evaow": "e",
    "p": "p",
    "tp": "p",
    "pre": "p",
    "precip": "p",
    "precipitation": "p",
    "r": "i",
    "runoff": "i",
    "inflow": "i",
    "outflow": "o",
    "l": "l",
    "wse": "l",
    "water_level": "l",
    "water_surface_elevation": "l",
    # Add more mappings as needed
}

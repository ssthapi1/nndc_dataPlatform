# =====================================================
# INFRASTRUCTURE LOCATIONS
# =====================================================


CATALOG_NAME = "rit_nndc-main"

LANDING_SCHEMA_NAME = "ingress-landing-zone"
LANDING_VOLUME_NAME = "ingress-data"

AUDIT_SCHEMA_NAME = "audit"
AUDIT_TABLE_NAME = "ingest_file_audit"

MASTER_SCHEMA_NAME = "master"
STAGING_SITE_SCHEMA_NAME = "staging_site"
STAGING_MASTER_SCHEMA_NAME = "staging_master"


# Base landing path:
# /Volumes/<catalog>/<schema>/<volume>/<SITE>/
LANDING_BASE_PATH = (
    f"/Volumes/{CATALOG_NAME}/"
    f"{LANDING_SCHEMA_NAME}/"
    f"{LANDING_VOLUME_NAME}"
)


# =====================================================
# FILE FORMAT
# =====================================================

# NNDC landing files are pipe-delimited text files.
FILE_DELIMITER = "|"

# Standard text qualifier
# Allows values like: "Major depression, recurrent"
FILE_QUOTECHAR = '"'

# Standard CSV-style escaping for embedded quotes.
# Example: "Patient said, ""hello"""
FILE_ESCAPECHAR = None

# Standard file encoding; Spark only accepts standard charset names
SPARK_FILE_ENCODING = "utf-8"

# Python open() can use utf-8-sig to safely handle Excel/Windows BOM
PYTHON_FILE_ENCODING = "utf-8-sig"

# Source files are expected to contain a header row.
FILE_HAS_HEADER=True



# =====================================================
# SITES
# =====================================================
sites =[
    "JHU"
    #,"site2"
]


# =====================================================
# FEEDS
# =====================================================

feed_config = {
    # Test table -- delete later
    "TEST_OPTIONAL": {
        "base_filename": "TEST_OPTIONAL",
        "required_in_batch": False,
        "required_headers": ["ORIGIN"],
        "preferred_headers": [],
        "optional_headers": [],
        "site_primary_key": ["ORIGIN"],
        "master_primary_key": ["ORIGIN"],
        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20}
        }
    },

    # Demographic
    "DEMOGRAPHIC": {

        "base_filename": "DEMOGRAPHIC",

        "required_in_batch": True,

        "required_headers": [
            "ORIGIN",
            "PATID",
            "BIRTH_DATE"
        ],

        "preferred_headers": [
            "SEX",
            "RACE",
            "HISPANIC",
            "RAW_SEX",
            "RAW_ETHNICITY",
            "RAW_RACE"
        ],

        "optional_headers": [
            "SEXUAL_ORIENTATION",
            "GENDER_IDENTITY",
            "BIOBANK_FLAG",
            "PAT_PREF_LANGUAGE_SPOKEN",
            "RAW_SEXUAL_ORIENTATION",
            "RAW_GENDER_IDENTITY",
            "RAW_PAT_PREF_LANGUAGE_SPOKEN"
        ],

        "site_primary_key": [
            "PATID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "PATID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "PATID": {"datatype": "string", "max_length": 50},
            "BIRTH_DATE": {"datatype": "date", "format": "yyyy-MM-dd"},

            "SEX": {"datatype": "string", "max_length": 2},
            "RACE": {"datatype": "string", "max_length": 2},
            "HISPANIC": {"datatype": "string", "max_length": 2},
            "RAW_SEX": {"datatype": "string", "max_length": 50},
            "RAW_ETHNICITY": {"datatype": "string", "max_length": 50},
            "RAW_RACE": {"datatype": "string", "max_length": 50},

            "SEXUAL_ORIENTATION": {"datatype": "string", "max_length": 2},
            "GENDER_IDENTITY": {"datatype": "string", "max_length": 2},
            "BIOBANK_FLAG": {"datatype": "string", "max_length": 1},
            "PAT_PREF_LANGUAGE_SPOKEN": {"datatype": "string", "max_length": 3},
            "RAW_SEXUAL_ORIENTATION": {"datatype": "string", "max_length": 50},
            "RAW_GENDER_IDENTITY": {"datatype": "string", "max_length": 50},
            "RAW_PAT_PREF_LANGUAGE_SPOKEN": {"datatype": "string", "max_length": 50}
        }
    },

    # Encounter
    "ENCOUNTER": {

        "base_filename": "ENCOUNTER",

        "required_in_batch": True,

        "required_headers": [
            "ORIGIN",
            "ENCOUNTERID",
            "PATID",
            "ADMIT_DATE",
            "ENC_TYPE"
        ],

        "preferred_headers": [
            "DISCHARGE_DATE",
            "PROVIDERID",
            "FACILITYID",
            "RAW_ENC_TYPE"
        ],

        "optional_headers": [
            "DISCHARGE_DISPOSITION",
            "DISCHARGE_STATUS",
            "DRG",
            "DRG_TYPE",
            "ADMITTING_SOURCE",
            "PAYER_TYPE_PRIMARY",
            "PAYER_TYPE_SECONDARY",
            "FACILITY_TYPE",
            "RAW_SITEID",
            "RAW_DISCHARGE_DISPOSITION",
            "RAW_DISCHARGE_STATUS",
            "RAW_DRG_TYPE",
            "RAW_ADMITTING_SOURCE",
            "RAW_FACILITY_TYPE",
            "RAW_PAYER_TYPE_PRIMARY",
            "RAW_PAYER_NAME_PRIMARY",
            "RAW_PAYER_ID_PRIMARY",
            "RAW_PAYER_TYPE_SECONDARY",
            "RAW_PAYER_NAME_SECONDARY",
            "RAW_PAYER_ID_SECONDARY"
        ],

        "site_primary_key": [
            "ENCOUNTERID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "ENCOUNTERID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "ENCOUNTERID": {"datatype": "string", "max_length": 50},
            "PATID": {"datatype": "string", "max_length": 50},
            "ADMIT_DATE": {"datatype": "date", "format": "yyyy-MM-dd"},
            "DISCHARGE_DATE": {"datatype": "date", "format": "yyyy-MM-dd"},
            "PROVIDERID": {"datatype": "string", "max_length": 50},
            "ENC_TYPE": {"datatype": "string", "max_length": 2},
            "FACILITYID": {"datatype": "string", "max_length": 50},
            "DISCHARGE_DISPOSITION": {"datatype": "string", "max_length": 2},
            "DISCHARGE_STATUS": {"datatype": "string", "max_length": 2},
            "DRG": {"datatype": "string", "max_length": 3},
            "DRG_TYPE": {"datatype": "string", "max_length": 2},
            "ADMITTING_SOURCE": {"datatype": "string", "max_length": 2},
            "PAYER_TYPE_PRIMARY": {"datatype": "string", "max_length": 50},
            "PAYER_TYPE_SECONDARY": {"datatype": "string", "max_length": 50},
            "FACILITY_TYPE": {"datatype": "string", "max_length": 100},
            "RAW_SITEID": {"datatype": "string", "max_length": 50},
            "RAW_ENC_TYPE": {"datatype": "string", "max_length": 50},
            "RAW_DISCHARGE_DISPOSITION": {"datatype": "string", "max_length": 50},
            "RAW_DISCHARGE_STATUS": {"datatype": "string", "max_length": 50},
            "RAW_DRG_TYPE": {"datatype": "string", "max_length": 50},
            "RAW_ADMITTING_SOURCE": {"datatype": "string", "max_length": 50},
            "RAW_FACILITY_TYPE": {"datatype": "string", "max_length": 100},
            "RAW_PAYER_TYPE_PRIMARY": {"datatype": "string", "max_length": 50},
            "RAW_PAYER_NAME_PRIMARY": {"datatype": "string", "max_length": 50},
            "RAW_PAYER_ID_PRIMARY": {"datatype": "string", "max_length": 50},
            "RAW_PAYER_TYPE_SECONDARY": {"datatype": "string", "max_length": 50},
            "RAW_PAYER_NAME_SECONDARY": {"datatype": "string", "max_length": 50},
            "RAW_PAYER_ID_SECONDARY": {"datatype": "string", "max_length": 50}
        }
    },
    
    # Transfer
    "TRANSFER": {

        "base_filename": "TRANSFER",

        "required_in_batch": True,

        "required_headers": [
            "ORIGIN",
            "TRANSID",
            "BEGINDT",
            "ENDDT"
        ],

        "preferred_headers": [
            "SHIFTED_BEGINDT",
            "SHIFTED_ENDDT"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "TRANSID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "TRANSID"
        ],

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "TRANSID": {
                "datatype": "integer"
            },

            "RAW_BEGINDT": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RAW_ENDDT": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "SHIFTED_BEGINDT": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "SHIFTED_ENDDT": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            }
        },
        "expected_row_count": 1
    }, # end of TRANSFER

    # Diagnosis
    "DIAGNOSIS": {

        "base_filename": "DIAGNOSIS",

        "required_in_batch": True,

        "required_headers": [
            "ORIGIN",
            "DIAGNOSISID",
            "PATID",
            "ENCOUNTERID",
            "ADMIT_DATE",
            "DX",
            "DX_TYPE",
            "DX_SOURCE"
        ],

        "preferred_headers": [
            "ENC_TYPE",
            "PROVIDERID",
            "DX_DATE",
            "DX_ORIGIN",
            "PDX",
            "RAW_DX",
            "RAW_DX_TYPE",
            "RAW_PDX"
        ],

        "optional_headers": [
            "DX_POA",
            "RAW_DX_SOURCE",
            "RAW_DX_POA"
        ],

        "site_primary_key": [
            "DIAGNOSISID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "DIAGNOSISID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "DIAGNOSISID": {"datatype": "string", "max_length": 50},
            "PATID": {"datatype": "string", "max_length": 50},
            "ENCOUNTERID": {"datatype": "string", "max_length": 50},
            "ENC_TYPE": {"datatype": "string", "max_length": 2},
            "ADMIT_DATE": {"datatype": "date", "format": "yyyy-MM-dd"},
            "PROVIDERID": {"datatype": "string", "max_length": 50},
            "DX": {"datatype": "string", "max_length": 50},
            "DX_TYPE": {"datatype": "string", "max_length": 2},
            "DX_DATE": {"datatype": "date", "format": "yyyy-MM-dd"},
            "DX_SOURCE": {"datatype": "string", "max_length": 2},
            "DX_ORIGIN": {"datatype": "string", "max_length": 2},
            "PDX": {"datatype": "string", "max_length": 2},
            "DX_POA": {"datatype": "string", "max_length": 2},
            "RAW_DX": {"datatype": "string", "max_length": 50},
            "RAW_DX_TYPE": {"datatype": "string", "max_length": 50},
            "RAW_DX_SOURCE": {"datatype": "string", "max_length": 50},
            "RAW_PDX": {"datatype": "string", "max_length": 50},
            "RAW_DX_POA": {"datatype": "string", "max_length": 50}
        },

        "destination_generated_columns": {
            "DIAGNOSISID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },
    },

    # Provider
    "PROVIDER": {
        "base_filename": "PROVIDER",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "PROVIDERID"
        ],

        "preferred_headers": [
            "PROVIDER_SEX",
            "PROVIDER_SPECIALTY_PRIMARY",
            "RAW_PROVIDER_SPECIALTY_PRIMARY"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "PROVIDERID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "PROVIDERID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "PROVIDERID": {"datatype": "string", "max_length": 50},
            "PROVIDER_SEX": {"datatype": "string", "max_length": 2},
            "PROVIDER_SPECIALTY_PRIMARY": {"datatype": "string", "max_length": 10},
            "RAW_PROVIDER_SPECIALTY_PRIMARY": {"datatype": "string", "max_length": 50}
        }

    }, # End of Provider

    # PHQ9
    "PHQ9": {

        "base_filename": "PHQ9",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "PATID",
            "MEASUREID",
            "CREATEDT"
        ],

        "preferred_headers": [
            "PHQ9Q1",
            "PHQ9Q2",
            "PHQ9Q3",
            "PHQ9Q4",
            "PHQ9Q5",
            "PHQ9Q6",
            "PHQ9Q7",
            "PHQ9Q8",
            "PHQ9Q9",
            "PHQ9Q10",
            "PHQ9SCORE",
            "ISCOMPLETE",
            "ENCOUNTERID"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "MEASUREID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "MEASUREID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "PATID": {"datatype": "string", "max_length": 50},
            "MEASUREID": {"datatype": "integer", "max_length": 10},
            "CREATEDT": {"datatype": "date", "format": "yyyy-MM-dd"},
            "PHQ9Q1": {"datatype": "string", "max_length": 1},
            "PHQ9Q2": {"datatype": "string", "max_length": 1},
            "PHQ9Q3": {"datatype": "string", "max_length": 1},
            "PHQ9Q4": {"datatype": "string", "max_length": 1},
            "PHQ9Q5": {"datatype": "string", "max_length": 1},
            "PHQ9Q6": {"datatype": "string", "max_length": 1},
            "PHQ9Q7": {"datatype": "string", "max_length": 1},
            "PHQ9Q8": {"datatype": "string", "max_length": 1},
            "PHQ9Q9": {"datatype": "string", "max_length": 1},
            "PHQ9Q10": {"datatype": "string", "max_length": 1},
            "PHQ9SCORE": {"datatype": "integer", "max_length": 10},
            "ISCOMPLETE": {"datatype": "integer", "max_length": 1},
            "ENCOUNTERID": {"datatype": "string", "max_length": 50}
        },

        "destination_generated_columns": {
            "MEASUREID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        }

    },

    # GAD7
    "GAD7": {

        "base_filename": "GAD7",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "PATID",
            "MEASUREID",
            "CREATEDT"
        ],

        "preferred_headers": [
            "GAD7Q1",
            "GAD7Q2",
            "GAD7Q3",
            "GAD7Q4",
            "GAD7Q5",
            "GAD7Q6",
            "GAD7Q7",
            "GAD7Q8",
            "GAD7SCORE",
            "ISCOMPLETE",
            "ENCOUNTERID"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "MEASUREID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "MEASUREID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "PATID": {"datatype": "string", "max_length": 50},
            "MEASUREID": {"datatype": "integer", "max_length": 10},
            "CREATEDT": {"datatype": "date", "format": "yyyy-MM-dd"},
            "GAD7Q1": {"datatype": "string", "max_length": 1},
            "GAD7Q2": {"datatype": "string", "max_length": 1},
            "GAD7Q3": {"datatype": "string", "max_length": 1},
            "GAD7Q4": {"datatype": "string", "max_length": 1},
            "GAD7Q5": {"datatype": "string", "max_length": 1},
            "GAD7Q6": {"datatype": "string", "max_length": 1},
            "GAD7Q7": {"datatype": "string", "max_length": 1},
            "GAD7Q8": {"datatype": "string", "max_length": 1},
            "GAD7SCORE": {"datatype": "integer", "max_length": 10},
            "ISCOMPLETE": {"datatype": "integer", "max_length": 1},
            "ENCOUNTERID": {"datatype": "string", "max_length": 50}
        },

        "destination_generated_columns": {
            "MEASUREID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        }

    },

    # CSSRS
    "CSSRS": {

        "base_filename": "CSSRS",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "PATID",
            "MEASUREID",
            "CREATEDT"
        ],

        "preferred_headers": [
            "CSSRSQ1",
            "CSSRSQ2",
            "CSSRSQ3",
            "CSSRSQ4",
            "CSSRSQ5",
            "CSSRSQ6",
            "CSSRSQ6A",
            "CSSRSQ6B",
            "CSSRSQ7",
            "CSSRSQ7A",
            "CSSRSQ7B",
            "CSSRSSCORE",
            "BASELINE"
        ],

        "optional_headers": [
            "ISCOMPLETE",
            "ENCOUNTERID"
        ],

        "site_primary_key": [
            "MEASUREID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "MEASUREID"
        ],

        "columns": {
            "ORIGIN": {"datatype": "string", "max_length": 20},
            "PATID": {"datatype": "string", "max_length": 50},
            "MEASUREID": {"datatype": "integer", "max_length": 10},
            "CREATEDT": {"datatype": "date", "format": "yyyy-MM-dd"},

            "CSSRSQ1": {"datatype": "string", "max_length": 3},
            "CSSRSQ2": {"datatype": "string", "max_length": 3},
            "CSSRSQ3": {"datatype": "string", "max_length": 3},
            "CSSRSQ4": {"datatype": "string", "max_length": 3},
            "CSSRSQ5": {"datatype": "string", "max_length": 3},
            "CSSRSQ6": {"datatype": "string", "max_length": 3},
            "CSSRSQ6A": {"datatype": "integer", "max_length": 10},
            "CSSRSQ6B": {"datatype": "string", "max_length": 3},
            "CSSRSQ7": {"datatype": "string", "max_length": 3},
            "CSSRSQ7A": {"datatype": "integer", "max_length": 10},
            "CSSRSQ7B": {"datatype": "string", "max_length": 3},

            "CSSRSSCORE": {"datatype": "integer", "max_length": 2},
            "BASELINE": {"datatype": "integer", "max_length": 1},
            "ISCOMPLETE": {"datatype": "string", "max_length": 1},
            "ENCOUNTERID": {"datatype": "string", "max_length": 50}
        },

        "destination_generated_columns": {
            "MEASUREID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        }

    }, # End of CSSRS

    # Procedures
    "PROCEDURES": {

        "base_filename": "PROCEDURES",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "PROCEDURESID",
            "PATID",
            "ENCOUNTERID",
            "ENC_TYPE",
            "ADMIT_DATE",
            "PX",
            "PX_TYPE"
        ],

        "preferred_headers": [
            "PROVIDERID",
            "PX_DATE",
            "PX_SOURCE",
            "RAW_PX",
            "RAW_PX_TYPE"
        ],

        "optional_headers": [
            "PPX",
            "RAW_PPX"
        ],

        "site_primary_key": [
            "PROCEDURESID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "PROCEDURESID"
        ],

        "destination_generated_columns": {
            "PROCEDURESID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "columns": {
            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "PROCEDURESID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENC_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "ADMIT_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "PROVIDERID": {
                "datatype": "string",
                "max_length": 50
            },

            "PX_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "PX": {
                "datatype": "string",
                "max_length": 50
            },

            "PX_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "PX_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "PPX": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_PX": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_PX_TYPE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_PPX": {
                "datatype": "string",
                "max_length": 50
            }
        }
    }, # End of Procedures

    # Condition
    "CONDITION": {
        "base_filename": "CONDITION",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "CONDITIONID",
            "PATID",
            "ENCOUNTERID",
            "REPORT_DATE",
            "CONDITION",
            "CONDITION_TYPE"
        ],

        "preferred_headers": [
            "RESOLVE_DATE",
            "ONSET_DATE",
            "CONDITION_STATUS",
            "CONDITION_SOURCE",
            "RAW_CONDITION_STATUS",
            "RAW_CONDITION",
            "RAW_CONDITION_TYPE",
            "RAW_CONDITION_SOURCE"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "CONDITIONID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "CONDITIONID"
        ],

        "destination_generated_columns": {
            "CONDITIONID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "columns": {
            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "CONDITIONID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "REPORT_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RESOLVE_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "ONSET_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "CONDITION_STATUS": {
                "datatype": "string",
                "max_length": 2
            },

            "CONDITION": {
                "datatype": "string",
                "max_length": 50
            },

            "CONDITION_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "CONDITION_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_CONDITION_STATUS": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION_TYPE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION_SOURCE": {
                "datatype": "string",
                "max_length": 50
            }
        }
    }, # End of Condition

    # Condition
    "CONDITION": {

        "base_filename": "CONDITION",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "CONDITIONID",
            "PATID",
            "CONDITION",
            "CONDITION_TYPE"
        ],

        "required_header_groups": [
            [
                "ENCOUNTERID",
                "REPORT_DATE"
            ]
        ],

        "preferred_headers": [
            "RESOLVE_DATE",
            "ONSET_DATE",
            "CONDITION_STATUS",
            "CONDITION_SOURCE",
            "RAW_CONDITION_STATUS",
            "RAW_CONDITION",
            "RAW_CONDITION_TYPE",
            "RAW_CONDITION_SOURCE"
        ],

        "optional_headers": [],

        "site_primary_key": [
            "CONDITIONID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "CONDITIONID"
        ],

        "destination_generated_columns": {
            "CONDITIONID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "CONDITIONID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "REPORT_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RESOLVE_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "ONSET_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "CONDITION_STATUS": {
                "datatype": "string",
                "max_length": 2
            },

            "CONDITION": {
                "datatype": "string",
                "max_length": 50
            },

            "CONDITION_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "CONDITION_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_CONDITION_STATUS": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION_TYPE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_CONDITION_SOURCE": {
                "datatype": "string",
                "max_length": 50
            }

        }

    }, # End of Condition

    # Vital
    "VITAL": {

        "base_filename": "VITAL",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "VITALID",
            "PATID"
        ],
        
        "required_header_groups": [
            [
                "ENCOUNTERID",
                "MEASURE_DATE"
            ],
            [
                "HT",
                "WT",
                "DIASTOLIC",
                "SYSTOLIC",
                "ORIGINAL_BMI"
            ]
        ],

        "preferred_headers": [
            "VITAL_SOURCE",
            "RAW_DIASTOLIC",
            "RAW_SYSTOLIC"
        ],

        "optional_headers": [
            "MEASURE_TIME",
            "BP_POSITION",
            "SMOKING",
            "TOBACCO",
            "TOBACCO_TYPE",
            "RAW_BP_POSITION",
            "RAW_SMOKING",
            "RAW_TOBACCO",
            "RAW_TOBACCO_TYPE"
        ],

        "site_primary_key": [
            "VITALID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "VITALID"
        ],

        "destination_generated_columns": {
            "VITALID": {
                "datatype": "BIGINT",
                "generation": "identity",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "VITALID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "MEASURE_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "MEASURE_TIME": {
                "datatype": "string",
                "max_length": 23,
                "format": "HH:mm:ss"
            },

            "VITAL_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "HT": {
                "datatype": "double",
                "precision": 4,
                "scale": 2
            },

            "WT": {
                "datatype": "double",
                "precision": 5,
                "scale": 2
            },

            "DIASTOLIC": {
                "datatype": "integer",
                "max_length": 3
            },

            "SYSTOLIC": {
                "datatype": "integer",
                "max_length": 3
            },

            "ORIGINAL_BMI": {
                "datatype": "double",
                "precision": 5,
                "scale": 2
            },

            "BP_POSITION": {
                "datatype": "string",
                "max_length": 2
            },

            "SMOKING": {
                "datatype": "string",
                "max_length": 2
            },

            "TOBACCO": {
                "datatype": "string",
                "max_length": 2
            },

            "TOBACCO_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_DIASTOLIC": {
                "datatype": "double",
                "precision": 18,
                "scale": 0
            },

            "RAW_SYSTOLIC": {
                "datatype": "double",
                "precision": 18,
                "scale": 0
            },

            "RAW_BP_POSITION": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_SMOKING": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_TOBACCO": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_TOBACCO_TYPE": {
                "datatype": "string",
                "max_length": 50
            }

        }

    },

    # Prescribing
    "PRESCRIBING": {

        "base_filename": "PRESCRIBING",

        "required_in_batch": False,

        "site_primary_key": [
            "PRESCRIBINGID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "PRESCRIBINGID"
        ],

        "destination_generated_columns": {
            "PRESCRIBINGID": {
                "generation": "identity",
                "datatype": "bigint",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "required_headers": [
            "ORIGIN",
            "PATID",
            "ENCOUNTERID",
            "PRESCRIBINGID",
            "RAW_RX_MED_NAME"
        ],

        "preferred_headers": [
            "RX_PROVIDERID",
            "RX_ORDER_DATE",
            "RX_START_DATE",
            "RX_END_DATE",
            "RX_DOSE_ORDERED",
            "RX_DOSE_ORDERED_UNIT",
            "RX_QUANTITY",
            "RX_DOSE_FORM",
            "RX_REFILLS",
            "RX_DAYS_SUPPLY",
            "RX_FREQUENCY",
            "RX_PRN_FLAG",
            "RX_ROUTE",
            "RXNORM_CUI",
            "RX_SOURCE",
            "RAW_RX_FREQUENCY",
            "RAW_RXNORM_CUI",
            "RAW_RX_QUANTITY",
            "RAW_RX_DOSE_ORDERED",
            "RAW_RX_DOSE_ORDERED_UNIT",
            "RAW_RX_ROUTE",
            "RAW_RX_REFILLS"
        ],

        "optional_headers": [
            "RX_BASIS",
            "RX_DISPENSE_AS_WRITTEN",
        ],

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "PRESCRIBINGID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_PROVIDERID": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_ORDER_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RX_START_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RX_END_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "RX_DOSE_ORDERED": {
                "datatype": "double"
            },

            "RX_DOSE_ORDERED_UNIT": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_QUANTITY": {
                "datatype": "double"
            },

            "RX_DOSE_FORM": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_REFILLS": {
                "datatype": "double"
            },

            "RX_DAYS_SUPPLY": {
                "datatype": "double"
            },

            "RX_FREQUENCY": {
                "datatype": "string",
                "max_length": 2
            },

            "RX_PRN_FLAG": {
                "datatype": "string",
                "max_length": 1
            },

            "RX_ROUTE": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_BASIS": {
                "datatype": "string",
                "max_length": 2
            },

            "RXNORM_CUI": {
                "datatype": "string",
                "max_length": 50
            },

            "RX_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "RX_DISPENSE_AS_WRITTEN": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_MED_NAME": {
                "datatype": "string",
                "max_length": 200
            },

            "RAW_RX_FREQUENCY": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RXNORM_CUI": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_QUANTITY": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_NDC": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_DOSE_ORDERED": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_DOSE_ORDERED_UNIT": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_ROUTE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_RX_REFILLS": {
                "datatype": "string",
                "max_length": 50
            }
        }
    },

    # MED_ADMIN
    "MED_ADMIN": {
        "base_filename": "MED_ADMIN",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "MEDADMINID",
            "PATID",
            "ENCOUNTERID",
            "RAW_MEDADMIN_MED_NAME"
        ],

        "preferred_headers": [
            "MEDADMIN_START_DATE",
            "MEDADMIN_STOP_DATE",
            "MEDADMIN_TYPE",
            "MEDADMIN_CODE",
            "MEDADMIN_DOSE_ADMIN",
            "MEDADMIN_DOSE_ADMIN_UNIT",
            "MEDADMIN_ROUTE",
            "MEDADMIN_SOURCE",
            "RAW_MEDADMIN_CODE",
            "RAW_MEDADMIN_DOSE_ADMIN",
            "RAW_MEDADMIN_DOSE_ADMIN_UNIT",
            "RAW_MEDADMIN_ROUTE"
        ],

        "optional_headers": [
            "PRESCRIBINGID",
            "MEDADMIN_PROVIDERID"
        ],

        "site_primary_key": [
            "MEDADMINID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "MEDADMINID"
        ],

        "destination_generated_columns": {
            "MEDADMINID": {
                "generation": "identity",
                "datatype": "bigint"
            }
        },

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "MEDADMINID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "PRESCRIBINGID": {
                "datatype": "string",
                "max_length": 50
            },

            "MEDADMIN_PROVIDERID": {
                "datatype": "string",
                "max_length": 50
            },

            "MEDADMIN_START_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "MEDADMIN_STOP_DATE": {
                "datatype": "date",
                "format": "yyyy-MM-dd"
            },

            "MEDADMIN_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "MEDADMIN_CODE": {
                "datatype": "string",
                "max_length": 50
            },

            "MEDADMIN_DOSE_ADMIN": {
                "datatype": "double"
            },

            "MEDADMIN_DOSE_ADMIN_UNIT": {
                "datatype": "string"
            },

            "MEDADMIN_ROUTE": {
                "datatype": "string"
            },

            "MEDADMIN_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_MEDADMIN_MED_NAME": {
                "datatype": "string",
                "max_length": 1000
            },

            "RAW_MEDADMIN_CODE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_MEDADMIN_DOSE_ADMIN": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_MEDADMIN_DOSE_ADMIN_UNIT": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_MEDADMIN_ROUTE": {
                "datatype": "string",
                "max_length": 50
            }
        }
    },

    # LAB_RESULTS_CM
    "LAB_RESULTS_CM": {

        "base_filename": "LAB_RESULTS_CM",

        "required_in_batch": False,

        "required_headers": [
            "ORIGIN",
            "LAB_RESULT_CM_ID",
            "PATID",
            "LAB_LOINC",
            "RESULT_LOC",
            "LAB_ORDER_DATE",
            "RESULT_DATE"
        ],

        "required_header_groups": [
            [
                "RESULT_QUAL",
                "RESULT_NUM"
            ]
        ],

        "preferred_headers": [
            "ENCOUNTERID",
            "SPECIMEN_SOURCE",
            "LAB_RESULT_SOURCE",
            "LAB_LOINC_SOURCE",
            "LAB_PX",
            "LAB_PX_TYPE",
            "RESULT_MODIFIER",
            "RESULT_UNIT",
            "NORM_RANGE_LOW",
            "NORM_MODIFIER_LOW",
            "NORM_RANGE_HIGH",
            "NORM_MODIFIER_HIGH",
            "RAW_UNIT",
            "SPECIMEN_DATE",
        ],

        "optional_headers": [
            "PRIORITY",
            "SPECIMEN_TIME",
            "RESULT_TIME",
            "RESULT_SNOMED",
            "ABN_IND"
        ],

        "site_primary_key": [
            "LAB_RESULT_CM_ID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "LAB_RESULT_CM_ID"
        ],

        "destination_generated_columns": {
            "LAB_RESULT_CM_ID": {
                "generation": "identity",
                "datatype": "bigint",
                "identity_mode": "always",
                "replace_uploaded_value": True
            }
        },

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "LAB_RESULT_CM_ID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "SPECIMEN_SOURCE": {
                "datatype": "string",
                "max_length": 256
            },

            "LAB_LOINC": {
                "datatype": "string",
                "max_length": 10
            },

            "LAB_RESULT_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "LAB_LOINC_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "PRIORITY": {
                "datatype": "string",
                "max_length": 2
            },

            "RESULT_LOC": {
                "datatype": "string",
                "max_length": 2
            },

            "LAB_PX": {
                "datatype": "string",
                "max_length": 50
            },

            "LAB_PX_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "LAB_ORDER_DATE": {
                "datatype": "date"
            },

            "SPECIMEN_DATE": {
                "datatype": "date"
            },

            "SPECIMEN_TIME": {
                "datatype": "string",
                "max_length": 23,
                "format": "HH:mm:ss"
            },

            "RESULT_DATE": {
                "datatype": "date"
            },

            "RESULT_TIME": {
                "datatype": "string",
                "max_length": 23,
                "format": "HH:mm:ss"
            },

            "RESULT_QUAL": {
                "datatype": "string",
                "max_length": 50
            },

            "RESULT_SNOMED": {
                "datatype": "string",
                "max_length": 18
            },

            "RESULT_NUM": {
                "datatype": "double"
            },

            "RESULT_MODIFIER": {
                "datatype": "string",
                "max_length": 2
            },

            "RESULT_UNIT": {
                "datatype": "string",
                "max_length": 50
            },

            "NORM_RANGE_LOW": {
                "datatype": "double"
            },

            "NORM_MODIFIER_LOW": {
                "datatype": "string",
                "max_length": 2
            },

            "NORM_RANGE_HIGH": {
                "datatype": "double"
            },

            "NORM_MODIFIER_HIGH": {
                "datatype": "string",
                "max_length": 2
            },

            "ABN_IND": {
                "datatype": "string",
                "max_length": 2
            }
        }
    },

    # OBS_CLIN
    "OBS_CLIN": {

        "base_filename": "OBS_CLIN",

        "required_headers": [
            "ORIGIN",
            "OBSCLINID",
            "PATID",
            "OBSCLIN_TYPE",
            "OBSCLIN_CODE",
            "RAW_OBSCLIN_NAME",
            
        ],

        "required_header_groups": [
            [
                "ENCOUNTERID",
                "OBSCLIN_START_DATE"
            ],
            [
                "OBSCLIN_RESULT_QUAL",
                "OBSCLIN_RESULT_TEXT",
                "OBSCLIN_RESULT_SNOMED",
                "OBSCLIN_RESULT_NUM"
            ]
        ],

        "preferred_headers": [
            "OBSCLIN_RESULT_UNIT",
            "OBSCLIN_SOURCE",
            "RAW_OBSCLIN_CODE",
            "RAW_OBSCLIN_TYPE",
            "RAW_OBSCLIN_UNIT",
            "RAW_OBSCLIN_RESULT"
        ],

        "optional_headers": [
            "OBSCLIN_PROVIDERID",
            "OBSCLIN_START_TIME",
            "OBSCLIN_STOP_DATE",
            "OBSCLIN_STOP_TIME",
            "OBSCLIN_RESULT_MODIFIER",
            "OBSCLIN_ABN_IND",
            "RAW_OBSCLIN_MODIFIER"
        ],

        "site_primary_key": [
            "OBSCLINID"
        ],

        "master_primary_key": [
            "ORIGIN",
            "OBSCLINID"
        ],

        "destination_generated_columns": {
            "OBSCLINID": {
                "generation": "identity",
                "datatype": "bigint"
            }
        },

        "columns": {

            "ORIGIN": {
                "datatype": "string",
                "max_length": 20
            },

            "OBSCLINID": {
                "datatype": "string",
                "max_length": 50
            },

            "PATID": {
                "datatype": "string",
                "max_length": 50
            },

            "ENCOUNTERID": {
                "datatype": "string",
                "max_length": 50
            },

            "OBSCLIN_PROVIDERID": {
                "datatype": "string",
                "max_length": 50
            },

            "OBSCLIN_START_DATE": {
                "datatype": "date"
            },

            "OBSCLIN_START_TIME": {
                "datatype": "string",
                "max_length": 23,
                "format": "HH:mm:ss"
            },

            "OBSCLIN_STOP_DATE": {
                "datatype": "date"
            },

            "OBSCLIN_STOP_TIME": {
                "datatype": "string",
                "max_length": 23,
                "format": "HH:mm:ss"
            },

            "OBSCLIN_TYPE": {
                "datatype": "string",
                "max_length": 2
            },

            "OBSCLIN_CODE": {
                "datatype": "string",
                "max_length": 50
            },

            "OBSCLIN_RESULT_QUAL": {
                "datatype": "string",
                "max_length": 50
            },

            "OBSCLIN_RESULT_TEXT": {
                "datatype": "string",
                "max_length": 256
            },

            "OBSCLIN_RESULT_SNOMED": {
                "datatype": "string",
                "max_length": 18
            },

            "OBSCLIN_RESULT_NUM": {
                "datatype": "double"
            },

            "OBSCLIN_RESULT_MODIFIER": {
                "datatype": "string",
                "max_length": 2
            },

            "OBSCLIN_RESULT_UNIT": {
                "datatype": "string",
                "max_length": 50
            },

            "OBSCLIN_SOURCE": {
                "datatype": "string",
                "max_length": 2
            },

            "OBSCLIN_ABN_IND": {
                "datatype": "string",
                "max_length": 2
            },

            "RAW_OBSCLIN_NAME": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_OBSCLIN_CODE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_OBSCLIN_TYPE": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_OBSCLIN_RESULT": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_OBSCLIN_MODIFIER": {
                "datatype": "string",
                "max_length": 50
            },

            "RAW_OBSCLIN_UNIT": {
                "datatype": "string",
                "max_length": 50
            }
        }
    },
  
} # End of feed_config


















site = "JHU"

landing_path = "/Volumes/rit_nndc-main/ingress-landing-zone/ingress-data/JHU/"

audit_table = "`rit_nndc-main`.`audit`.`ingest_file_audit`"















"""

feed_config = [
    {
        "feed": "encounters",
        "pattern": r"^ENCOUNTER.csv$",
        "expected_headers": [
            "origin","encounterid","patid",
            "admit_date","discharge_date",
            "enc_type","raw_enc_type"
        ]
    },
    {
        "feed": "patients",
        "pattern": r"^DEMOGRAPHIC.csv$",
        "expected_headers": [
            "origin","patid","createdt","birth_date",
            "sex","race","hispanic",
            "raw_sex","raw_race","raw_hispanic"
        ]
    }
]
"""
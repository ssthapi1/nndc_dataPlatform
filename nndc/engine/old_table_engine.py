# =====================================================
# NNDC DELTA TABLE ENGINE
# =====================================================

from nndc.config.feed_config import feed_config


# -----------------------------------------------------
# Configuration
# -----------------------------------------------------

REQUIRED_FEEDS = [
    feed_name
    for feed_name, cfg in feed_config.items()
    if cfg.get("required_in_batch", False)
]

TECHNICAL_COLUMNS = [
    ("_transferid", "BIGINT"),
    ("_source_file", "STRING"),
    ("_ingested_at", "TIMESTAMP"),
]

# -----------------------------------------------------
# Datatype mapping
# -----------------------------------------------------

def map_config_datatype_to_sql(config_datatype):
    """
    Convert a datatype from feed_config.py into a Databricks SQL datatype.
    """

    datatype_map = {
        "string": "STRING",
        "integer": "BIGINT",
        "date": "DATE",
    }

    normalized_datatype = config_datatype.lower().strip()

    if normalized_datatype not in datatype_map:
        raise ValueError(
            f"Unsupported configured datatype: {config_datatype}"
        )

    return datatype_map[normalized_datatype]


# -----------------------------------------------------
# DDL construction
# -----------------------------------------------------

def build_create_table_ddl(catalog_name, schema_name, feed_name):
    """
    Build CREATE TABLE SQL for one feed.

    The table contains every column defined under the feed's
    'columns' configuration, followed by the standard technical
    lineage columns.
    """

    if feed_name not in feed_config:
        raise KeyError(
            f"Feed '{feed_name}' was not found in feed_config."
        )

    cfg = feed_config[feed_name]
    configured_columns = cfg.get("columns", {})

    if not configured_columns:
        raise ValueError(
            f"Feed '{feed_name}' does not define any columns."
        )

    ddl_columns = []

    for column_name, column_rules in configured_columns.items():
        config_datatype = column_rules.get("datatype")

        if not config_datatype:
            raise ValueError(
                f"Column '{column_name}' in feed '{feed_name}' "
                f"does not define a datatype."
            )

        sql_datatype = map_config_datatype_to_sql(config_datatype)

        ddl_columns.append(
            f"`{column_name}` {sql_datatype}"
        )

    for column_name, sql_datatype in TECHNICAL_COLUMNS:
        ddl_columns.append(
            f"`{column_name}` {sql_datatype}"
        )

    formatted_columns = ",\n    ".join(ddl_columns)

    table_name = cfg["base_filename"].lower()

    ddl = f"""
CREATE TABLE IF NOT EXISTS
`{catalog_name}`.`{schema_name}`.`{table_name}`
(
    {formatted_columns}
)
USING DELTA
"""
    return ddl.strip()




# -----------------------------------------------------
# Table creation
# -----------------------------------------------------

def create_feed_table(
    spark,
    catalog_name,
    schema_name,
    feed_name,
    print_ddl=False,
):
    """
    Create one Delta table from feed_config.py.

    If the table already exists, CREATE TABLE IF NOT EXISTS
    leaves it unchanged.
    """


    ddl = build_create_table_ddl(
        catalog_name=catalog_name,
        schema_name=schema_name,
        feed_name=feed_name,
    )

    if print_ddl:
        print(f"\nDDL for {schema_name}.{feed_name}:")
        print(ddl)
        print()

    spark.sql(ddl)


def create_required_feed_tables(
    spark,
    catalog_name,
    schema_name,
    print_ddl=False,
):
    """
    Create all required NNDC feed tables in one schema.
    """

    for feed_name in REQUIRED_FEEDS:
        create_feed_table(
            spark=spark,
            catalog_name=catalog_name,
            schema_name=schema_name,
            feed_name=feed_name,
            print_ddl=print_ddl,
        )















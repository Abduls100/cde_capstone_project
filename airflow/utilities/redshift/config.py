"""Settings for loading the data lake into Redshift raw. Light: imported at parse time."""

import os

SCHEMA = "raw"
SQL_SCHEMA = f'"{SCHEMA}"'  # RAW is a reserved word in Redshift: always quote
LOG_TABLE = "_load_log"

# Read when the DAG file is parsed, so missing values must not raise here
REGION = os.getenv("REDSHIFT_REGION", "eu-central-1")
WORKGROUP = os.getenv("REDSHIFT_WORKGROUP", "cdebite-wg")
DATABASE = os.getenv("REDSHIFT_DATABASE", "cdebite")
SECRET_ARN = os.getenv("REDSHIFT_SECRET_ARN", "")

SUPABASE_TABLES = ("users", "restaurants", "orders", "order_items", "payments", "couriers")
# raw table name -> folder under raw/google_sheets/, only where they differ.
# sic: the source sheet title has a typo ("restuarant")
SHEET_FOLDERS = {"restaurant_commission_contracts": "restuarant_commission_contracts"}
SHEET_TABLES = (
    "marketing_campaigns_promos",
    "support_refunds_disputes",
    "courier_shifts_incentives",
    "restaurant_commission_contracts",
)
TELEMETRY_TABLES = ("app_events", "driver_gps_pings")


def table_specs():
    """mode=snapshot: reload the latest full copy. mode=files: append files not loaded yet."""
    specs = [
        {"table": t, "prefix": f"raw/supabase/{t}/", "mode": "snapshot"} for t in SUPABASE_TABLES
    ]
    specs += [
        {"table": t, "prefix": f"raw/google_sheets/{SHEET_FOLDERS.get(t, t)}/", "mode": "snapshot"}
        for t in SHEET_TABLES
    ]
    specs += [
        {"table": t, "prefix": f"raw/s3/cdebite/{t}/", "mode": "files"} for t in TELEMETRY_TABLES
    ]
    return specs


def settings():
    return {
        "bucket": os.environ["S3_BUCKET_NAME"],
        "region": REGION,
        "workgroup": WORKGROUP,
        "database": DATABASE,
        "secret_arn": os.environ["REDSHIFT_SECRET_ARN"],
        "copy_role_arn": os.environ["REDSHIFT_COPY_ROLE_ARN"],
    }

"""Settings for the S3 telemetry ingestion. Kept light: the DAG imports it at parse time."""

SOURCE_BUCKET = "cde-capstone-project"
SOURCE_PREFIXES = ["cdebite/app_events/", "cdebite/driver_gps_pings/"]
DEST_ROOT = "raw/s3/"

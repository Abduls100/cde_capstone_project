"""Airflow Assets shared by DAGs.

An Asset is a named piece of data. The ingestion DAG declares that it updates RAW_LAYER;
the Redshift DAG is scheduled on RAW_LAYER, so it starts only after ingestion succeeded.
Both DAGs import the same object, so the names always match.
"""

import os

from airflow.sdk import Asset

BUCKET = os.getenv("S3_BUCKET_NAME", "cdebite-data-lake")

RAW_LAYER = Asset(name="cdebite_raw_layer", uri=f"s3://{BUCKET}/raw/")

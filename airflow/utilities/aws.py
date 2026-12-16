"""AWS access through Airflow connections, shared by all ingestion modules."""

import json

SOURCE_CONN_ID = "aws_source"
DEST_CONN_ID = "aws_dest"

# Hooks are imported inside the functions so unit tests can run without Airflow.


def s3_client(conn_id):
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    return S3Hook(aws_conn_id=conn_id).get_conn()


def get_secret(conn_id, name):
    """Return a JSON parameter from SSM. Never log the result."""
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

    ssm = AwsBaseHook(aws_conn_id=conn_id, client_type="ssm").get_conn()
    response = ssm.get_parameter(Name=name, WithDecryption=True)
    return json.loads(response["Parameter"]["Value"])


def redshift_data_client(conn_id, region):
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

    hook = AwsBaseHook(aws_conn_id=conn_id, client_type="redshift-data", region_name=region)
    return hook.get_conn()

"""Run dbt from Airflow. dbt has its own virtualenv, so it cannot clash with Airflow."""

import json
import logging
import os
import subprocess

from utilities import aws

log = logging.getLogger(__name__)

DBT_BIN = os.getenv("DBT_BIN", "/opt/dbt-venv/bin/dbt")
PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/cdebite_dbt")


def admin_password(secret_arn, region):
    """Read the Redshift admin password at run time. It is never stored or logged."""
    from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook

    hook = AwsBaseHook(
        aws_conn_id=aws.DEST_CONN_ID, client_type="secretsmanager", region_name=region
    )
    secret = hook.get_conn().get_secret_value(SecretId=secret_arn)["SecretString"]
    return json.loads(secret)["password"]


def build_env(base, host, password, user="cdebite_admin"):
    env = dict(base)
    env.update(
        REDSHIFT_HOST=host,
        REDSHIFT_USER=user,
        REDSHIFT_PASSWORD=password,
        DBT_TARGET="redshift",
        DBT_PROFILES_DIR=PROJECT_DIR,
        DBT_TARGET_PATH="/tmp/dbt_target",  # keep build artefacts out of the mounted project
        DBT_LOG_PATH="/tmp/dbt_logs",
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
    )
    return env


def run(args, env, cwd=PROJECT_DIR, dbt_bin=DBT_BIN):
    """Stream dbt output to the task log; a non-zero exit (error or failed test) fails the task."""
    cmd = [dbt_bin, *args]
    log.info("Running: %s", " ".join(cmd))
    with subprocess.Popen(
        cmd, cwd=cwd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    ) as proc:
        for line in proc.stdout:
            log.info(line.rstrip())
    if proc.returncode:
        raise RuntimeError(f"dbt {' '.join(args)} exited with code {proc.returncode}")
    return proc.returncode


def run_build(args=("build",)):
    host = os.environ.get("REDSHIFT_HOST", "").strip()
    arn = os.environ.get("REDSHIFT_SECRET_ARN", "").strip()
    if not host or not arn:
        raise RuntimeError("REDSHIFT_HOST and REDSHIFT_SECRET_ARN must be set in the container")
    region = os.getenv("REDSHIFT_REGION", "eu-central-1")
    password = admin_password(arn, region)
    env = build_env(os.environ, host, password)
    return run(list(args), env)

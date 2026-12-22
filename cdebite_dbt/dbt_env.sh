#!/usr/bin/env bash
# usage: source ./dbt_env.sh   (needs a valid `aws login` session)
SECRET_ARN=$(aws redshift-serverless get-namespace --region eu-central-1 \
  --namespace-name cdebite --query namespace.adminPasswordSecretArn --output text) || return 1
export REDSHIFT_PASSWORD=$(aws secretsmanager get-secret-value --region eu-central-1 \
  --secret-id "$SECRET_ARN" --query SecretString --output text \
  | python3 -c "import sys,json;print(json.load(sys.stdin)['password'])") || return 1
export REDSHIFT_HOST=$(terraform -chdir=../infra/platform output -raw redshift_host) || return 1
export REDSHIFT_USER=cdebite_admin
[ -n "$REDSHIFT_PASSWORD" ] && [ -n "$REDSHIFT_HOST" ] && echo "dbt env ready"
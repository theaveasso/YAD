source "$repo_root/scripts/load-env.sh"

floci_url="http://localhost:4566"
unset AWS_PROFILE AWS_SESSION_TOKEN
export AWS_ACCESS_KEY_ID="$FLOCI_ACCESS_KEY_ID"
export AWS_SECRET_ACCESS_KEY="$FLOCI_SECRET_ACCESS_KEY"
export AWS_REGION="us-east-1"
export TF_VAR_aws_endpoint="$floci_url"
export TF_VAR_grafana_admin_password="$GRAFANA_ADMIN_PASSWORD"
export TF_VAR_snapshot_access_key_id="$FLOCI_ACCESS_KEY_ID"
export TF_VAR_snapshot_secret_access_key="$FLOCI_SECRET_ACCESS_KEY"
export TF_VAR_yad_internal_token="$YAD_INTERNAL_TOKEN"

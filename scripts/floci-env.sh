floci_url="http://localhost:4566"
export AWS_ACCESS_KEY_ID="floci-local"
export AWS_SECRET_ACCESS_KEY="floci-local"
export AWS_REGION="us-east-1"
unset AWS_PROFILE AWS_SESSION_TOKEN
export TF_VAR_aws_endpoint="$floci_url"

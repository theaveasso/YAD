env_file="$repo_root/.env"
if [ ! -f "$env_file" ]; then
  echo "missing $env_file: copy .env.example to .env and fill it in" >&2
  exit 1
fi

while IFS= read -r line || [ -n "$line" ]; do
  line="${line%$'\r'}"
  case "$line" in
    ""|\#*) continue ;;
  esac
  name="${line%%=*}"
  value="${line#*=}"
  if [[ ! "$name" =~ ^[A-Z_][A-Z0-9_]*$ ]] || [ "$name" = "$line" ]; then
    echo "$env_file: cannot read line: $line" >&2
    exit 1
  fi
  if [[ "$value" == \"*\" || "$value" == \'*\' ]]; then
    value="${value:1:${#value}-2}"
  fi
  export "$name=$value"
done < "$env_file"

for required in GRAFANA_ADMIN_PASSWORD FLOCI_ACCESS_KEY_ID FLOCI_SECRET_ACCESS_KEY YAD_INTERNAL_TOKEN; do
  if [ -z "${!required:-}" ]; then
    echo "$env_file: $required is empty" >&2
    exit 1
  fi
done

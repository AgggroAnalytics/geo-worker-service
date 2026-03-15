#!/usr/bin/env bash
# Создаёт Kubernetes Secret gee-credentials из JSON ключа сервисного аккаунта GEE.
#
# Использование:
#   ./scripts/create-gee-secret.sh /path/to/service-account-key.json
#   ./scripts/create-gee-secret.sh /path/to/key.json my-gcp-project
#
# Файл key.json не должен попадать в git (уже в .gitignore).

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
KEY_FILE="${1:?Укажите путь к JSON ключу сервисного аккаунта}"
GEE_PROJECT="${2:-}"

if [[ ! -f "$KEY_FILE" ]]; then
  echo "Файл не найден: $KEY_FILE" >&2
  exit 1
fi

SECRET_NAME="gee-credentials"
NAMESPACE="${NAMESPACE:-default}"

if kubectl get secret "$SECRET_NAME" -n "$NAMESPACE" &>/dev/null; then
  echo "Secret $SECRET_NAME уже существует. Обновление..."
  kubectl delete secret "$SECRET_NAME" -n "$NAMESPACE"
fi

if [[ -n "$GEE_PROJECT" ]]; then
  kubectl create secret generic "$SECRET_NAME" -n "$NAMESPACE" \
    --from-file=credentials.json="$KEY_FILE" \
    --from-literal=project="$GEE_PROJECT"
  echo "Secret $SECRET_NAME создан (credentials.json + project=$GEE_PROJECT)."
else
  kubectl create secret generic "$SECRET_NAME" -n "$NAMESPACE" \
    --from-file=credentials.json="$KEY_FILE"
  echo "Secret $SECRET_NAME создан (credentials.json). GEE_PROJECT можно добавить потом."
fi

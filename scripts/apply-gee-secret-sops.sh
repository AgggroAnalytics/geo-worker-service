#!/usr/bin/env bash
# Расшифровывает gee-credentials.secret.yaml через SOPS и применяет в кластер.
# Нужен приватный ключ age: SOPS_AGE_KEY_FILE или ~/.config/sops/age/keys.txt
#
# Использование:
#   ./scripts/apply-gee-secret-sops.sh
#   NAMESPACE=my-ns ./scripts/apply-gee-secret-sops.sh

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
SECRET_FILE="$REPO_ROOT/k8s/gee-credentials.secret.yaml"

if [[ ! -f "$SECRET_FILE" ]]; then
  echo "Файл не найден: $SECRET_FILE. Создайте: ./scripts/create-gee-secret-sops.sh /path/to/key.json [project]" >&2
  exit 0
fi

if ! command -v sops &>/dev/null; then
  echo "Нужен sops: https://github.com/getsops/sops" >&2
  exit 1
fi

sops -d "$SECRET_FILE" | kubectl apply -f -
echo "Secret gee-credentials применён."

#!/usr/bin/env bash
# Собирает K8s Secret из JSON ключа GEE и шифрует его через SOPS (age).
# Результат: k8s/gee-credentials.secret.yaml (зашифрованный, можно коммитить).
#
# Требуется: sops, age. Настройте .sops.yaml и подставьте age public key.
#
# Использование:
#   ./scripts/create-gee-secret-sops.sh /path/to/service-account-key.json
#   ./scripts/create-gee-secret-sops.sh /path/to/key.json my-gcp-project

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
KEY_FILE="${1:?Укажите путь к JSON ключу сервисного аккаунта}"
GEE_PROJECT="${2:-}"
SECRET_FILE="$REPO_ROOT/k8s/gee-credentials.secret.yaml"

if ! command -v sops &>/dev/null; then
  echo "Нужен sops: https://github.com/getsops/sops" >&2
  exit 1
fi

if [[ ! -f "$KEY_FILE" ]]; then
  echo "Файл не найден: $KEY_FILE" >&2
  exit 1
fi

NAMESPACE="${NAMESPACE:-default}"

# Извлечь project_id из JSON, если не передан
if [[ -z "$GEE_PROJECT" ]]; then
  GEE_PROJECT=$(python3 -c "import json,sys; print(json.load(sys.stdin).get('project_id',''))" < "$KEY_FILE")
fi

# Генерируем манифест в целевой файл (имя должно совпадать с path_regex в .sops.yaml: k8s/.*\.secret\.yaml$)
cat > "$SECRET_FILE" <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: gee-credentials
  namespace: $NAMESPACE
type: Opaque
stringData:
  credentials.json: |
$(sed 's/^/    /' "$KEY_FILE")
  project: "$GEE_PROJECT"
EOF

# Шифруем на месте; sops ищет .sops.yaml в каталогах выше файла, путь файла должен матчить path_regex
cd "$REPO_ROOT"
sops -e -i "k8s/gee-credentials.secret.yaml"

echo "Создан зашифрованный Secret: $SECRET_FILE"
echo "Применить в кластер: ./scripts/apply-gee-secret-sops.sh"
echo "Или: sops -d k8s/gee-credentials.secret.yaml | kubectl apply -f -"

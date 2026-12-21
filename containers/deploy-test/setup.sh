#!/usr/bin/env bash
set -euo pipefail

# One-time setup helper for a test deployment on a Linux host (e.g., Intel NUC).
# Usage:
#   ./setup.sh [SITE_URL] [HTTPS_PORT]
# Example:
#   ./setup.sh https://172.20.69.10:3148 3148

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../.." && pwd)"
cd "$SCRIPT_DIR"

IMAGE="${ELABFTW_IMAGE:-elabftw-custom:local}"
HTTPS_PORT="${2:-3148}"

if [ -n "${1:-}" ]; then
    SITE_URL="$1"
else
    DETECTED_IP="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
    if [ -z "$DETECTED_IP" ]; then
        DETECTED_IP="localhost"
    fi
    SITE_URL="https://${DETECTED_IP}:${HTTPS_PORT}"
fi

WORKER_UID="${WORKER_UID:-$(id -u)}"
WORKER_GID="${WORKER_GID:-$(id -g)}"

if [ "$WORKER_UID" -eq 0 ]; then
    echo "Error: do not run setup.sh as root — eLabFTW refuses to run as UID 0." >&2
    echo "Run as a normal user in the 'docker' group, or pass WORKER_UID=1000 WORKER_GID=1000." >&2
    exit 1
fi

echo "Creating persistent data directories under ${SCRIPT_DIR}/data/..."
mkdir -p data/cache data/uploads data/exports data/mysql
chmod 750 data/cache data/uploads data/exports

if [ -f .env ]; then
    echo ".env already exists — keeping existing secrets and configuration."
    echo "Edit ${SCRIPT_DIR}/.env directly if you want to change SITE_URL or credentials."
    exit 0
fi

if docker image inspect "$IMAGE" >/dev/null 2>&1; then
    echo "Using existing local image ${IMAGE}..."
else
    echo "Building ${IMAGE} locally (also used to generate a valid eLabFTW SECRET_KEY)..."
    docker build -t "$IMAGE" -f "${SCRIPT_DIR}/Dockerfile" "$REPO_ROOT"
fi

SECRET_KEY="$(docker run --rm --entrypoint /bin/sh "$IMAGE" -c "php -d memory_limit=16M -d open_basedir='' bin/init tools:genkey" | tr -d '\r\n')"
DB_PASSWORD="$(openssl rand -hex 20)"
MYSQL_ROOT_PASSWORD="$(openssl rand -hex 20)"

umask 077
cat > .env <<EOF
ELABFTW_IMAGE=${IMAGE}
SITE_URL=${SITE_URL}
HTTPS_PORT=${HTTPS_PORT}
WORKER_UID=${WORKER_UID}
WORKER_GID=${WORKER_GID}
TZ=${TZ:-Asia/Singapore}
SECRET_KEY=${SECRET_KEY}
DB_NAME=elabftw
DB_USER=elabftw
DB_PASSWORD=${DB_PASSWORD}
MYSQL_ROOT_PASSWORD=${MYSQL_ROOT_PASSWORD}
DISABLE_HTTPS=false
GENERATE_TLS_CERT=true
PHP_MAX_EXECUTION_TIME=180
MAX_PHP_MEMORY=2G
ELAB_AI_API_URL=
ELAB_AI_API_KEY=
ELAB_AI_MODEL=
ELAB_AI_SYSTEM_PROMPT=
EOF

echo ""
echo "Setup complete!"
echo "  SITE_URL: ${SITE_URL}"
echo "  Config:   ${SCRIPT_DIR}/.env (chmod 600)"
echo ""
echo "Next steps:"
echo "  docker compose up -d"
echo "  docker compose logs -f web"

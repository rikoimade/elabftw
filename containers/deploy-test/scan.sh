#!/usr/bin/env bash
# Self-contained pre-deploy / post-deploy security scanner for the custom eLabFTW fork.
# Requires only bash + docker (no host PHP, Node, or Trivy installation needed).
#
# Usage:
#   ./scan.sh [--container elabftw-test] [--image elabftw-custom:local] [--offline] [--fail-on high]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

CONTAINER=""
IMAGE=""
OFFLINE=0
FAIL_ON="none"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --container)
      CONTAINER="$2"
      shift 2
      ;;
    --image)
      IMAGE="$2"
      shift 2
      ;;
    --offline)
      OFFLINE=1
      shift
      ;;
    --fail-on)
      FAIL_ON="$2"
      shift 2
      ;;
    -h|--help)
      echo "Usage: $0 [--container <name>] [--image <image>] [--offline] [--fail-on none|critical|high|medium|low]"
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [[ -z "$CONTAINER" ]]; then
  if docker ps --format '{{.Names}}' | grep -qx 'elabftw-test'; then
    CONTAINER="elabftw-test"
  elif docker ps --format '{{.Names}}' | grep -qx 'elabftw'; then
    CONTAINER="elabftw"
  fi
fi

OVERALL_RC=0

echo "=========================================="
echo " eLabFTW Self Vulnerability Scanner"
echo "=========================================="

# 1. Git hygiene check (ensure secrets / .env / private keys are never tracked)
echo ""
echo "[1/4] Checking git tracked files for secrets or .env files..."
if command -v git >/dev/null 2>&1 && git -C "$REPO_ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  BAD_TRACKED="$(git -C "$REPO_ROOT" ls-files | grep -E '(^|/)\.env$|containers/deploy-test/(data|secrets)/|\.(key|pem|p12)$' | grep -vE '^(tests/|src/certs/)' || true)"
  if [[ -n "$BAD_TRACKED" ]]; then
    echo "  FAIL: Sensitive file(s) appear tracked in git:"
    printf '%s\n' "$BAD_TRACKED" | sed 's/^/    - /'
    OVERALL_RC=1
  else
    echo "  PASS: No .env, deploy data, or private key files tracked in git."
  fi
else
  echo "  SKIP: Not a git working tree."
fi

# 2. Static code & secret pattern scan inside container
echo ""
echo "[2/4] Running static code & secret scan..."
if [[ -n "$CONTAINER" ]]; then
  if ! docker exec "$CONTAINER" php /elabftw/src/tools/security-static-check.php; then
    OVERALL_RC=1
  fi
else
  echo "  SKIP: No running elabftw-test or elabftw container found."
fi

# 3. In-app security posture + Packagist/OSV dependency CVE scan
echo ""
echo "[3/4] Running in-app security posture & dependency CVE audit..."
if [[ -n "$CONTAINER" ]]; then
  AUDIT_ARGS=("--fail-on=${FAIL_ON}")
  if [[ "$OFFLINE" -eq 1 ]]; then
    AUDIT_ARGS+=("--offline")
  fi
  if ! docker exec "$CONTAINER" php /elabftw/bin/console security:audit "${AUDIT_ARGS[@]}"; then
    OVERALL_RC=1
  fi
else
  echo "  SKIP: No running elabftw-test or elabftw container found."
fi

# 4. Optional Docker image OS + package CVE scan via containerized Trivy
echo ""
echo "[4/4] Container image scan (Trivy)..."
if [[ -n "$IMAGE" ]]; then
  if [[ "$OFFLINE" -eq 1 ]]; then
    echo "  SKIP: Trivy image scan skipped in --offline mode."
  else
    echo "  Scanning image '${IMAGE}' with aquasec/trivy:latest (HIGH,CRITICAL, fixed-only)..."
    TRIVY_EXIT=0
    if [[ "$FAIL_ON" == "critical" || "$FAIL_ON" == "high" ]]; then
      TRIVY_EXIT=1
    fi
    if ! docker run --rm \
      -v /var/run/docker.sock:/var/run/docker.sock \
      aquasec/trivy:latest image \
      --severity HIGH,CRITICAL \
      --ignore-unfixed \
      --exit-code "$TRIVY_EXIT" \
      "$IMAGE"; then
      OVERALL_RC=1
    fi
  fi
else
  echo "  SKIP: Pass --image elabftw-custom:local to scan OS + app layers with Trivy."
fi

echo ""
if [[ "$OVERALL_RC" -eq 0 ]]; then
  echo "Scan completed cleanly."
else
  echo "Scan completed with findings exceeding policy." >&2
fi
exit "$OVERALL_RC"

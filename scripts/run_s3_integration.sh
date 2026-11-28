#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROVIDER="${REFLAKE_IT_PROVIDER:-ministack}"
if [[ "${1:-}" == "--provider" && -n "${2:-}" ]]; then
    PROVIDER="$2"
    shift 2
fi

HOST="${REFLAKE_MINISTACK_HOST:-127.0.0.1}"
MANAGE_CONTAINER="${REFLAKE_MINISTACK_MANAGE_CONTAINER:-auto}"
BUCKET="${REFLAKE_MINISTACK_BUCKET:-reflake-it}"

container_started=0
container_name="reflake-${PROVIDER}-${USER:-user}-$$"

cleanup() {
    if [[ "$container_started" -eq 1 ]]; then
        docker rm -f "$container_name" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

ensure_docker() {
    if ! command -v docker >/dev/null 2>&1; then
        echo "docker is required to start ${PROVIDER} locally" >&2
        return 1
    fi
    if ! docker info >/dev/null 2>&1; then
        echo "docker daemon is not running; start Docker/Colima and rerun." >&2
        return 1
    fi
}

case "$PROVIDER" in
    ministack)
        IMAGE="${REFLAKE_MINISTACK_IMAGE:-nahuelnucera/ministack}"
        PORT="${REFLAKE_MINISTACK_PORT:-4566}"
        DEFAULT_ENDPOINT="http://${HOST}:${PORT}"
        export REFLAKE_MINISTACK_ENDPOINT="${REFLAKE_MINISTACK_ENDPOINT:-$DEFAULT_ENDPOINT}"
        export AWS_ACCESS_KEY_ID="${REFLAKE_MINISTACK_ACCESS_KEY:-test}"
        export AWS_SECRET_ACCESS_KEY="${REFLAKE_MINISTACK_SECRET_KEY:-test}"
        export AWS_DEFAULT_REGION="${REFLAKE_MINISTACK_REGION:-us-east-1}"
        HEALTH_URL="${REFLAKE_MINISTACK_ENDPOINT%/}/_ministack/health"

        if ! curl -fsS "$HEALTH_URL" >/dev/null 2>&1 && [[ "$MANAGE_CONTAINER" != "0" ]]; then
            ensure_docker
            docker run -d --rm -p "${PORT}:4566" --name "$container_name" "$IMAGE" >/dev/null
            container_started=1
        fi
        for _ in $(seq 1 30); do
            curl -fsS "$HEALTH_URL" >/dev/null 2>&1 && break
            sleep 1
        done
        curl -fsS "$HEALTH_URL" >/dev/null
        curl -fsS -X POST "${REFLAKE_MINISTACK_ENDPOINT%/}/_ministack/reset" >/dev/null 2>&1 || true

        # Create the integration bucket if absent.
        curl -fsS -X PUT "${REFLAKE_MINISTACK_ENDPOINT%/}/${BUCKET}" >/dev/null 2>&1 || true
        ;;

    minio)
        IMAGE="${REFLAKE_MINIO_IMAGE:-quay.io/minio/minio:latest}"
        PORT="${REFLAKE_MINIO_PORT:-9000}"
        export REFLAKE_IT_ENDPOINT="${REFLAKE_IT_ENDPOINT:-http://${HOST}:${PORT}}"
        export REFLAKE_IT_URI="s3://${BUCKET}/ci"
        export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-minioadmin}"
        export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-minioadmin}"
        export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
        export AWS_ENDPOINT_URL="${REFLAKE_IT_ENDPOINT}"
        HEALTH_URL="${REFLAKE_IT_ENDPOINT%/}/minio/health/live"

        if ! curl -fsS "$HEALTH_URL" >/dev/null 2>&1 && [[ "$MANAGE_CONTAINER" != "0" ]]; then
            ensure_docker
            docker run -d --rm -p "${PORT}:9000" \
                -e MINIO_ROOT_USER="${AWS_ACCESS_KEY_ID}" \
                -e MINIO_ROOT_PASSWORD="${AWS_SECRET_ACCESS_KEY}" \
                --name "$container_name" "$IMAGE" server /data >/dev/null
            container_started=1
        fi
        for _ in $(seq 1 30); do
            curl -fsS "$HEALTH_URL" >/dev/null 2>&1 && break
            sleep 1
        done
        curl -fsS "$HEALTH_URL" >/dev/null

        # Bootstrap bucket via Python stdlib SigV4-free MinIO mc inside container.
        if [[ "$container_started" -eq 1 ]]; then
            docker exec "$container_name" mkdir -p "/data/${BUCKET}"
        fi
        ;;

    *)
        echo "Unsupported provider: $PROVIDER (expected 'ministack' or 'minio')" >&2
        exit 1
        ;;
esac

cd "$ROOT_DIR"
uv run pytest tests/test_s3_integration.py -v -s -m integration "$@"

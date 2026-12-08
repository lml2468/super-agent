#!/usr/bin/env bash
set -euo pipefail

if [[ $# -eq 0 ]]; then
  printf 'Usage: %s <command> [arguments...]\n' "$0" >&2
  exit 2
fi

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
instance="super-agent-test-$(node -p 'require("node:crypto").randomBytes(8).toString("hex")')"
export SUPER_AGENT_MYSQL_ROOT_PASSWORD="$(node -p 'require("node:crypto").randomBytes(24).toString("hex")')"
export SUPER_AGENT_MYSQL_PASSWORD="$(node -p 'require("node:crypto").randomBytes(24).toString("hex")')"
export SUPER_AGENT_MYSQL_PORT=0

docker_cmd=(docker)
if [[ -n "${SUPER_AGENT_TEST_DOCKER_HOST:-}" ]]; then
  docker_cmd+=(--host "$SUPER_AGENT_TEST_DOCKER_HOST")
fi
if ! "${docker_cmd[@]}" compose version >/dev/null 2>&1; then
  printf 'Docker with the Compose v2 plugin is required.\n' >&2
  exit 1
fi
compose=("${docker_cmd[@]}" compose --project-name "$instance" -f "$root/deploy/compose.dev.yml")

cleanup() {
  local result=$?
  trap - EXIT
  if (( result != 0 )); then
    "${compose[@]}" logs --tail=60 mysql >&2 || true
  fi
  if ! "${compose[@]}" down --volumes --remove-orphans >&2 && (( result == 0 )); then
    result=1
  fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"${compose[@]}" up --detach --wait --wait-timeout 90 mysql
address=$("${compose[@]}" port mysql 3306)
if [[ ! "$address" =~ ^127\.0\.0\.1:[1-9][0-9]*$ ]]; then
  printf 'Expected a loopback MySQL address, got %s\n' "$address" >&2
  exit 1
fi

export SUPER_AGENT_TEST_DATABASE_URL="mysql://super_agent:${SUPER_AGENT_MYSQL_PASSWORD}@${address}/super_agent"
cd -- "$root"
"$@"

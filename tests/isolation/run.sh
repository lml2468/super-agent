#!/usr/bin/env bash
set -euo pipefail

root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
instance="super-agent-isolation-$$"
docker_args=()
if [[ -n "${SUPER_AGENT_TEST_DOCKER_HOST:-}" ]]; then
  docker_args=(--host "$SUPER_AGENT_TEST_DOCKER_HOST")
fi
docker_cmd=(docker "${docker_args[@]}")
compose=("${docker_cmd[@]}" compose --project-name "$instance" -f "$root/deploy/compose.isolation.yml")
trap '"${compose[@]}" --profile probe down --volumes --remove-orphans' EXIT
"${compose[@]}" build control
"${compose[@]}" up --detach --no-build --wait credential control provider
provider_id="$("${compose[@]}" ps -q provider)"
address="$("${docker_cmd[@]}" inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$provider_id")"
"${compose[@]}" run --rm --no-deps --env "SUPER_AGENT_TEST_PROVIDER_IP=$address" connector
"${compose[@]}" run --rm --no-deps executor

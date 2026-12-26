#!/usr/bin/env bash
# Runs on the cloud machine at every boot: fetch the wanted version, build if it changed, start.
set -euo pipefail
cd "$(dirname "$0")/.."
source /etc/fraud.env   # SITE and VERSION, written by azure.sh
export SITE
git fetch -q --tags origin '+refs/heads/*:refs/remotes/origin/*'
git checkout -q --force --detach "$(git rev-parse -q --verify "origin/$VERSION^{commit}" || git rev-parse "$VERSION^{commit}")"
docker compose -f deploy/compose.yml -f deploy/compose.public.yml up -d --build --remove-orphans
docker image prune -f >/dev/null

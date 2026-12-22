#!/usr/bin/env bash
# Update both clubs' admin apps to the tested code (branch `stable`): build the image
# once, then replace the containers one after the other. If Essen's does not get
# healthy, Oberhausen's keeps running as it was.
set -euo pipefail

CODE="${CODE_DIR:-/root/sgw-admin}"
CLUB="${CLUB_DIR:-/root/wsgo-admin}"

start() {
    if ! docker compose -f "$CODE/admin/$1" up -d --no-build --force-recreate --wait --wait-timeout 120; then
        echo "update: $2 is not healthy. Look: docker logs --tail 50 $2" >&2
        echo "update: Back: docker tag sgw-admin:previous sgw-admin:latest &&" \
             "docker compose -f $CODE/admin/$1 up -d --no-build --force-recreate" >&2
        exit 1
    fi
}

# A function, so bash has read all of it before git replaces this file.
main() {
    git -C "$CODE" fetch -q origin stable
    git -C "$CODE" checkout -q -B stable --track origin/stable
    git -C "$CLUB" pull -q --ff-only
    # Only a healthy image is worth going back to: a second try must not overwrite it.
    good="$(docker inspect -f '{{if eq .State.Health.Status "healthy"}}{{.Image}}{{end}}' sgw-admin || true)"
    if [ -n "$good" ]; then
        docker tag "$good" sgw-admin:previous
    fi
    docker compose -f "$CODE/admin/compose.yml" build -q
    start compose.yml sgw-admin
    start compose.wsgo.yml wsgo-admin
    echo "Updated both apps to $(git -C "$CODE" rev-parse --short HEAD)"
    exit
}
main

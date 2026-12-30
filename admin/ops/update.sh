#!/usr/bin/env bash
# update.sh <commit>: update both clubs' admin apps to this approved commit: build the image
# once, then replace the containers one after the other. If Essen's does not get
# healthy, Oberhausen's keeps running as it was.
#
# Parts of the code run as root here, and the apps' GitHub token can write to the whole
# repository. So a branch name is no approval; without a commit this only lists what is new.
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
    commit="${1:-}"
    git -C "$CODE" fetch -q origin +refs/heads/stable:refs/remotes/origin/stable
    tested="$(git -C "$CODE" rev-parse refs/remotes/origin/stable)"
    if [[ ! "$commit" =~ ^[0-9a-f]{40}$ ]]; then
        code=(. ':!*.ics' ':!custom_events.json')
        if git -C "$CODE" diff --quiet HEAD "$tested" -- "${code[@]}"; then
            echo "update: nothing new on stable since the checked-out version."
            exit 1
        fi
        # Anyone who can push writes names, subjects and code: cat -v shows control characters
        # instead of obeying them. The log leaves out what a merge changed, the stat does not.
        git -C "$CODE" --no-pager log --format='%h %an: %s' "HEAD..$tested" -- "${code[@]}" | cat -v
        git -C "$CODE" --no-pager diff --stat=100 HEAD "$tested" -- "${code[@]}" | cat -v
        echo "update: nothing installed. Read the changes, then approve exactly this commit:"
        echo "  git -C $CODE diff HEAD $tested | cat -v | less"
        echo "  update.sh $tested"
        exit 1
    fi
    if ! git -C "$CODE" merge-base --is-ancestor "$commit" "$tested"; then
        echo "update: $commit is not on the branch stable." >&2
        exit 1
    fi
    if ! git -C "$CODE" merge-base --is-ancestor HEAD "$commit"; then
        echo "update: note: $commit does not contain the version before, this goes back." >&2
    fi
    git -C "$CODE" checkout -q -B stable "$commit"
    git -C "$CLUB" pull -q --ff-only
    if ! grep -qsF "club-calendar.yml@$commit" "$CLUB/.github/workflows/update-calendar.yml"; then
        echo "update: Oberhausen's calendar is not pinned to this commit, see its update-calendar.yml." >&2
    fi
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
main "$@"

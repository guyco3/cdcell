#!/usr/bin/env bash
# Run cargo in a container (the host has no C toolchain): celld's Rust
# version plus clippy/rustfmt (scripts/rust-dev.Dockerfile, built on first
# use). Works from any checkout or worktree: the repo's parent directory is
# mounted at /work and cargo runs in /work/<repo dir name>, so an optional
# local [patch] in .cargo/config.toml pointing at ../celld still resolves.
# The target dir lives in a per-checkout volume (cdcell-target-<dir name>)
# so worktrees don't invalidate each other's builds; the cargo registry and
# git caches are shared. Usage: scripts/cargo.sh test --workspace
# RUST_NET=cdcell-e2e_fleet joins the e2e network (to run against the stack).
set -euo pipefail
SCRIPTS="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$SCRIPTS/.." && pwd)"
PARENT="$(dirname "$REPO")"
NAME="$(basename "$REPO")"
IMAGE="${RUST_IMAGE:-cdcell/rust-dev:1.98.1-lld}"
if [ -z "${RUST_IMAGE:-}" ] && ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  docker build -q -t "$IMAGE" -f "$SCRIPTS/rust-dev.Dockerfile" "$SCRIPTS" >/dev/null
fi
# CDCELL_IT_* (integration test settings) are passed through.
IT_ENV=()
while IFS='=' read -r k _; do
  case "$k" in CDCELL_IT_*) IT_ENV+=(-e "$k") ;; esac
done < <(env)
exec docker run --rm -i ${IT_ENV[@]+"${IT_ENV[@]}"} \
  -v "$PARENT:/work" -w "/work/$NAME" \
  -v cdcell-cargo-registry:/usr/local/cargo/registry \
  -v cdcell-cargo-git:/usr/local/cargo/git \
  -v "cdcell-target-$NAME:/work/$NAME/target" \
  -e CARGO_TERM_COLOR=never ${CDCELL_TEST_LOG:+-e CDCELL_TEST_LOG="$CDCELL_TEST_LOG"} \
  ${RUST_NET:+--network "$RUST_NET"} \
  "$IMAGE" cargo "$@"

#!/bin/sh
# Rebuilds design-4c84c47.tar.gz, the data barrel_design wrote at commit
# 4c84c47, which barrel_design_upgrade_SUITE opens with the current code.
# Needs OTP 29. Reuses the repository's _build/design when present.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$here" rev-parse --show-toplevel)
work=$(mktemp -d)
cleanup() { git -C "$repo" worktree remove --force "$work/src" 2>/dev/null || true; rm -rf "$work"; }
trap cleanup EXIT
git -C "$repo" worktree add --detach "$work/src" 4c84c47
if [ -d "$repo/_build/design" ]; then
  mkdir -p "$work/src/_build" && cp -R "$repo/_build/design" "$work/src/_build/"
fi
(cd "$work/src" && rebar3 as design compile)
mkdir -p "$work/data"
erlc -o "$work" "$here/make_4c84c47.erl"
ERL_LIBS="$work/src/_build/design/lib" erl -noshell -pa "$work" -run make_4c84c47 run \
  "$work/data" "$work/src/apps/barrel_design/test/guests/open_by_customer.wasm"
find "$work/data" -name 'LOG*' -type f -delete
tar -C "$work/data" -czf "$here/design-4c84c47.tar.gz" .
echo "wrote $here/design-4c84c47.tar.gz"

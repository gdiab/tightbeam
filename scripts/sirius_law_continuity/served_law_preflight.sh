#!/bin/sh
# Sirius law continuity install preflight: does the candidate build keep the
# installed identity unchanged and serve exactly the running build's law?
#
# usage: served_law_preflight.sh --live-tree DIR --candidate-tree DIR \
#          --identity DIR --state-db FILE --out DIR
#
#   --live-tree       source tree of the running build (e.g. 3f36485d), deps
#                     fetched; `MIX_ENV=test mix run` compiles it if needed
#   --candidate-tree  source tree of the build to install, same requirement
#   --identity        installed identity git repository; read only (copied)
#   --state-db        a stopped or frozen copy of the installed state.db; read
#                     only (opened with immutable=1)
#   --out             new or empty directory for every output and scratch copy
#
# Reads the installed rail-scope-v1-identity-deferred report and the active
# sessions' archetypes from --state-db, boots each build's identity and law
# steps on its own copy of --identity with an in-memory database, and compares
# them with served_law_diff.py. Writes OUT/running.json, OUT/candidate.json,
# OUT/ambiguous-rails.txt and OUT/ambiguous-archetypes.txt (inputs for
# cutover_row_check.sh). Needs mix, git, sqlite3 and python3 on PATH.
#
# Exit status: 0 the candidate passes; 1 a difference or an identity write;
# 2 bad input or a failed run.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
live_tree= candidate_tree= identity= state_db= out=
usage() { sed -n '2,24p' "$0" >&2; exit 2; }
while [ $# -gt 0 ]; do
  case "$1" in
    --live-tree) live_tree=$2; shift 2 ;;
    --candidate-tree) candidate_tree=$2; shift 2 ;;
    --identity) identity=$2; shift 2 ;;
    --state-db) state_db=$2; shift 2 ;;
    --out) out=$2; shift 2 ;;
    *) usage ;;
  esac
done
[ -n "$live_tree" ] && [ -n "$candidate_tree" ] && [ -n "$identity" ] && [ -n "$state_db" ] && [ -n "$out" ] || usage
for tree in "$live_tree" "$candidate_tree"; do
  [ -f "$tree/mix.exs" ] || { echo "not a build tree: $tree" >&2; exit 2; }
done
[ -d "$identity/.git" ] || { echo "not an identity git repository: $identity" >&2; exit 2; }
[ -r "$state_db" ] || { echo "cannot read $state_db" >&2; exit 2; }
if [ -e "$out" ] && [ -n "$(ls -A "$out")" ]; then echo "--out must be new or empty: $out" >&2; exit 2; fi
mkdir -p "$out"
out=$(cd "$out" && pwd)
identity=$(cd "$identity" && pwd)

db_uri="file:$(cd "$(dirname "$state_db")" && pwd)/$(basename "$state_db")?mode=ro&immutable=1"
deferral_where="migrationId='rail-scope-v1-identity-deferred'"
[ "$(sqlite3 -readonly "$db_uri" "SELECT COUNT(*) FROM rail_scope_migrations WHERE $deferral_where")" = 1 ] ||
  { echo "state.db holds no rail-scope-v1-identity-deferred report" >&2; exit 2; }
sqlite3 -readonly "$db_uri" "SELECT reportJson FROM rail_scope_migrations WHERE $deferral_where" \
  >"$out/deferral.json"
sqlite3 -readonly "$db_uri" \
  "SELECT DISTINCT archetype FROM sessions WHERE state='active' ORDER BY 1" >"$out/roles.txt"

# Scratch HOME and base dir, port 0, no inherited Tightbeam or release identity.
orig_home=$HOME
for name in $(env | sed -n 's/^\(\(TIGHTBEAM\|RELEASE\)_[A-Za-z0-9_]*\)=.*/\1/p'); do unset "$name"; done
export MIX_HOME="${MIX_HOME:-$orig_home/.mix}" HEX_HOME="${HEX_HOME:-$orig_home/.hex}"
export CARGO_HOME="${CARGO_HOME:-$orig_home/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$orig_home/.rustup}"
export MISE_DATA_DIR="${MISE_DATA_DIR:-$orig_home/.local/share/mise}"
export MISE_CONFIG_DIR="${MISE_CONFIG_DIR:-$orig_home/.config/mise}"
export MISE_CACHE_DIR="${MISE_CACHE_DIR:-$orig_home/.cache/mise}"
export MISE_STATE_DIR="${MISE_STATE_DIR:-$orig_home/.local/state/mise}"
export HOME="$out/home" LANG=C.UTF-8 LC_ALL=C.UTF-8 TIGHTBEAM_PORT=0
mkdir -p "$HOME"

probe() { # label tree
  base="$out/$1-base"
  mkdir -p "$base/identity"
  cp -a "$identity/." "$base/identity"
  (cd "$2" && TIGHTBEAM_BASE_DIR="$base" BASE="$base" DEFERRAL="$out/deferral.json" \
    ROLES="$out/roles.txt" OUT="$out/$1.json" MIX_ENV=test \
    mix run --no-start "$here/served_law_probe.exs") >"$out/$1.log" 2>&1 ||
    { echo "$1 probe failed; see $out/$1.log" >&2; exit 2; }
}
probe running "$live_tree"
probe candidate "$candidate_tree"

status=0
python3 -I "$here/served_law_diff.py" "$out/running.json" "$out/candidate.json" "$out" || status=$?
[ "$status" -le 1 ] || exit 2
exit "$status"

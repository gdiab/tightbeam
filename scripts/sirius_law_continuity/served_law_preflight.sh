#!/bin/sh
# Sirius law continuity install preflight: does the candidate build keep the
# installed identity unchanged, replay the installed rows without a refusal,
# and serve exactly the running build's law?
#
# usage: served_law_preflight.sh --live-tree DIR --candidate-tree DIR \
#          --identity DIR --state-db FILE --out DIR
#
#   --live-tree       source tree of the running build (e.g. 3f36485d), deps
#                     fetched; `MIX_ENV=test mix run` compiles it in place
#                     (_build, priv) if needed
#   --candidate-tree  source tree of the build to install, same requirement
#   --identity        installed identity git repository; read only (copied);
#                     refused if it contains a symbolic link
#   --state-db        a single-file copy of the installed state.db (sqlite3
#                     .backup or VACUUM INTO), or the file of a stopped
#                     gateway; refused while FILE-wal or FILE-journal holds
#                     data, which the read-only open (mode=ro&immutable=1)
#                     would not see
#   --out             new or empty directory outside --identity, for every
#                     output and scratch copy
#
# Reads the installed rail-scope-v1-identity-deferred report and the active
# sessions' archetypes from --state-db. Boots each build on its own copy of
# --identity with an admitted scratch database: the candidate through its
# gateway boot step, Gateway.prepare_store_and_law!/2, which it must have; the
# candidate boots a second copy on the installed rows (the row replay).
# Compares the two with served_law_diff.py. Writes OUT/running.json,
# OUT/candidate.json and, for cutover_row_check.sh, OUT/ambiguous-rails.txt,
# OUT/ambiguous-archetypes.txt and OUT/reaction-names.txt. Every other write
# (HOME, TMPDIR, XDG directories) stays under --out, except the build trees'
# compilation and the Mix and Hex caches. Needs mix, git, sqlite3, python3, GNU
# find and GNU realpath.
#
# Exit status: 0 the candidate passes; 1 a difference, an identity write or a
# row-replay refusal; 2 bad input or a failed run.
set -eu
verdict=
trap 'rc=$?; [ -n "$verdict" ] || [ "$rc" -eq 0 ] || [ "$rc" -eq 2 ] || exit 2' EXIT

here=$(cd "$(dirname "$0")" && pwd)
live_tree= candidate_tree= identity= state_db= out=
usage() { sed -n '2,36p' "$0" >&2; exit 2; }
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
identity=$(realpath -e "$identity") && state_db=$(realpath -e "$state_db") && out=$(realpath -m "$out") ||
  { echo "cannot resolve the input paths" >&2; exit 2; }
[ -d "$identity/.git" ] || { echo "not an identity git repository: $identity" >&2; exit 2; }
[ -z "$(find "$identity" -mindepth 1 -type l -print -quit)" ] ||
  { echo "refusing an identity that contains a symbolic link: $identity" >&2; exit 2; }
[ -f "$state_db" ] && [ -r "$state_db" ] || { echo "cannot read $state_db" >&2; exit 2; }
for side in "$state_db-wal" "$state_db-journal"; do
  [ ! -s "$side" ] || { echo "refusing $state_db: $side holds data; give a single-file copy" >&2; exit 2; }
done
case "$out/" in "$identity/"*) echo "--out must be outside --identity" >&2; exit 2 ;; esac
if [ -e "$out" ] && [ -n "$(ls -A "$out")" ]; then echo "--out must be new or empty: $out" >&2; exit 2; fi
mkdir -p "$out"

# SQLite URI of an absolute path: %, ? and # are escaped so the path is literal.
db_uri="file:$(printf '%s' "$state_db" | sed -e 's/%/%25/g' -e 's/?/%3F/g' -e 's/#/%23/g')?mode=ro&immutable=1"
deferral_where="migrationId='rail-scope-v1-identity-deferred'"
[ "$(sqlite3 -init /dev/null -readonly "$db_uri" "SELECT COUNT(*) FROM rail_scope_migrations WHERE $deferral_where")" = 1 ] ||
  { echo "state.db holds no rail-scope-v1-identity-deferred report" >&2; exit 2; }
sqlite3 -init /dev/null -readonly "$db_uri" "SELECT reportJson FROM rail_scope_migrations WHERE $deferral_where" \
  >"$out/deferral.json"
sqlite3 -init /dev/null -readonly "$db_uri" \
  "SELECT DISTINCT archetype FROM sessions WHERE state='active' ORDER BY 1" >"$out/roles.txt"

# Scratch HOME and base dir, port 0; no inherited Tightbeam, release
# (scripts/production-identity-env) or Git repository settings, and no system
# or user Git configuration.
orig_home=$HOME
for name in $(env | sed -n 's/^\(\(TIGHTBEAM\|RELEASE\|GIT\)_[A-Za-z0-9_]*\)=.*/\1/p'); do unset "$name"; done
unset XDG_CONFIG_HOME XDG_CACHE_HOME XDG_DATA_HOME XDG_STATE_HOME ROOTDIR BINDIR
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
export MIX_HOME="${MIX_HOME:-$orig_home/.mix}" HEX_HOME="${HEX_HOME:-$orig_home/.hex}"
export CARGO_HOME="${CARGO_HOME:-$orig_home/.cargo}" RUSTUP_HOME="${RUSTUP_HOME:-$orig_home/.rustup}"
export MISE_DATA_DIR="${MISE_DATA_DIR:-$orig_home/.local/share/mise}"
export MISE_CONFIG_DIR="${MISE_CONFIG_DIR:-$orig_home/.config/mise}"
export MISE_CACHE_DIR="${MISE_CACHE_DIR:-$orig_home/.cache/mise}"
export MISE_STATE_DIR="${MISE_STATE_DIR:-$orig_home/.local/state/mise}"
export HOME="$out/home" TMPDIR="$out/tmp" LANG=C.UTF-8 LC_ALL=C.UTF-8 TIGHTBEAM_PORT=0
mkdir -p "$HOME" "$TMPDIR"

probe() { # label tree [rows-db-uri]
  base="$out/$1-base"
  mkdir -p "$base/identity"
  cp -a "$identity/." "$base/identity"
  (cd "$2" && TIGHTBEAM_BASE_DIR="$base" BASE="$base" DEFERRAL="$out/deferral.json" \
    ROLES="$out/roles.txt" OUT="$out/$1.json" ROWS_DB_URI="${3:-}" MIX_ENV=test \
    mix run --no-start "$here/served_law_probe.exs") >"$out/$1.log" 2>&1 ||
    { echo "$1 probe failed; see $out/$1.log" >&2; exit 2; }
}
probe running "$live_tree"
probe candidate "$candidate_tree" "$db_uri"

status=0
python3 -I "$here/served_law_diff.py" "$out/running.json" "$out/candidate.json" "$out" || status=$?
[ "$status" -le 1 ] || exit 2
verdict=$status
exit "$status"

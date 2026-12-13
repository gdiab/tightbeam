#!/bin/sh
# Sirius law continuity install preflight: a SQL screen for rows that would
# make the candidate's deferred first boot refuse after schema work has
# published build-owner.json (RailScopeMigration's row pass), plus the markers
# the deferral needs. The exact check is served_law_preflight.sh's row replay,
# which runs the candidate's own row pass on these rows; this screen does not
# detect a rename that collides with an existing row's primary key.
#
# usage: cutover_row_check.sh --state-db FILE --ambiguous-rails FILE \
#          --ambiguous-archetypes FILE --reaction-names FILE
#
#   --state-db              a single-file copy of the installed state.db
#                           (sqlite3 .backup or VACUUM INTO), or the file of a
#                           stopped gateway; refused while FILE-wal or
#                           FILE-journal holds data, which the read-only open
#                           (mode=ro&immutable=1) would not see
#   --ambiguous-rails       names the candidate's legacy-flat plan leaves
#                           ambiguous, one per line (served_law_preflight.sh
#                           writes OUT/ambiguous-rails.txt; it may be empty)
#   --ambiguous-archetypes  the same for archetype names
#                           (OUT/ambiguous-archetypes.txt)
#   --reaction-names        the candidate's reaction names, which pending wakes
#                           may name freely (OUT/reaction-names.txt)
#
# Prints one "<check>\t<count>" line per check. Needs sqlite3 and GNU realpath.
# Exit status: 0 every count is 0; 1 some count is not 0; 2 bad input or a
# failed run.
set -eu
verdict=
trap 'rc=$?; [ -n "$verdict" ] || [ "$rc" -eq 0 ] || [ "$rc" -eq 2 ] || exit 2' EXIT

state_db= rails= archetypes= reactions=
usage() { sed -n '2,27p' "$0" >&2; exit 2; }
while [ $# -gt 0 ]; do
  case "$1" in
    --state-db) state_db=$2; shift 2 ;;
    --ambiguous-rails) rails=$2; shift 2 ;;
    --ambiguous-archetypes) archetypes=$2; shift 2 ;;
    --reaction-names) reactions=$2; shift 2 ;;
    *) usage ;;
  esac
done
[ -n "$state_db" ] && [ -n "$rails" ] && [ -n "$archetypes" ] && [ -n "$reactions" ] || usage
state_db=$(realpath -e "$state_db") || { echo "cannot resolve $state_db" >&2; exit 2; }
[ -f "$state_db" ] && [ -r "$state_db" ] || { echo "cannot read $state_db" >&2; exit 2; }
for side in "$state_db-wal" "$state_db-journal"; do
  [ ! -s "$side" ] || { echo "refusing $state_db: $side holds data; give a single-file copy" >&2; exit 2; }
done

# A SQL row source of the names in a file; names are checked, never quoted in.
names_cte() { # file
  [ -r "$1" ] || { echo "cannot read $1" >&2; exit 2; }
  if grep -vqE '^[A-Za-z0-9][A-Za-z0-9._-]*$' "$1"; then
    echo "unexpected name in $1" >&2; exit 2
  fi
  if [ -s "$1" ]; then
    sed "s/.*/SELECT '&'/" "$1" | paste -sd'|' | sed 's/|/ UNION ALL /g'
  else
    echo "SELECT NULL WHERE 0"
  fi
}
amb=$(names_cte "$rails")
arch=$(names_cte "$archetypes")
react=$(names_cte "$reactions")
# SQLite URI of an absolute path: %, ? and # are escaped so the path is literal.
db_uri="file:$(printf '%s' "$state_db" | sed -e 's/%/%25/g' -e 's/?/%3F/g' -e 's/#/%23/g')?mode=ro&immutable=1"

result=$(sqlite3 -init /dev/null -readonly -separator '	' "$db_uri" <<SQL
WITH amb(name) AS ($amb), arch(name) AS ($arch), react(name) AS ($react),
-- A pending wake refuses only on an undotted name that is not a reaction.
wake_amb(name) AS (SELECT name FROM amb WHERE instr(name, '.') = 0 AND name NOT IN (SELECT name FROM react))
SELECT 'deferral row missing', CASE WHEN COUNT(*) = 1 THEN 0 ELSE 1 END
  FROM rail_scope_migrations WHERE migrationId = 'rail-scope-v1-identity-deferred'
UNION ALL SELECT 'rail-scope-v1 row', COUNT(*) FROM rail_scope_migrations WHERE migrationId = 'rail-scope-v1'
UNION ALL SELECT 'first-run-tour row', COUNT(*) FROM org_settings WHERE key = 'first-run-tour'
UNION ALL SELECT 'live waivers naming an ambiguous rail', COUNT(*) FROM escalation_waivers
  WHERE revokedAt IS NULL AND statuteName IN (SELECT name FROM amb)
UNION ALL SELECT 'open statute decision requests naming an ambiguous rail', COUNT(*) FROM decision_requests
  WHERE kind = 'statute' AND status = 'open' AND statuteName IN (SELECT name FROM amb)
UNION ALL SELECT 'active remedy episodes naming an ambiguous rail', COUNT(*) FROM rail_remedy_episodes
  WHERE status IN ('claimed', 'dispatched', 'live') AND statute IN (SELECT name FROM amb)
UNION ALL SELECT 'recurrence rows naming an ambiguous rail',
  (SELECT COUNT(*) FROM recurrence_suppression_episodes WHERE statute IN (SELECT name FROM amb))
  + (SELECT COUNT(*) FROM recurrence_suppression_deliveries WHERE statute IN (SELECT name FROM amb))
  + (SELECT COUNT(*) FROM recurrence_suppression_fact_observations WHERE statute IN (SELECT name FROM amb))
  + (SELECT COUNT(*) FROM recurrence_suppression_receipts WHERE statute IN (SELECT name FROM amb))
  + (SELECT COUNT(*) FROM recurrence_suppression_events WHERE statute IN (SELECT name FROM amb))
UNION ALL SELECT 'pending wakes naming an ambiguous rail', COUNT(*) FROM wakes
  WHERE state = 'pending' AND (deliveryRule IN (SELECT name FROM wake_amb)
    OR selectedPolicyName IN (SELECT name FROM wake_amb)
    OR origin IN (SELECT 'remedy:' || name FROM wake_amb))
UNION ALL SELECT 'subtree guidance scopes not a JSON string list', COUNT(*) FROM subtree_guidance_entries
  WHERE archetypes IS NOT NULL AND (json_valid(archetypes) = 0 OR json_type(archetypes) <> 'array'
    OR EXISTS (SELECT 1 FROM json_each(archetypes) WHERE json_each.type <> 'text'))
UNION ALL SELECT 'sessions with an ambiguous archetype', COUNT(*) FROM sessions
  WHERE archetype IN (SELECT name FROM arch)
UNION ALL SELECT 'default archetype ambiguous', COUNT(*) FROM org_settings
  WHERE key = 'default-archetype' AND value IN (SELECT name FROM arch)
UNION ALL SELECT 'subtree guidance scopes naming an ambiguous archetype', COUNT(*) FROM subtree_guidance_entries
  WHERE archetypes IS NOT NULL AND json_valid(archetypes) AND json_type(archetypes) = 'array'
    AND EXISTS (SELECT 1 FROM json_each(archetypes) WHERE json_each.value IN (SELECT name FROM arch));
SQL
) || { echo "sqlite3 failed on $state_db" >&2; exit 2; }

printf '%s\n' "$result"
# Every line must be "<check><tab><count>"; anything else is a failed run.
tab=$(printf '\t') lines=0 bad=0
while IFS=$tab read -r check count; do
  lines=$((lines + 1))
  case $count in
    0) ;;
    '' | *[!0-9]*) echo "unexpected check line from $state_db: $check" >&2; exit 2 ;;
    *) bad=1 ;;
  esac
done <<COUNTS
$result
COUNTS
[ "$lines" -eq 12 ] || { echo "expected 12 checks from $state_db, got $lines" >&2; exit 2; }
if [ "$bad" -ne 0 ]; then
  echo "cutover row check: FAILED" >&2
  verdict=1
  exit 1
fi
echo "cutover row check: passed"
verdict=0

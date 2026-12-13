#!/usr/bin/env python3
"""Compare two served_law_probe.exs outputs: the running build and the candidate.

usage: served_law_diff.py RUNNING_JSON CANDIDATE_JSON OUT_DIR

Prints every difference and a per-role table. Writes, from the candidate's
legacy-flat plan, OUT_DIR/ambiguous-rails.txt, OUT_DIR/ambiguous-archetypes.txt
and OUT_DIR/reaction-names.txt (one name per line) for cutover_row_check.sh.
Exits 0 only when both runs started from the same identity; the candidate
booted through its gateway step (Gateway.prepare_store_and_law!/2), kept only
the deferral marker, wrote nothing to identity (boot, provisioning and row
replay: neither content nor any entry's inode, mode, size or times changed),
booted on the installed rows without a refusal; and it serves exactly the
running build's law, in the same order. Exits 1 otherwise.
"""
import json
import os
import sys

DEFERRED = ["rail-scope-v1-identity-deferred"]

EQUAL_KEYS = (
    "order",
    "per_role",
    "scope_sidecar",
    "hooks",
    "archetypes",
    "rule_diagnostics",
    "unavailable_scopes",
)


def main(running_path, candidate_path, out_dir):
    with open(running_path) as f:
        live = json.load(f)
    with open(candidate_path) as f:
        cand = json.load(f)
    problems = []

    if live["identity_before"] != cand["identity_before"]:
        problems.append("the two runs started from different identity copies")
    if live["live_revision"] != cand["live_revision"]:
        problems.append("the two runs read different tightbeam/live revisions")
    if cand["boot_step"] != "gateway":
        problems.append("candidate has no gateway boot step, Gateway.prepare_store_and_law!/2")
    if cand["rail_scope_markers"] != DEFERRED or not cand["identity_deferred"]:
        problems.append(
            f"candidate boot markers {cand['rail_scope_markers']}, deferred={cand['identity_deferred']}"
        )

    replay = cand.get("row_replay")
    stages = [("boot", cand["identity_after_boot"]), ("provisioning", cand["identity_after_provisioning"])]
    writes = [
        ("boot", cand["writes_before"], cand["writes_after_boot"]),
        ("provisioning", cand["writes_before"], cand["writes_after_provisioning"]),
    ]
    if replay is None:
        problems.append("candidate ran without the row replay")
    else:
        stages.append(("row replay", replay["identity_after"]))
        writes.append(("row replay", replay["writes_before"], replay["writes_after"]))
        if replay["identity_before"] != cand["identity_before"]:
            problems.append("the row replay started from a different identity copy")
        if replay["status"] != "booted":
            problems.append(f"row replay: {replay['status']} {replay.get('error', '')}".rstrip())
        elif replay["rail_scope_markers"] != DEFERRED or not replay["deferred"]:
            problems.append(
                f"row replay markers {replay['rail_scope_markers']}, deferred={replay['deferred']}"
            )
        print("row replay imported:", ", ".join(f"{t} {n}" for t, n in sorted(replay["imported"].items())))
    for stage, after in stages:
        if after != cand["identity_before"]:
            changed = sorted(k for k in after if after[k] != cand["identity_before"][k])
            problems.append(f"candidate changed identity at {stage}: {changed}")
    for stage, before, after in writes:
        touched = sorted(p for p in set(before) | set(after) if before.get(p) != after.get(p))
        if touched:
            problems.append(f"candidate wrote in identity at {stage}: {len(touched)} entries, {touched[:10]}")

    le, ce = live["entries"], cand["entries"]
    for name in sorted(set(le) - set(ce)):
        problems.append(f"entry served by the running build only: {name}")
    for name in sorted(set(ce) - set(le)):
        problems.append(f"entry served by the candidate only: {name}")
    for name in sorted(set(le) & set(ce)):
        for field in sorted(set(le[name]) | set(ce[name])):
            if le[name].get(field) != ce[name].get(field):
                problems.append(
                    f"entry {name} field {field}: running={str(le[name].get(field))[:200]!r} "
                    f"candidate={str(ce[name].get(field))[:200]!r}"
                )
    for key in EQUAL_KEYS:
        if live[key] != cand[key]:
            problems.append(f"{key} differs")

    print("| role | running build | candidate | equal |")
    print("|---|---|---|---|")
    for role in sorted(set(live["per_role"]) | set(cand["per_role"])):
        lr, cr = live["per_role"].get(role), cand["per_role"].get(role)
        print(f"| {role} | {len(lr or [])} | {len(cr or [])} | {'yes' if lr == cr else 'NO'} |")
    print(f"entries: running build {len(le)}, candidate {len(ce)}")

    os.makedirs(out_dir, exist_ok=True)
    for key, name in (
        ("ambiguous_rails", "ambiguous-rails.txt"),
        ("ambiguous_archetypes", "ambiguous-archetypes.txt"),
        ("reaction_names", "reaction-names.txt"),
    ):
        with open(os.path.join(out_dir, name), "w") as f:
            f.writelines(n + "\n" for n in cand[key])
        print(f"{name}: {len(cand[key])} name(s)")

    for problem in problems:
        print("DIFF:", problem)
    print("served-law preflight:", "FAILED" if problems else "passed")
    return 1 if problems else 0


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    sys.exit(main(*sys.argv[1:]))

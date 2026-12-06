#!/usr/bin/env python3
"""Fail-closed verifier for the reviewed Stage 2 focused evidence profile."""

from __future__ import annotations

import argparse
import collections
import hashlib
import json
import pathlib
import re
import subprocess
import sys
from typing import Any, Iterable


SCHEMA = "tightbeam.stage2-focused-profile.v1"
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
HEADER = re.compile(r"^\s*\S.*\s+\[(test/[^]]+\.exs)\]\s*$")
TRACE_RESULT = re.compile(
    r"^\s*\*\s+test\s+(.+?)\s+\(([^()]*)\)\s+\[L#\d+\]\s*$"
)
FAILURE = re.compile(r"^\s*\d+\)\s+test\s+(.+)\s+\([^()]+\)\s*$")
SUMMARY = re.compile(
    r"^\s*(?P<types>(?:\d+\s+[^,\s]+,\s+)*)"
    r"(?P<failures>\d+)\s+failures?"
    r"(?:,\s+(?P<invalid>\d+)\s+invalid)?"
    r"(?:,\s+(?P<skipped>\d+)\s+skipped)?"
    r"(?:\s+\((?P<excluded>\d+)\s+excluded\))?\s*$"
)
TYPE_COUNT = re.compile(r"(?P<count>\d+)\s+(?P<kind>[^,\s]+),\s*")
EXIT_MARKER = re.compile(r"^STAGE2_TEST_EXIT=(-?\d+)$")


class Refusal(RuntimeError):
    pass


def refuse(message: str) -> None:
    raise Refusal(message)


def sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def load_profile(path: pathlib.Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        refuse(f"profile is unreadable: {error}")
    if not isinstance(value, dict):
        refuse("profile root must be an object")
    return value


def duplicates(values: Iterable[str]) -> list[str]:
    counts = collections.Counter(values)
    return sorted(value for value, count in counts.items() if count != 1)


def run_git(source: pathlib.Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(source), *args],
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if result.returncode:
        refuse(f"git {' '.join(args)} refused: {result.stderr.strip()}")
    return result.stdout.strip()


def expected_identities(profile: dict[str, Any]) -> list[dict[str, Any]]:
    return profile["rows"] + profile["completion_notice_controls"]


def validate_profile(profile: dict[str, Any], source: pathlib.Path, verify_git: bool = True) -> None:
    if profile.get("schema") != SCHEMA:
        refuse(f"unsupported profile schema: {profile.get('schema')!r}")

    expected = profile.get("expected")
    roots = profile.get("roots")
    rows = profile.get("rows")
    files = profile.get("files")
    controls = profile.get("completion_notice_controls")
    if not all(isinstance(value, list) for value in [roots, rows, files, controls]):
        refuse("profile roots, rows, files and controls must be arrays")

    actual_counts = {
        "roots": len(roots),
        "rows": len(rows),
        "files": len(files),
        "controls": len(controls),
    }
    for key, actual in actual_counts.items():
        if expected.get(key) != actual:
            refuse(f"profile {key} count is {actual}, expected {expected.get(key)}")

    for label, values in [
        ("root", [root.get("id") for root in roots]),
        ("row", [row.get("id") for row in rows]),
        ("file", [entry.get("path") for entry in files]),
        ("control", [entry.get("id") for entry in controls]),
        ("trace identity", [entry.get("trace_name") for entry in expected_identities(profile)]),
    ]:
        bad = duplicates(values)
        if bad:
            refuse(f"profile has missing or duplicate {label} identities: {bad}")

    root_ids = {root["id"] for root in roots}
    file_paths = {entry["path"] for entry in files}
    expected_row_ids = [f"F{number:03d}" for number in range(1, expected["rows"] + 1)]
    if [row["id"] for row in rows] != expected_row_ids:
        refuse(
            f"stable row IDs must be the ordered complete F001..F{expected['rows']:03d} set"
        )
    if any(row.get("root") not in root_ids for row in rows):
        refuse("a stable row names an unknown root")
    if any(row.get("file") not in file_paths for row in rows):
        refuse("a stable row names a file outside the 47-file set")
    if any(control.get("file") not in file_paths for control in controls):
        refuse("a completion-notice control names a file outside the 47-file set")

    root_counts = collections.Counter(row["root"] for row in rows)
    for root in roots:
        if root_counts[root["id"]] != root["expected_rows"]:
            refuse(f"root {root['id']} row count disagrees with the accepted classification")
    file_counts = collections.Counter(row["file"] for row in rows)
    for entry in files:
        if file_counts[entry["path"]] != entry["expected_rows"]:
            refuse(f"file {entry['path']} row count disagrees with the accepted classification")
    class_counts = collections.Counter(row["class"] for row in rows)
    observed_classes = {name: class_counts.get(name, 0) for name in expected["classes"]}
    if set(class_counts) - set(expected["classes"]) or observed_classes != expected["classes"]:
        refuse("class totals disagree with the accepted classification")

    for identity in expected_identities(profile):
        bindings = identity.get("source_bindings")
        if not isinstance(bindings, list) or not bindings:
            refuse(f"{identity['id']} has no source binding")
        for binding in bindings:
            path = source / binding["path"]
            try:
                text = path.read_text(encoding="utf-8")
            except (OSError, UnicodeError) as error:
                refuse(f"{identity['id']} source binding is unreadable: {error}")
            count = text.count(binding["text"])
            if count != binding["occurrences"]:
                refuse(
                    f"{identity['id']} source binding {binding['path']} occurs {count} times, "
                    f"expected {binding['occurrences']}"
                )

    if verify_git:
        candidate = profile["candidate"]
        if run_git(source, "rev-parse", "HEAD") != candidate["commit"]:
            refuse("source HEAD does not match the profiled candidate")
        if run_git(source, "rev-parse", "HEAD^{tree}") != candidate["tree"]:
            refuse("source tree does not match the profiled candidate")
        if run_git(source, "status", "--porcelain", "--untracked-files=no"):
            refuse("source checkout has tracked modifications")


def clean_lines(text: str) -> list[str]:
    normalized = ANSI.sub("", text).replace("\r", "\n")
    return [line.rstrip() for line in normalized.splitlines()]


def parse_results(profile: dict[str, Any], log_text: str) -> tuple[list[dict[str, str]], dict[str, int]]:
    identities = expected_identities(profile)
    expected_by_name = {entry["trace_name"]: entry for entry in identities}
    observed: list[tuple[str | None, str, str]] = []
    failures: set[str] = set()
    summaries: list[dict[str, int]] = []
    exits: list[int] = []
    current_file: str | None = None

    for line in clean_lines(log_text):
        if match := HEADER.match(line):
            current_file = match.group(1)
            continue
        if match := TRACE_RESULT.match(line):
            observed.append((current_file, match.group(1), match.group(2).strip().lower()))
            continue
        if match := FAILURE.match(line):
            failures.add(match.group(1))
            continue
        if match := SUMMARY.match(line):
            type_counts = {
                type_match.group("kind"): int(type_match.group("count"))
                for type_match in TYPE_COUNT.finditer(match.group("types"))
            }
            test_counts = [
                count for kind, count in type_counts.items() if kind in {"test", "tests"}
            ]
            if len(test_counts) != 1:
                refuse(f"terminal ExUnit summary has no unique test count: {line.strip()}")
            summaries.append(
                {
                    "tests": test_counts[0],
                    "failures": int(match.group("failures")),
                    "invalid": int(match.group("invalid") or 0),
                    "skipped": int(match.group("skipped") or 0),
                    "excluded": int(match.group("excluded") or 0),
                }
            )
            continue
        if match := EXIT_MARKER.match(line):
            exits.append(int(match.group(1)))

    if exits != [0]:
        refuse(f"focused test exit marker must occur once with zero, observed {exits}")
    if len(summaries) != 1:
        refuse(f"expected one terminal ExUnit summary, observed {len(summaries)}")
    summary = summaries[0]
    failed = summary["failures"]
    invalid = summary["invalid"]
    if failed or failures:
        refuse(f"focused run contains failures: summary={failed}, named={sorted(failures)}")
    if invalid:
        refuse(f"focused run contains invalid tests: summary={invalid}")

    completed: dict[str, list[tuple[str | None, str]]] = collections.defaultdict(list)
    for file_name, name, status in observed:
        if re.fullmatch(r"\d+(?:\.\d+)?(?:ms|s)", status):
            completed[name].append((file_name, "passed"))
        elif status in {"excluded", "skipped"}:
            completed[name].append((file_name, status))

    result_rows: list[dict[str, str]] = []
    for name, identity in expected_by_name.items():
        matches = completed.get(name, [])
        if len(matches) != 1:
            refuse(f"profile identity {identity['id']} completed {len(matches)} times")
        file_name, status = matches[0]
        if file_name != identity["file"]:
            refuse(
                f"profile identity {identity['id']} ran from {file_name!r}, expected {identity['file']}"
            )
        if status != "passed":
            refuse(f"profile identity {identity['id']} was {status}")
        result_rows.append(
            {
                "id": identity["id"],
                "root": identity.get("root", "completion-notice-control"),
                "file": identity["file"],
                "test": name,
                "result": status,
            }
        )

    return result_rows, summary


def print_result_table(profile: dict[str, Any], rows: list[dict[str, str]], summary: dict[str, int]) -> None:
    print("kind\tid\troot\tfile\tresult\ttest")
    control_ids = {control["id"] for control in profile["completion_notice_controls"]}
    for row in rows:
        kind = "control" if row["id"] in control_ids else "stable-row"
        print(
            "\t".join(
                [kind, row["id"], row["root"], row["file"], row["result"], row["test"]]
            )
        )
    counts = collections.Counter(row["root"] for row in rows if row["id"] not in control_ids)
    for root in profile["roots"]:
        print(f"root\t{root['id']}\t{root['class']}\t{counts[root['id']]}\tpassed")
    print(
        f"summary\ttests={summary['tests']}\tfailures={summary['failures']}\t"
        f"invalid={summary['invalid']}\tskipped={summary['skipped']}\t"
        f"excluded={summary['excluded']}\tprofiled={len(rows)}"
    )


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser()
    commands = result.add_subparsers(dest="command", required=True)
    for name in ["verify", "paths"]:
        command = commands.add_parser(name)
        command.add_argument("profile", type=pathlib.Path)
        command.add_argument("--source", type=pathlib.Path, default=pathlib.Path.cwd())
    command = commands.add_parser("results")
    command.add_argument("profile", type=pathlib.Path)
    command.add_argument("log", type=pathlib.Path)
    command.add_argument("--source", type=pathlib.Path, default=pathlib.Path.cwd())
    return result


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    try:
        profile = load_profile(args.profile)
        validate_profile(profile, args.source.resolve())
        if args.command == "verify":
            print(f"profile_sha256={sha256(args.profile)}")
            print(f"candidate_commit={profile['candidate']['commit']}")
            print(f"candidate_tree={profile['candidate']['tree']}")
        elif args.command == "paths":
            for entry in profile["files"]:
                print(entry["path"])
        else:
            try:
                log_text = args.log.read_text(encoding="utf-8")
            except (OSError, UnicodeError) as error:
                refuse(f"result log is unreadable: {error}")
            rows, summary = parse_results(profile, log_text)
            print_result_table(profile, rows, summary)
        return 0
    except Refusal as error:
        print(f"stage2-profile refusal: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())

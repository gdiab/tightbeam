#!/usr/bin/env python3
"""Static/unit tests for the Stage 2 profile verifier; run only in reviewed hosted CI."""

from __future__ import annotations

import importlib.util
import pathlib
import tempfile
import unittest


MODULE_PATH = pathlib.Path(__file__).with_name("verify-stage2-profile.py")
SPEC = importlib.util.spec_from_file_location("stage2_profile_verifier", MODULE_PATH)
VERIFIER = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(VERIFIER)


class ProfileVerifierTest(unittest.TestCase):
    def profile(self, source: pathlib.Path):
        (source / "test").mkdir()
        (source / "test/example_test.exs").write_text(
            'test "stable behavior" do\nend\n\ntest "negative control" do\nend\n',
            encoding="utf-8",
        )
        return {
            "schema": VERIFIER.SCHEMA,
            "candidate": {"commit": "a" * 40, "tree": "b" * 40},
            "expected": {
                "roots": 1,
                "rows": 1,
                "files": 1,
                "controls": 1,
                "classes": {"A": 1},
            },
            "roots": [
                {
                    "id": "A-R01",
                    "class": "A",
                    "expected_rows": 1,
                    "cause": "fixture",
                    "owner": "owner",
                    "evidence": "evidence",
                }
            ],
            "files": [{"path": "test/example_test.exs", "expected_rows": 1}],
            "rows": [
                {
                    "id": "F001",
                    "file": "test/example_test.exs",
                    "trace_name": "stable behavior",
                    "root": "A-R01",
                    "class": "A",
                    "source_bindings": [
                        {
                            "path": "test/example_test.exs",
                            "text": "stable behavior",
                            "occurrences": 1,
                        }
                    ],
                }
            ],
            "completion_notice_controls": [
                {
                    "id": "CN001",
                    "file": "test/example_test.exs",
                    "trace_name": "negative control",
                    "source_bindings": [
                        {
                            "path": "test/example_test.exs",
                            "text": "negative control",
                            "occurrences": 1,
                        }
                    ],
                }
            ],
        }

    def log(
        self,
        stable="1.2ms",
        control="2.3ms",
        exit_code=0,
        failures=0,
        summary="2 tests, {failures} failures",
        extra_trace=None,
    ):
        return "\n".join(
            [
                "ExampleTest [test/example_test.exs]",
                f"  * test stable behavior ({stable}) [L#1]",
                f"  * test negative control ({control}) [L#4]",
                *(extra_trace or []),
                summary.format(failures=failures),
                f"STAGE2_TEST_EXIT={exit_code}",
            ]
        )

    def test_static_profile_and_passing_trace(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            VERIFIER.validate_profile(profile, source, verify_git=False)
            rows, summary = VERIFIER.parse_results(profile, self.log())
            self.assertEqual(["F001", "CN001"], [row["id"] for row in rows])
            self.assertEqual(
                {
                    "tests": 2,
                    "failures": 0,
                    "invalid": 0,
                    "skipped": 0,
                    "excluded": 0,
                },
                summary,
            )

    def test_full_exunit_summary_grammar_tolerates_unprofiled_skip_and_exclusion(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            log = self.log(
                summary="1 doctest, 3 tests, 0 failures, 1 skipped (1 excluded)",
                extra_trace=["  * test unprofiled guard (skipped) [L#7]"],
            )
            rows, summary = VERIFIER.parse_results(profile, log)
            self.assertEqual(["F001", "CN001"], [row["id"] for row in rows])
            self.assertEqual(1, summary["skipped"])
            self.assertEqual(1, summary["excluded"])

    def test_invalid_summary_refuses(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            with self.assertRaisesRegex(VERIFIER.Refusal, "contains invalid tests"):
                VERIFIER.parse_results(
                    profile,
                    self.log(summary="2 tests, 0 failures, 1 invalid"),
                )

    def test_duplicate_profile_identity_refuses(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            profile["completion_notice_controls"][0]["trace_name"] = "stable behavior"
            with self.assertRaisesRegex(VERIFIER.Refusal, "duplicate trace identity"):
                VERIFIER.validate_profile(profile, source, verify_git=False)

    def test_missing_duplicate_skipped_and_failed_results_refuse(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            cases = [
                self.log(control="excluded"),
                self.log(control="skipped"),
                self.log() + "\n  * test stable behavior (1.2ms) [L#1]",
                self.log(exit_code=1),
                self.log(failures=1),
            ]
            for text in cases:
                with self.subTest(text=text):
                    with self.assertRaises(VERIFIER.Refusal):
                        VERIFIER.parse_results(profile, text)

    def test_source_binding_count_is_exact(self):
        with tempfile.TemporaryDirectory() as root:
            source = pathlib.Path(root)
            profile = self.profile(source)
            path = source / "test/example_test.exs"
            path.write_text(path.read_text() + 'test "stable behavior" do\nend\n')
            with self.assertRaisesRegex(VERIFIER.Refusal, "occurs 2 times"):
                VERIFIER.validate_profile(profile, source, verify_git=False)


if __name__ == "__main__":
    unittest.main()

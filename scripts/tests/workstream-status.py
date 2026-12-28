#!/usr/bin/env python3
"""What scripts/workstream-status.py says of the checks of a head.

    scripts/tests/workstream-status.py
"""

import importlib.util
from pathlib import Path

path = Path(__file__).resolve().parent.parent / "workstream-status.py"
spec = importlib.util.spec_from_file_location("workstream_status", path)
status = importlib.util.module_from_spec(spec)
spec.loader.exec_module(status)


def runs(**conclusions):
    return [
        {"name": name.replace("_", " "), "conclusion": said, "status": "completed" if said else "queued"}
        for name, said in conclusions.items()
    ]


GATES = runs(Lint_Rust="success", Perf_gate="success", Deploy_Site="skipped")
DRAFT = runs(Tests="skipped") + [
    {"name": "Tests not run: this is a draft", "conclusion": "success", "status": "completed"}
]
TESTED = [{"name": "Tests (test:web:debug)", "conclusion": "success", "status": "completed"}]

for what, given, expected in [
    ("nothing has begun", [], "no checks"),
    ("a draft with nothing red", GATES + DRAFT, "tests not run"),
    ("a draft whose gate still runs", DRAFT + runs(Perf_gate=None), "running"),
    ("a draft with a red gate", DRAFT + runs(Perf_gate="failure"), "failing"),
    ("a tested head", GATES + TESTED, "green"),
    ("one that was a draft", GATES + DRAFT + TESTED, "green"),
]:
    said = status.checked(given)
    assert said == expected, f"{what}: said {said!r}, expected {expected!r}"
    print(f"ok: {what}")

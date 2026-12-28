"""Run one disjoint part of the CI suite and reject skipped tests or warnings."""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parents[1]
TESTS = ROOT / "tests"


def suites() -> dict[str, list[str]]:
    # Keep module-scoped browser fixtures together. The default suite also
    # discovers new modules, including those in subdirectories.
    documents = {
        "test_extractors_embedded_media.py", "test_feedback_recognition.py",
        "test_shift_export_table.py", "test_shift_export_browser.py", "test_waybill_documents_browser.py",
    }
    access = {
        "test_employee_access_browser.py", "test_employee_card_browser.py", "test_fleet_browser.py",
        "test_max_auth_browser.py", "test_search_submission_browser.py", "test_web_session_restart.py",
    }
    journal = {"test_work_shifts_browser.py"}
    browser = {p.name for p in TESTS.glob("test_*_browser.py")}
    groups = {"documents": documents, "access": access, "journal": journal,
              "editor": browser - documents - access - journal}
    separate = set().union(*groups.values())
    if len(separate) != sum(map(len, groups.values())):
        raise ValueError("A test module was assigned to multiple jobs")
    args = {name: [f"tests/{file}" for file in sorted(files)] for name, files in groups.items()}
    args["core"] = ["tests", *(f"--ignore=tests/{file}" for file in sorted(separate))]
    return args


def run(name: str) -> int:
    files = suites()[name]
    if not files:
        raise ValueError(f"No test files in {name}")
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp) / "results.xml"
        status = subprocess.call([
            sys.executable, "-m", "pytest", "-q", "-rfEs", "--tb=short", "-W", "error",
            f"--junitxml={report}", *files,
        ], cwd=ROOT)
        if not report.is_file():
            return status or 1
        suites_run = ElementTree.parse(report).findall("testsuite")
        total, failed, errors, skipped = (
            sum(int(suite.attrib[key]) for suite in suites_run)
            for key in ("tests", "failures", "errors", "skipped")
        )
    passed = total - failed - errors - skipped
    summary = f"Пройдено {passed} · Провалов {failed} · Ошибок {errors} · Пропущено {skipped}"
    print(summary)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a", encoding="utf-8") as output:
            print(f"### {name}\n\n{summary}", file=output)
    if skipped:
        print("::error::В обязательном наборе есть пропущенные тесты. Причины указаны в журнале pytest.")
    return status or int(not total or bool(skipped or failed or errors))


if __name__ == "__main__":
    raise SystemExit(run(sys.argv[1]))

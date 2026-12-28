#!/usr/bin/env python3
"""F23 operations baseline check.

This is a repeatable, read-only check for the F23 acceptance points that were
already delivered by P03/P09/P11/P12c:
  * Prometheus alert rules and recording rules exist, reference only metrics
    produced by the read-only `process.observe` collector, and the dashboard
    uses the same metric vocabulary;
  * `promtool check rules` / `promtool test rules` pass when promtool is
    available (F23 ran with Prometheus 2.45.3);
  * the cited P11/P12c backup-restore evidence still records RTO <= 120 s,
    RPO 0 confirmed batches, zero differences, corruption rejection and audit
    reconciliation;
  * the cited P09 rolling evidence still records upgrade -> rollback -> upgrade
    with zero differences, and the local SQLite migration-failure tests are
    present in the management store.

It does not start Docker, PostgreSQL, MySQL, RustFS or any cluster. The
cluster-level P11 restore and P09 rolling runs are existing evidence and are
explicitly marked as not rerun here.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
METRIC = re.compile(r"\bflowra_[a-z0-9_]+\b")


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def read(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


def load_json(path: str):
    return json.loads(read(path))


def observe_metrics(source: str) -> set[str]:
    names = {
        "flowra_" + name
        for name in re.findall(r'\.gauge\(\s*"([a-z0-9_]+)"', source)
    }
    # Only look inside balanced `.fields(...)` argument lists; a raw regex
    # over the whole file would also pick up unrelated test tuples.
    for match in re.finditer(r"\.fields\(", source):
        depth = 0
        for index in range(match.end() - 1, len(source)):
            if source[index] == "(":
                depth += 1
            elif source[index] == ")":
                depth -= 1
                if depth == 0:
                    block = source[match.end() - 1 : index + 1]
                    names |= {
                        "flowra_" + name
                        for name in re.findall(
                            r'\(\s*"[A-Za-z0-9_]+"\s*,\s*"([a-z0-9_]+)"\s*\)',
                            block,
                        )
                    }
                    break
    return names


def dashboard_expressions(dashboard) -> list[str]:
    expressions: list[str] = []

    def walk(value) -> None:
        if isinstance(value, dict):
            if isinstance(value.get("expr"), str):
                expressions.append(value["expr"])
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(dashboard)
    return expressions


def run_promtool(binary: str, args: list[str]) -> dict:
    completed = subprocess.run(
        [binary, *args],
        cwd=ROOT / "ops",
        text=True,
        encoding="utf-8",
        errors="replace",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        timeout=120,
        check=False,
    )
    return {
        "command": ["promtool", *args],
        "returncode": completed.returncode,
        "output": completed.stdout.strip(),
    }


def check_promtool(requested: str | None) -> dict:
    binary = requested or shutil.which("promtool")
    if binary is None:
        return {
            "ran": False,
            "reason": "promtool was not found (pass --promtool PATH)",
        }
    version = run_promtool(binary, ["--version"])
    check = run_promtool(binary, ["check", "rules", "flowra.rules.yml"])
    tests = run_promtool(binary, ["test", "rules", "flowra.rules.test.yml"])
    require(version["returncode"] == 0, f"promtool --version failed: {version}")
    require(check["returncode"] == 0, f"promtool check rules failed: {check}")
    require(tests["returncode"] == 0, f"promtool test rules failed: {tests}")
    require("SUCCESS" in check["output"], f"promtool check did not report SUCCESS: {check}")
    require("SUCCESS" in tests["output"], f"promtool test did not report SUCCESS: {tests}")
    return {
        "ran": True,
        "version": version["output"].splitlines()[0] if version["output"] else "",
        "versionCommand": version["command"],
        "check": check,
        "test": tests,
    }


def main() -> dict:
    rules_path = "ops/flowra.rules.yml"
    test_path = "ops/flowra.rules.test.yml"
    rules_text = read(rules_path)
    tests_text = read(test_path)
    observe_text = read("crates/flowra/src/management/observe.rs")
    collector_text = read("ops/collect.sh")

    alerts = re.findall(r"^\s*-\s*alert:\s*(\S+)\s*$", rules_text, re.MULTILINE)
    recording = re.findall(r"^\s*-\s*record:\s*(\S+)\s*$", rules_text, re.MULTILINE)
    require(len(alerts) >= 10, f"unexpectedly few alert rules: {alerts}")
    require(len(recording) >= 1, "no recording rules found")
    require(
        len(re.findall(r"^\s*expr:", rules_text, re.MULTILINE)) == len(alerts) + len(recording),
        "each alert/recording rule must have exactly one expr",
    )
    referenced = sorted(set(METRIC.findall(rules_text)))
    produced = observe_metrics(observe_text)
    missing_rules = sorted(set(referenced) - produced)
    require(produced, "no process.observe metrics parsed")
    require(
        not missing_rules,
        f"rules reference metrics absent from process.observe: {missing_rules}",
    )

    dashboard = load_json("ops/flowra.dashboard.json")
    expressions = dashboard_expressions(dashboard)
    require(len(expressions) == 28, f"expected 28 dashboard expressions, got {len(expressions)}")
    dashboard_metrics = sorted(set(METRIC.findall("\n".join(expressions))))
    missing_dashboard = sorted(set(dashboard_metrics) - produced)
    require(
        not missing_dashboard,
        f"dashboard references metrics absent from process.observe: {missing_dashboard}",
    )

    tested_alerts = sorted(set(re.findall(r"alertname:\s*([A-Za-z0-9_]+)", tests_text)))
    require(
        set(tested_alerts) <= set(alerts),
        f"unit test references unknown alerts: {sorted(set(tested_alerts) - set(alerts))}",
    )
    untested_alerts = sorted(set(alerts) - set(tested_alerts))

    require("invoke process.observe" in collector_text, "collect.sh does not use process.observe")
    require("FLOWRA_CONFIG" in collector_text and "FLOWRA_IDENTITY" in collector_text, "collector identity/config env missing")
    require("chmod 0640" in collector_text and "mv -fT" in collector_text, "collector is not atomic/limited")
    require("*.prom" in collector_text, "collector does not require a textfile output")

    promtool = check_promtool(ARGS.promtool)

    p11_recheck = load_json("docs/evidence/p11/ops-recheck.json")
    p11_initial = load_json("docs/evidence/p11/recovery.json")
    p12c_restore = load_json("docs/evidence/p12c/restore.json")
    for label, evidence in [
        ("P11 initial", p11_initial),
        ("P11 recheck", p11_recheck),
        ("P12c", p12c_restore),
    ]:
        restore = evidence["restore"]
        require(
            0 < restore["rtoSeconds"] <= 120,
            f"{label} restore RTO outside 0..=120 s: {restore['rtoSeconds']}",
        )
        require(restore["rpoConfirmedBatches"] == 0, f"{label} confirmed batch loss is not zero")
        require(restore["differences"] == 0, f"{label} restore has key differences")
        require(restore["rejectedCorruption"] is True, f"{label} did not reject a corrupt backup set")
        require(restore["recoveredWrites"] >= 1, f"{label} did not verify post-restore writes")
        require(len(restore["archiveBytes"]) == 3, f"{label} does not cover three data volumes")
    require(
        p12c_restore["audit"]["archives"] >= 1 and p12c_restore["audit"]["firstReconciled"] is True,
        "P12c audit archive reconciliation is missing",
    )
    require(
        p12c_restore["capacityWebhook"] == ["firing", "resolved"],
        "P12c external capacity webhook firing/resolved evidence is missing",
    )
    require(
        p12c_restore["monitorOutageReconciled"] is True and p12c_restore["gapStopped"] is True,
        "P12c monitoring-outage reconciliation or log-gap stop is missing",
    )
    alert_names = {
        name
        for entry in p12c_restore["alerts"]
        for name in entry["alerts"]
    }
    required_alerts = {
        "FlowraCapacity",
        "FlowraResources",
        "FlowraSyncFailed",
        "FlowraCommitFailed",
        "FlowraPendingChanges",
        "FlowraLeadershipChange",
        "FlowraLogGap",
    }
    require(
        required_alerts <= alert_names,
        f"P12c alert evidence misses: {sorted(required_alerts - alert_names)}",
    )

    p09_rolling = load_json("docs/evidence/p09/rolling.json")
    stages = [switch["stage"] for switch in p09_rolling["switches"]]
    require(stages == ["upgrade", "rollback", "upgrade"], f"P09 rolling stages: {stages}")
    require(
        max(switch["seconds"] for switch in p09_rolling["switches"]) <= 30,
        "P09 rolling switch exceeded 30 s",
    )
    require(
        p09_rolling["differences"] == 0
        and p09_rolling["transactions"] == 600
        and p09_rolling["externalUpdates"] == 600,
        "P09 rolling data/ledger consistency evidence changed",
    )
    require(
        p09_rolling["durationSeconds"] >= 600 and p09_rolling["reconciliationSeconds"] <= 120,
        "P09 rolling duration/reconciliation evidence is insufficient",
    )
    require(
        re.fullmatch(r"[0-9a-f]{64}", p09_rolling["previous"])
        and re.fullmatch(r"[0-9a-f]{64}", p09_rolling["candidate"]),
        "P09 rolling binary digests are missing",
    )

    p02b = load_json("docs/evidence/p02b/acceptance.json")
    require(
        p02b["status"] == "local_live_and_remote_ci_passed",
        "P02b acceptance evidence changed status",
    )
    require(
        any("schema=99 rejected" in item for item in p02b["real_service_checks"]["runtime_script_coverage"]),
        "P02b newer-schema rejection evidence is missing",
    )

    store_source = read("crates/flowra/src/management/store.rs")
    for test_name in [
        "failed_schema_upgrade_rolls_back_and_preserves_existing_data",
        "newer_or_foreign_store_versions_are_rejected_without_touching_data",
    ]:
        require(
            f"fn {test_name}()" in store_source,
            f"management store test is missing: {test_name}",
        )

    return {
        "ok": True,
        "scope": "read-only F23 ops baseline: static rule/dashboard cross-check, optional promtool check/test, and validation of existing P09/P11/P12c/P02b evidence; no cluster rerun",
        "rules": {
            "file": rules_path,
            "alertCount": len(alerts),
            "alerts": alerts,
            "recordingRuleCount": len(recording),
            "recordingRules": recording,
            "referencedFlowraMetrics": referenced,
            "producedByProcessObserve": sorted(produced),
            "missingProducedMetrics": missing_rules,
            "unitTestFile": test_path,
            "alertsCoveredByPromtoolUnitTests": tested_alerts,
            "alertsNotCoveredByPromtoolUnitTests": untested_alerts,
        },
        "collector": {
            "file": "ops/collect.sh",
            "usesProcessObserve": True,
            "requiresIdentityAndConfig": True,
            "atomicTextfileReplace": True,
        },
        "dashboard": {
            "file": "ops/flowra.dashboard.json",
            "expressionCount": len(expressions),
            "referencedFlowraMetrics": dashboard_metrics,
            "missingProducedMetrics": missing_dashboard,
        },
        "promtool": promtool,
        "backupRestore": {
            "requirements": {
                "rtoSecondsMax": 120,
                "rpoConfirmedBatchesMax": 0,
                "differences": 0,
            },
            "p12cRestore": {
                "evidence": "docs/evidence/p12c/restore.json",
                "rtoSeconds": p12c_restore["restore"]["rtoSeconds"],
                "rpoConfirmedBatches": p12c_restore["restore"]["rpoConfirmedBatches"],
                "differences": p12c_restore["restore"]["differences"],
                "rejectedCorruption": p12c_restore["restore"]["rejectedCorruption"],
                "recoveredWrites": p12c_restore["restore"]["recoveredWrites"],
                "rows": p12c_restore["rows"],
                "auditArchives": p12c_restore["audit"]["archives"],
                "capacityWebhook": p12c_restore["capacityWebhook"],
            },
            "p11Recheck": {
                "evidence": "docs/evidence/p11/ops-recheck.json",
                "rtoSeconds": p11_recheck["restore"]["rtoSeconds"],
                "rpoConfirmedBatches": p11_recheck["restore"]["rpoConfirmedBatches"],
                "differences": p11_recheck["restore"]["differences"],
            },
            "p11Initial": {
                "evidence": "docs/evidence/p11/recovery.json",
                "rtoSeconds": p11_initial["restore"]["rtoSeconds"],
                "rpoConfirmedBatches": p11_initial["restore"]["rpoConfirmedBatches"],
                "differences": p11_initial["restore"]["differences"],
            },
            "rerunInF23": False,
            "note": "P11/P12c restore evidence was read and validated; the Docker/namespace restore drill was not rerun in F23.",
        },
        "upgradeRollback": {
            "localSqlite": {
                "file": "crates/flowra/src/management/store.rs",
                "tests": [
                    "failed_schema_upgrade_rolls_back_and_preserves_existing_data",
                    "newer_or_foreign_store_versions_are_rejected_without_touching_data",
                ],
                "rerunInF23": True,
                "evidence": "docs/evidence/f23/upgrade-tests.txt",
            },
            "sharedMetadata": {
                "expectedTests": [
                    "crates/flowra-store/tests/p02a_live.rs::metadata_migrations_rollback_preserves_base_and_rebinds_object_refs",
                    "crates/flowra-store/tests/p02a_live.rs::metadata_rejects_migration_checksum_tamper_and_newer_format",
                    "crates/flowra-store/tests/mysql_live.rs::mysql_migrations_rollback_version_checks_and_tamper_rejection",
                    "crates/flowra-store/tests/mysql_live.rs::mysql_migration_resumes_and_audit_cursor_waits_for_commit",
                    "crates/flowra-store/tests/runtime_records_live.rs::postgres_runtime_records_are_atomic_versioned_and_persistent",
                ],
                "p02bAcceptance": "docs/evidence/p02b/acceptance.json",
                "rerunInF23": False,
                "note": "Live PostgreSQL/MySQL store tests need FLOWRA_P02A_* disposable services and were not rerun in F23.",
            },
            "rolling": {
                "evidence": "docs/evidence/p09/rolling.json",
                "stages": stages,
                "switchSeconds": [switch["seconds"] for switch in p09_rolling["switches"]],
                "differences": p09_rolling["differences"],
                "transactions": p09_rolling["transactions"],
                "externalUpdates": p09_rolling["externalUpdates"],
                "rerunInF23": False,
            },
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--promtool", default=None, help="path to a promtool binary")
    parser.add_argument("--output", default=None, help="also write the result JSON to this path")
    ARGS = parser.parse_args()
    try:
        result = main()
    except AssertionError as error:
        print(json.dumps({"ok": False, "error": str(error)}, ensure_ascii=False))
        sys.exit(1)
    text = json.dumps(result, ensure_ascii=False, indent=2) + "\n"
    if ARGS.output:
        output = Path(ARGS.output)
        if not output.is_absolute():
            output = ROOT / output
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text, encoding="utf-8")
    print(text, end="")

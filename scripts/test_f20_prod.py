#!/usr/bin/env python3
"""A6 / F20 production-topology savepoint and task-version migration review.

Runs the F20 compatible savepoint migration workflow against a production
1 Coordinator + 3 Worker topology with non-loopback Docker addresses, mutual
TLS, Ed25519-signed native policy, shared PostgreSQL metadata and RustFS
object storage (reusing test_stream_prod.StreamTopology under a delegated
systemd cgroup).

Covered:
  * install real WASM examples normalize 0.1.0 and normalize-v2 0.2.0; publish
    compatible v1/v2 plans, a rewired plan, another task, a stateful-config
    change and check plugin digest pinning and immutable plan records;
  * a full shared checkpoint (open, start, snapshot, prepare x3, resolve,
    ackOutput) while pending output blocks migration;
  * incompatible graph/task/state/target-digest, wrong manifest digest and
    non-canonical plan aliases are refused without changing the run pointer,
    generation, manifest or snapshot;
  * positive compatible migration (v1 -> v2) restores the same committed
    manifest/snapshot with action=clean, generation 1 -> 2 and v2 pointer;
  * all old-generation write paths (start/snapshot/prepare/resolve/ackOutput)
    and old-generation migration replay are fenced with stale_generation;
  * Coordinator restart: migrated run, immutable v1 manifest and v2 pointer
    survive; a new checkpoint 2 commits under v2/generation 2;
  * stream-worker run rows do not participate in checkpoints.migrate and an
    in-place stream plan change is rejected with stream_plan_mismatch.

Run in WSL2 (root, Docker, systemd):
    FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
    FLOWRA_F20_PROD_SUMMARY=/root/flowra-e2e/f20-prod-summary.json \
    python3 -B scripts/test_f20_prod.py
"""
import argparse
import hashlib
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUMMARY_PATH = os.environ.get("FLOWRA_F20_PROD_SUMMARY")
KEEP = os.environ.get("FLOWRA_F20_PROD_KEEP") == "1"
MIGRATION_TASK = "orders-migrate"


def delegate() -> None:
    args = [arg for arg in sys.argv[1:] if arg != "--delegated"]
    os.makedirs("/root/flowra-io-test", exist_ok=True)
    envs = {
        "FLOWRA_P05_BIN_DIR": os.environ.get(
            "FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release"
        ),
        "FLOWRA_F16_BIN_DIR": os.environ.get(
            "FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release"
        ),
        "FLOWRA_STREAM_PROD_SHARED": "1",
    }
    if SUMMARY_PATH:
        envs["FLOWRA_F20_PROD_SUMMARY"] = str(Path(SUMMARY_PATH).resolve())
    if KEEP:
        envs["FLOWRA_F20_PROD_KEEP"] = "1"
    unit = "flowra-f20-prod-" + secrets.token_hex(4)
    helper = Path("/root/flowra-io-test") / f"flowra-f20-prod-{secrets.token_hex(4)}.sh"
    helper.write_text(
        "\n".join(
            [
                "#!/usr/bin/env bash",
                "set -euo pipefail",
                "relative=$(sed -n 's/^0:://p' /proc/self/cgroup)",
                '[[ "$relative" == /* && "$relative" != "/" ]] || { echo "not in a delegated systemd unit" >&2; exit 64; }',
                'export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"',
                'mkdir -p "$FLOWRA_CGROUP_ROOT/harness"',
                'echo $$ > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"',
                'for c in cpu memory io; do echo "+$c" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"; done',
                'status=0',
                'python3 -Bu scripts/test_f20_prod.py --delegated "$@" || status=$?',
                'rm -f "$0"',
                'exit "$status"',
            ]
        )
        + "\n",
        newline="\n",
    )
    os.chmod(helper, 0o700)
    command = [
        "systemd-run",
        "--pipe",
        "--wait",
        "--collect",
        "-p",
        "Delegate=yes",
        f"--working-directory={ROOT}",
        f"--unit={unit}",
        "--setenv=TMPDIR=/root/flowra-io-test",
    ]
    for key, value in envs.items():
        command += ["-E", f"{key}={value}"]
    command += ["bash", str(helper), *args]
    os.execvp(command[0], command)


if "--delegated" not in sys.argv:
    delegate()

os.environ.setdefault("FLOWRA_P05_BIN_DIR", "/root/flowra-f20-target/release")
os.environ.setdefault("FLOWRA_F16_BIN_DIR", os.environ["FLOWRA_P05_BIN_DIR"])
os.environ.setdefault("FLOWRA_STREAM_PROD_SHARED", "1")
if "--delegated" not in sys.argv:
    sys.argv.append("--delegated")

import test_p02b_shared_storage as cli  # noqa: E402
import test_stream_prod as prod  # noqa: E402
from test_f16_stream_io import BIN  # noqa: E402


def migration_plan(task_id, plugin_version):
    return {
        "taskId": task_id,
        "name": "savepoint migration",
        "nodes": [
            {
                "id": "orders",
                "operator": {"id": "flowra.change-input", "version": 1},
                "config": {"mode": "append"},
            },
            {
                "id": "norm",
                "plugin": {
                    "id": "org.flowra.example.normalize",
                    "version": plugin_version,
                },
                "config": {"column": "name"},
            },
            {
                "id": "totals",
                "operator": {"id": "flowra.keyed-sum", "version": 1},
                "config": {"groupBy": ["region"], "value": "amount"},
            },
            {
                "id": "encoded",
                "operator": {"id": "flowra.changelog-encode", "version": 1},
                "config": {},
            },
            {"id": "out", "operator": {"id": "flowra.append-sink", "version": 1}, "config": {}},
        ],
        "edges": [
            {"from": "orders", "to": "norm"},
            {"from": "orders", "to": "totals"},
            {"from": "totals", "to": "encoded"},
            {"from": "encoded", "to": "out"},
        ],
    }


def rewired_plan(task_id, plugin_version):
    plan = migration_plan(task_id, plugin_version)
    plan["edges"] = [
        {"from": "orders", "to": "norm"},
        {"from": "norm", "to": "totals"},
        {"from": "totals", "to": "encoded"},
        {"from": "encoded", "to": "out"},
    ]
    return plan


def stateful_changed_plan(task_id, plugin_version):
    plan = migration_plan(task_id, plugin_version)
    for node in plan["nodes"]:
        if node["id"] == "totals":
            node["config"] = {"groupBy": ["region"], "value": "id"}
    return plan


def migration_state_snapshot(total, watermark):
    return {
        "encoding": "flowra-state@1",
        "scope": None,
        "watermark": watermark,
        "nextTimerSeq": 0,
        "keyedValues": [
            {
                "stateId": f"{MIGRATION_TASK}/totals",
                "key": ["east"],
                "name": "sum",
                "value": total,
            }
        ],
        "keyedLists": [],
        "keyedMaps": [],
        "operatorLists": [],
        "timers": [],
    }


class F20Topology(prod.StreamTopology):
    def __init__(self, root):
        super().__init__(root, True)
        self.details = {}
        self.plans = {}
        self.plugins = {}
        self.manifest_digest = None
        self.uploaded_digest = None
        self.uploaded_digest2 = None

    def exercise(self):
        started = time.monotonic()
        self.notes["sharedRuntimeStorage"] = True
        self.notes["sharedStreamStaging"] = "PostgreSQL database stage (stream boundary only)"
        self.notes["network"] = {
            "name": self.name,
            "subnet": str(self.network),
            "hosts": {node: self.hosts[node][0] for node in ["coordinator", *prod.WORKERS]},
            "services": {
                "postgres": self.ip(20),
                **({"rustfs": self.ip(21)} if self.shared else {}),
            },
        }
        self.setup_services()
        self.setup_stream_databases()
        self.write_vaults_and_profiles()
        self.configure_nodes()
        self.start_nodes()
        self.verify_shared_storage()
        self.security_evidence()
        self.f20_scenario()
        self.notes["durationSeconds"] = round(time.monotonic() - started, 2)

    # ---------------------------------------------------------------- helpers
    def invoke(self, operation, payload, request_id):
        result = subprocess.run(
            [
                str(BIN / "flowra"),
                "--config",
                str(self.config),
                "invoke",
                operation,
                "--request-id",
                request_id,
                "--json",
            ],
            input=json.dumps(payload).encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=90,
        )
        try:
            response = json.loads(result.stdout)
        except Exception:
            raise AssertionError(
                f"invoke {operation} produced non-JSON rc={result.returncode}: "
                f"{result.stdout[-800:]!r} {result.stderr[-500:]!r}"
            )
        return result.returncode, response

    def ok_invoke(self, operation, payload, request_id):
        code, response = self.invoke(operation, payload, request_id)
        if code != 0 or response.get("ok") is not True:
            raise AssertionError(f"{operation} failed rc={code}: {json.dumps(response)[:1500]}")
        return response["result"]

    def fail_invoke(self, operation, payload, request_id, expected_code, exits=(), kind=None, path=None):
        code, response = self.invoke(operation, payload, request_id)
        error = response.get("error") or {}
        self.check(
            f"{operation} fails with {expected_code} ({request_id})",
            response.get("ok") is False
            and error.get("code") == expected_code
            and (not exits or code in exits)
            and (kind is None or error.get("kind") == kind)
            and (path is None or error.get("path") == path),
            {"rc": code, "response": response},
        )
        return error

    def resource(self, kind, identifier):
        return cli.ok_call(self.config, ["resources", "get", kind, identifier])["resource"]

    def run_resource(self, run_id):
        return self.resource("checkpointRun", run_id)

    def assert_pointer(self, run_id, plan_id, plan_digest, generation, label=""):
        run = self.run_resource(run_id)
        self.check(
            f"{label} run pointer is {plan_id} generation {generation}",
            run.get("planId") == plan_id
            and run.get("planDigest") == plan_digest
            and run.get("currentGeneration") == generation,
            {key: run.get(key) for key in ["planId", "planDigest", "currentGeneration", "state"]},
        )
        return run

    def security_evidence(self):
        security = {}
        for node in ["coordinator", *prod.WORKERS]:
            security[node] = cli.ok_call(
                self.configs[node], ["resources", "get", "security", node]
            )["resource"]
        self.check(
            "all four production nodes report production mode, mutual TLS and management TLS, non-loopback",
            all(
                item.get("deploymentMode") == "production"
                and item.get("controlMutualTls") is True
                and item.get("managementTls") is True
                and item.get("loopbackAllowed") is False
                for item in security.values()
            ),
            security,
        )
        self.details["security"] = security
        self.details["addresses"] = {
            "coordinator": f"{self.hosts['coordinator'][0]}:18501",
            "control": f"{self.hosts['coordinator'][0]}:18502",
            **{name: f"{self.hosts[name][0]}:18501" for name in prod.WORKERS},
        }

    # ---------------------------------------------------------------- F20 flow
    def open_input(self, run_id, plan_id):
        return {
            "runId": run_id,
            "planId": plan_id,
            "participants": [
                {"id": "src", "kind": "source"},
                {"id": "agg", "kind": "operator"},
                {"id": "out", "kind": "sink"},
            ],
        }

    def migration_input(self, run_id, from_plan, to_plan, target_digest, generation, manifest):
        return {
            "runId": run_id,
            "migration": {
                "fromPlanId": from_plan,
                "toPlanId": to_plan,
                "targetDigest": target_digest,
                "generation": generation,
                "manifestDigest": manifest,
            },
        }

    def snapshot_state(self, run_id, generation, checkpoint, total):
        result = self.ok_invoke(
            "checkpoints.snapshot",
            {
                "runId": run_id,
                "generation": generation,
                "checkpointId": checkpoint,
                "participantId": "agg",
                "state": migration_state_snapshot(total, total),
            },
            f"f20p-snap-{run_id}-{generation}-{checkpoint}",
        )
        self.check(
            f"shared snapshot {run_id}@{checkpoint} created",
            result.get("created") is True and len(result.get("digest", "")) == 64,
            result,
        )
        return result["digest"]

    def prepare_source(self, run_id, generation, checkpoint, pos):
        result = self.ok_invoke(
            "checkpoints.prepare",
            {
                "runId": run_id,
                "generation": generation,
                "checkpointId": checkpoint,
                "participantId": "src",
                "position": {"binlog": "mysql-bin.000010", "pos": pos},
            },
            f"f20p-prep-src-{run_id}-{checkpoint}",
        )
        self.check(
            f"source position prepared for {run_id}@{checkpoint}",
            result.get("alreadyPrepared") is False,
            result,
        )

    def prepare_operator(self, run_id, generation, checkpoint, digest):
        result = self.ok_invoke(
            "checkpoints.prepare",
            {
                "runId": run_id,
                "generation": generation,
                "checkpointId": checkpoint,
                "participantId": "agg",
                "snapshotDigest": digest,
            },
            f"f20p-prep-agg-{run_id}-{checkpoint}",
        )
        self.check(
            f"operator snapshot prepared for {run_id}@{checkpoint}",
            result.get("alreadyPrepared") is False,
            result,
        )

    def prepare_sink(self, run_id, generation, checkpoint, txn):
        result = self.ok_invoke(
            "checkpoints.prepare",
            {
                "runId": run_id,
                "generation": generation,
                "checkpointId": checkpoint,
                "participantId": "out",
                "outputHandle": {"target": "doris-orders", "transaction": txn},
            },
            f"f20p-prep-out-{run_id}-{checkpoint}",
        )
        self.check(
            f"sink output prepared for {run_id}@{checkpoint}",
            result.get("alreadyPrepared") is False
            and result.get("state") == "prepared"
            and len(result.get("outputHandles", [])) == 1,
            result,
        )
        return result["outputHandles"][0]

    def resolve(self, run_id, generation, checkpoint):
        result = self.ok_invoke(
            "checkpoints.resolve",
            {"runId": run_id, "generation": generation, "checkpointId": checkpoint},
            f"f20p-resolve-{run_id}-{checkpoint}",
        )
        self.check(
            f"checkpoint {run_id}@{checkpoint} resolves to commit",
            result.get("state") == "committed"
            and result.get("decision") == "commit"
            and result.get("created") is True,
            result,
        )
        return result

    def ack(self, run_id, generation, checkpoint, handle_id):
        result = self.ok_invoke(
            "checkpoints.ackOutput",
            {
                "runId": run_id,
                "generation": generation,
                "handleId": handle_id,
                "outcome": "committed",
            },
            f"f20p-ack-{run_id}-{checkpoint}",
        )
        self.check(
            f"output {handle_id} acknowledged at generation {generation}",
            result.get("state") == "committed"
            and result.get("alreadyAcknowledged") is False,
            result,
        )

    def f20_scenario(self):
        # Install the two real WASM example plugin builds used by F20.
        for name, version in [("normalize", "0.1.0"), ("normalize-v2", "0.2.0")]:
            installed = self.ok_invoke(
                "plugins.install",
                {"path": str(ROOT / "examples/plugins" / name)},
                f"f20p-install-{name}",
            )
            self.check(
                f"installed example plugin {name} {version}",
                installed.get("created") is True
                and installed.get("plugin", {}).get("version") == version
                and installed.get("plugin", {}).get("id") == "org.flowra.example.normalize",
                installed,
            )
            self.plugins[name] = installed["plugin"]
        normalize, normalize_v2 = self.plugins["normalize"], self.plugins["normalize-v2"]
        self.check(
            "normalize 0.1.0 and 0.2.0 share one plugin id with distinct digests",
            normalize["id"] == normalize_v2["id"]
            and normalize["version"] != normalize_v2["version"]
            and normalize["digest"] != normalize_v2["digest"],
            {"v1": normalize, "v2": normalize_v2},
        )

        def publish(label, plan, request_id):
            published = self.ok_invoke("plans.publish", plan, request_id)
            self.check(
                f"plan {label} published as {published.get('planId')}",
                published.get("created") is True,
                published,
            )
            return published

        v1 = publish("v1", migration_plan(MIGRATION_TASK, "0.1.0"), "f20p-publish-v1")
        v2 = publish("v2", migration_plan(MIGRATION_TASK, "0.2.0"), "f20p-publish-v2")
        rewired = publish("rewired", rewired_plan(MIGRATION_TASK, "0.2.0"), "f20p-publish-rewired")
        other = publish(
            "other-task", migration_plan("orders-migrate-other", "0.2.0"), "f20p-publish-other"
        )
        changed = publish(
            "stateful-change",
            stateful_changed_plan(MIGRATION_TASK, "0.2.0"),
            "f20p-publish-stateful",
        )
        self.plans = {
            "v1": v1,
            "v2": v2,
            "rewired": rewired,
            "other": other,
            "changed": changed,
        }
        self.check(
            "compatible v1/v2 keep task, state identity, edges and outputs while pinning distinct plugin digests",
            v1["planId"] == "orders-migrate@1"
            and v2["planId"] == "orders-migrate@2"
            and v1["taskId"] == v2["taskId"]
            and v1["stateIdentity"] == v2["stateIdentity"]
            and v1["edges"] == v2["edges"]
            and v1["outputs"] == v2["outputs"]
            and v1["digest"] != v2["digest"]
            and rewired["outputs"] != v1["outputs"]
            and other["taskId"] != v1["taskId"]
            and changed["digest"] not in (v1["digest"], v2["digest"]),
            {"v1": v1["planId"], "v2": v2["planId"]},
        )
        norm_v1 = next(node for node in v1["nodes"] if node["id"] == "norm")
        norm_v2 = next(node for node in v2["nodes"] if node["id"] == "norm")
        self.check(
            "published plans pin the normalize plugin versions and artifact digests",
            norm_v1["plugin"]["version"] == "0.1.0"
            and norm_v2["plugin"]["version"] == "0.2.0"
            and norm_v1["plugin"]["digest"] == normalize["digest"]
            and norm_v2["plugin"]["digest"] == normalize_v2["digest"]
            and norm_v1["stateId"] == norm_v2["stateId"] == f"{MIGRATION_TASK}/norm"
            and norm_v1["stateful"] is False
            and norm_v2["stateful"] is False,
            {"norm_v1": norm_v1, "norm_v2": norm_v2},
        )
        self.details["plans"] = {
            key: {
                "planId": value["planId"],
                "digest": value["digest"],
                "taskId": value["taskId"],
                "stateIdentity": value["stateIdentity"],
            }
            for key, value in self.plans.items()
        }
        self.details["plugins"] = self.plugins

        v1_id, v1_digest = v1["planId"], v1["digest"]
        v2_id, v2_digest = v2["planId"], v2["digest"]
        rewired_id, rewired_digest = rewired["planId"], rewired["digest"]
        other_id, other_digest = other["planId"], other["digest"]
        changed_id, changed_digest = changed["planId"], changed["digest"]

        # Open run-1 under v1 and commit checkpoint 1 up to the pending output.
        opened = self.ok_invoke(
            "checkpoints.open", self.open_input("run-1", v1_id), "f20p-open-run-1"
        )
        self.check(
            "checkpoint run opened under pinned plan v1",
            opened.get("planId") == v1_id
            and opened.get("planDigest") == v1_digest
            and opened.get("currentGeneration") == 1,
            opened,
        )
        started = self.ok_invoke(
            "checkpoints.start",
            {"runId": "run-1", "generation": 1},
            "f20p-start-run-1-1",
        )
        self.check(
            "checkpoint 1 started at generation 1",
            started.get("checkpointId") == 1 and started.get("generation") == 1,
            started,
        )
        self.uploaded_digest = self.snapshot_state("run-1", 1, 1, 100)
        self.prepare_source("run-1", 1, 1, 100)
        self.prepare_operator("run-1", 1, 1, self.uploaded_digest)
        handle = self.prepare_sink("run-1", 1, 1, "txn-1")
        handle_id = handle["handleId"]
        resolved = self.resolve("run-1", 1, 1)
        self.manifest_digest = resolved["manifestDigest"]
        self.check(
            "committed manifest 1 binds v1 and keeps the uploaded snapshot digest",
            resolved["manifest"].get("planId") == v1_id
            and resolved["manifest"].get("planDigest") == v1_digest
            and len(self.manifest_digest) == 64,
            resolved["manifest"],
        )

        # Pending output blocks migration and changes nothing.
        self.fail_invoke(
            "checkpoints.migrate",
            self.migration_input(
                "run-1", v1_id, v2_id, v2_digest, 1, self.manifest_digest
            ),
            "f20p-migrate-pending-output",
            "migration_blocked",
            exits=(1,),
            kind="conflict",
        )
        self.assert_pointer("run-1", v1_id, v1_digest, 1, "pending output leaves")
        self.ack("run-1", 1, 1, handle_id)
        run = self.assert_pointer("run-1", v1_id, v1_digest, 1, "after ack")
        self.check(
            "run-1 is Ready with checkpoint 1 after ack",
            run.get("state") == "Ready"
            and run.get("lastCommittedCheckpoint") == 1
            and run.get("checkpointCount") == 1
            and run.get("pendingOutputHandles") == 0,
            run,
        )

        # Another run with a preparing checkpoint blocks only its own migration.
        self.ok_invoke("checkpoints.open", self.open_input("run-2", v1_id), "f20p-open-run-2")
        preparing = self.ok_invoke(
            "checkpoints.start",
            {"runId": "run-2", "generation": 1},
            "f20p-start-run-2-1",
        )
        self.check(
            "run-2 opened and checkpoint 1 preparing",
            preparing.get("checkpointId") == 1,
            preparing,
        )
        self.fail_invoke(
            "checkpoints.migrate",
            self.migration_input(
                "run-2", v1_id, v2_id, v2_digest, 1, self.manifest_digest
            ),
            "f20p-migrate-preparing",
            "migration_blocked",
            exits=(1,),
            kind="conflict",
        )
        self.assert_pointer("run-2", v1_id, v1_digest, 1, "preparing leaves")
        self.check(
            "active preparing checkpoint 1 is retained on run-2",
            self.run_resource("run-2").get("activeCheckpoint") == 1,
            self.run_resource("run-2").get("activeCheckpoint"),
        )

        # Negative compatibility/target/manifest queries leave run-1 untouched.
        negatives = [
            (
                "rewired-edges",
                v1_id,
                rewired_id,
                rewired_digest,
                self.manifest_digest,
                "incompatible_savepoint",
                (2,),
                "invalid",
                None,
            ),
            (
                "other-task",
                v1_id,
                other_id,
                other_digest,
                self.manifest_digest,
                "incompatible_savepoint",
                (2,),
                "invalid",
                None,
            ),
            (
                "stateful-node-change",
                v1_id,
                changed_id,
                changed_digest,
                self.manifest_digest,
                "incompatible_savepoint",
                (2,),
                "invalid",
                None,
            ),
            (
                "wrong-target-digest",
                v1_id,
                v2_id,
                rewired_digest,
                self.manifest_digest,
                "incompatible_savepoint",
                (2,),
                "invalid",
                None,
            ),
            (
                "wrong-manifest-digest",
                v1_id,
                v2_id,
                v2_digest,
                "0" * 64,
                "savepoint_mismatch",
                (1,),
                None,
                None,
            ),
            (
                "alias-from",
                "orders-migrate@01",
                v2_id,
                v2_digest,
                self.manifest_digest,
                "plan_not_found",
                (1,),
                None,
                "/migration/fromPlanId",
            ),
            (
                "alias-to",
                v1_id,
                "orders-migrate@02",
                v2_digest,
                self.manifest_digest,
                "plan_not_found",
                (1,),
                None,
                "/migration/toPlanId",
            ),
        ]
        for label, source, target, digest, manifest, code, exits, kind, path in negatives:
            self.fail_invoke(
                "checkpoints.migrate",
                self.migration_input("run-1", source, target, digest, 1, manifest),
                f"f20p-migrate-{label}",
                code,
                exits=exits,
                kind=kind,
                path=path,
            )
            self.assert_pointer("run-1", v1_id, v1_digest, 1, f"after {label}")

        # Positive compatible migration.
        moved = self.ok_invoke(
            "checkpoints.migrate",
            self.migration_input("run-1", v1_id, v2_id, v2_digest, 1, self.manifest_digest),
            "f20p-migrate-run-1-v1-to-v2",
        )
        restore = moved.get("restore", {})
        self.check(
            "compatible v1->v2 migration returns clean action, generation 2 and the same immutable manifest/objects",
            moved.get("action") == "clean"
            and moved.get("previousGeneration") == 1
            and moved.get("generation") == 2
            and moved.get("abortedCheckpointId") is None
            and moved.get("pendingOutputs") == []
            and moved.get("abortedHandles") == []
            and restore.get("checkpointId") == 1
            and restore.get("manifestDigest") == self.manifest_digest
            and restore.get("snapshots", [{}])[0].get("digest") == self.uploaded_digest
            and restore.get("positions")
            == [{"participantId": "src", "position": {"binlog": "mysql-bin.000010", "pos": 100}}]
            and restore.get("manifest", {}).get("planId") == v1_id
            and restore.get("manifest", {}).get("planDigest") == v1_digest
            and restore.get("outputHandles", [{}])[0].get("handleId") == handle_id
            and restore.get("outputHandles", [{}])[0].get("state") == "committed",
            moved,
        )
        self.details["migration"] = {
            "previousGeneration": moved.get("previousGeneration"),
            "generation": moved.get("generation"),
            "action": moved.get("action"),
            "manifestDigest": self.manifest_digest,
            "snapshotDigest": self.uploaded_digest,
            "checkpointId": restore.get("checkpointId"),
            "manifestPlanId": restore.get("manifest", {}).get("planId"),
            "outputHandleId": handle_id,
        }
        run = self.assert_pointer("run-1", v2_id, v2_digest, 2, "migrated")
        self.check(
            "migrated run keeps task/state identity and Ready state at generation 2",
            run.get("state") == "Ready"
            and run.get("taskId") == v1["taskId"]
            and run.get("stateIdentity") == v1["stateIdentity"]
            and run.get("lastCommittedCheckpoint") == 1
            and run.get("checkpointCount") == 1
            and run.get("pendingOutputHandles") == 0,
            run,
        )
        checkpoint = self.resource("checkpoint", "run-1@1")
        snapshot = self.resource("snapshot", self.uploaded_digest)
        self.check(
            "immutable manifest 1 still names v1 while snapshot state is readable",
            checkpoint.get("state") == "committed"
            and checkpoint.get("manifestDigest") == self.manifest_digest
            and checkpoint.get("manifest", {}).get("planId") == v1_id
            and snapshot.get("state") == migration_state_snapshot(100, 100),
            {"checkpoint": checkpoint.get("manifestDigest"), "snapshot": snapshot.get("state")},
        )

        # Every old-generation write path must be fenced.
        for operation, payload in [
            (
                "checkpoints.start",
                {"runId": "run-1", "generation": 1},
            ),
            (
                "checkpoints.snapshot",
                {
                    "runId": "run-1",
                    "generation": 1,
                    "checkpointId": 2,
                    "participantId": "agg",
                    "state": migration_state_snapshot(999, 999),
                },
            ),
            (
                "checkpoints.prepare",
                {
                    "runId": "run-1",
                    "generation": 1,
                    "checkpointId": 2,
                    "participantId": "src",
                    "position": {"pos": 999},
                },
            ),
            (
                "checkpoints.resolve",
                {"runId": "run-1", "generation": 1, "checkpointId": 2},
            ),
            (
                "checkpoints.ackOutput",
                {
                    "runId": "run-1",
                    "generation": 1,
                    "handleId": handle_id,
                    "outcome": "committed",
                },
            ),
        ]:
            self.fail_invoke(
                operation,
                payload,
                f"f20p-stale-{operation.replace('.', '-')}",
                "stale_generation",
                exits=(1,),
                kind="conflict",
            )
        self.assert_pointer("run-1", v2_id, v2_digest, 2, "after old-generation writes")
        self.fail_invoke(
            "checkpoints.migrate",
            self.migration_input("run-1", v1_id, v2_id, v2_digest, 1, self.manifest_digest),
            "f20p-migrate-replay-old-generation",
            "stale_generation",
            exits=(1,),
            kind="conflict",
        )
        self.fail_invoke(
            "checkpoints.migrate",
            self.migration_input("run-1", v1_id, v2_id, v2_digest, 2, self.manifest_digest),
            "f20p-migrate-retargeted-at-generation-2",
            "migration_blocked",
            exits=(1,),
            kind="conflict",
        )
        self.assert_pointer("run-1", v2_id, v2_digest, 2, "after replay/retarget attempts")

        # Coordinator restart: the migrated pointer, immutable manifest and
        # snapshot survive the shared store; the new generation remains usable.
        proc = self.nodes["coordinator"]
        proc.kill()
        proc.wait(timeout=10)
        self.start("coordinator")
        self.wait_until(
            lambda: len(cli.ok_call(self.config, ["resources", "list", "node"])["items"]) == 3,
            40,
            "three workers reconnect after coordinator restart",
        )
        run = self.assert_pointer("run-1", v2_id, v2_digest, 2, "after coordinator restart")
        checkpoint = self.resource("checkpoint", "run-1@1")
        snapshot = self.resource("snapshot", self.uploaded_digest)
        self.check(
            "Coordinator restart preserves migrated v2 pointer, immutable v1 manifest and snapshot",
            run.get("state") == "Ready"
            and checkpoint.get("manifest", {}).get("planId") == v1_id
            and checkpoint.get("manifestDigest") == self.manifest_digest
            and snapshot.get("state") == migration_state_snapshot(100, 100),
            {"run": run.get("planId"), "manifest": checkpoint.get("manifest", {}).get("planId")},
        )
        self.details["coordinatorRestart"] = {"workersOnline": 3, "runPlanId": run.get("planId")}

        # Checkpoint 2 commits under v2/generation 2 after the restart.
        started = self.ok_invoke(
            "checkpoints.start",
            {"runId": "run-1", "generation": 2},
            "f20p-start-run-1-2",
        )
        self.check(
            "checkpoint 2 starts at migrated generation 2",
            started.get("checkpointId") == 2 and started.get("generation") == 2,
            started,
        )
        self.uploaded_digest2 = self.snapshot_state("run-1", 2, 2, 200)
        self.check(
            "checkpoint 2 snapshot digest differs from checkpoint 1",
            self.uploaded_digest2 != self.uploaded_digest,
            self.uploaded_digest2,
        )
        self.prepare_source("run-1", 2, 2, 200)
        self.prepare_operator("run-1", 2, 2, self.uploaded_digest2)
        handle2 = self.prepare_sink("run-1", 2, 2, "txn-2")
        resolved2 = self.resolve("run-1", 2, 2)
        self.check(
            "checkpoint 2 manifest pins v2 at generation 2",
            resolved2["manifest"].get("planId") == v2_id
            and resolved2["manifest"].get("planDigest") == v2_digest
            and resolved2["manifest"].get("generation") == 2,
            resolved2["manifest"],
        )
        self.ack("run-1", 2, 2, handle2["handleId"])
        run = self.assert_pointer("run-1", v2_id, v2_digest, 2, "after checkpoint 2")
        self.check(
            "run-1 is Ready with checkpoints 1 and 2 under v2/generation 2",
            run.get("state") == "Ready"
            and run.get("lastCommittedCheckpoint") == 2
            and run.get("checkpointCount") == 2,
            run,
        )
        self.details["postMigrationCheckpoint"] = {
            "checkpointId": 2,
            "generation": resolved2["manifest"].get("generation"),
            "planId": resolved2["manifest"].get("planId"),
            "snapshotDigest": self.uploaded_digest2,
        }
        # run-2 is still preparing under v1 and unaffected by run-1 migration.
        run2 = self.assert_pointer("run-2", v1_id, v1_digest, 1, "run-2 after run-1 migration")
        self.check(
            "run-2 remains pinned to v1 with its preparing checkpoint untouched",
            run2.get("activeCheckpoint") == 1,
            run2.get("activeCheckpoint"),
        )

        # Plan pinning remains readable after installing v2 and migration.
        plan_v1 = self.resource("plan", v1_id)
        plan_v2 = self.resource("plan", v2_id)
        self.check(
            "published v1/v2 plan records remain pinned to their original plugin digests",
            plan_v1.get("digest") == v1_digest
            and plan_v2.get("digest") == v2_digest
            and plan_v1.get("version") == 1
            and plan_v2.get("version") == 2,
            {"v1": plan_v1.get("digest"), "v2": plan_v2.get("digest")},
        )

        # Stream-worker boundary: stream run rows live in flowra_io and are not
        # checkpoint runs; the plan cannot be changed in place.
        self.stream_boundary(v1_id, v2_id, v2_digest)

    # ------------------------------------------------------- stream boundary
    def wait_stream(self, stream, predicate, label, seconds=40):
        self.wait_until(
            lambda: (lambda raw: raw is not None and predicate(json.loads(raw)))(
                self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'").strip()
            ),
            seconds,
            f"{stream}: {label}",
        )

    def stream_boundary(self, v1_id, v2_id, v2_digest):
        print("[f20-prod] stream boundary scenario", flush=True)
        stream = "orders_stream"
        stream_config = {
            "profile": "worker",
            "sql": "SELECT region, SUM(amount) FROM orders GROUP BY region",
            "sql_key": "id",
            "action": "run",
            "session_mode": "continuous-v1",
            "generation": 1,
            "units": 1,
            "unit": 0,
            "run_ms": 1000,
            "poll_ms": 50,
            "page_rows": 10,
        }

        def submit(job_id, worker, config):
            job = {
                "jobId": job_id,
                "plugin": dict(self.plugin),
                "operation": "snapshot",
                "input": {"snapshotId": stream},
                "placement": {"mode": "required", "workerIds": [worker]},
                "perUnit": {"slots": 1, "cpuMillis": 1000, "memoryMiB": 512},
                "config": config,
                "timeoutMs": 30000,
            }
            return cli.ok_invoke(self.config, "jobs.submit", job)["run_id"]

        def run_state(run_id, desired, seconds=40):
            return self.wait_run_state(run_id, desired, seconds)

        def cancel(run_id):
            try:
                cli.invoke(self.config, "jobs.cancel", {"runId": run_id})
            except Exception:
                pass
            try:
                self.wait_run_state(run_id, ("Cancelled", "Failed", "Completed"), 20)
            except Exception:
                pass

        self.pg("sales", "INSERT INTO public.orders VALUES (1,'east',100)")
        run_a = submit("f20-stream-a", "worker-a", stream_config)
        run_state(run_a, ("Running",), 40)
        self.wait_stream(stream, lambda state: state["next"] == 1 and state["sent"] == 1, "one stream input")
        before = self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'").strip()
        outbox_before = int(
            self.pg(
                "stage", f"SELECT count(*) FROM flowra_io.stream_outputs WHERE stream='{stream}'"
            ).strip()
        )
        # checkpoints.migrate cannot reinterpret a stream run row.
        self.fail_invoke(
            "checkpoints.migrate",
            self.migration_input(stream, v1_id, v2_id, v2_digest, 1, self.manifest_digest),
            "f20p-migrate-stream-row",
            "run_not_found",
        )
        after = self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'").strip()
        self.check(
            "checkpoints.migrate does not touch stream_runs rows (run_not_found, state unchanged)",
            before == after and outbox_before == 1,
            {"sameState": before == after, "outputs": outbox_before},
        )
        cancel(run_a)
        self.wait_until(
            lambda: int(
                self.pg(
                    "stage", "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND granted"
                ).strip()
            )
            == 0,
            20,
            "stream lock released",
        )
        changed = dict(
            stream_config,
            sql="SELECT region, SUM(id) FROM orders GROUP BY region",
        )
        run_b = submit("f20-stream-changed-plan", "worker-b", changed)
        rejected = run_state(run_b, ("Failed", "Completed", "Cancelled"), 30)
        self.check(
            "stream-worker rejects an in-place plan change on the existing stream with stream_plan_mismatch",
            rejected.get("state") == "Failed"
            and "stream_plan_mismatch" in json.dumps(rejected, ensure_ascii=False),
            rejected,
        )
        unchanged = self.pg("stage", f"SELECT body FROM flowra_io.stream_runs WHERE stream='{stream}'").strip()
        outbox_after = int(
            self.pg(
                "stage", f"SELECT count(*) FROM flowra_io.stream_outputs WHERE stream='{stream}'"
            ).strip()
        )
        self.check(
            "rejected stream plan change leaves stream_runs state and outbox untouched",
            unchanged == before and outbox_after == outbox_before,
            {"sameState": unchanged == before, "outputs": outbox_after},
        )
        self.details["streamBoundary"] = {
            "stream": stream,
            "runA": run_a,
            "runB": run_b,
            "migrateStreamRow": "run_not_found",
            "changedPlan": rejected.get("error"),
            "stateHash": hashlib.sha256(before.encode()).hexdigest(),
            "outputs": outbox_after,
        }

    # --------------------------------------------------------------- summary
    def f20_summary(self):
        binaries = {}
        for name in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
            path = BIN / name
            if path.is_file():
                binaries[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        return {
            "ok": True,
            "checks": self.checks,
            "topology": {
                "coordinators": 1,
                "workers": 3,
                "workerNames": prod.WORKERS,
                "simulation": "Docker bridge network namespaces on one WSL2 host",
                "network": self.notes.get("network"),
                "production": True,
                "controlMutualTls": True,
                "managementTls": True,
                "nativePolicySigned": True,
                "plugin": self.artifacts.get("plugin"),
                "policy": self.artifacts.get("policy"),
                "rustfsImage": self.notes.get("rustfsImage"),
                "rustfsImageId": self.notes.get("rustfsImageId"),
            },
            "artifacts": {
                "binaries": binaries,
                "plugins": self.plugins,
                "plans": self.plans,
            },
            "sharedStorage": {
                "metadataTables": self.notes.get("sharedMetadataTables"),
                "runtimeRecords": self.notes.get("sharedRuntimeRecords"),
                "s3Listing": self.notes.get("s3Listing"),
            },
            "security": self.details.get("security"),
            "migration": self.details.get("migration"),
            "coordinatorRestart": self.details.get("coordinatorRestart"),
            "postMigrationCheckpoint": self.details.get("postMigrationCheckpoint"),
            "streamBoundary": self.details.get("streamBoundary"),
            "durationSeconds": self.notes.get("durationSeconds"),
        }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--delegated", action="store_true")
    parser.parse_args()
    if os.name == "nt":
        raise SystemExit("run inside WSL/Linux where Docker and systemd are available")
    for needed in ["flowra", "flowra-coordinator", "flowra-worker", "flowra-stream-worker"]:
        if not (BIN / needed).is_file():
            raise SystemExit(f"missing Linux binary {BIN / needed}")
    root = Path(tempfile.mkdtemp(prefix="flowra-f20-prod-"))
    topology = F20Topology(root)
    summary = {"ok": False, "checks": []}
    try:
        print(
            f"[f20-prod] bin={BIN} cgroupRoot={os.environ.get('FLOWRA_CGROUP_ROOT')} shared=1",
            flush=True,
        )
        topology.run()
        summary = topology.f20_summary()
        print(
            json.dumps(
                {
                    "ok": True,
                    "checks": len(topology.checks),
                    "durationSeconds": summary.get("durationSeconds"),
                }
            ),
            flush=True,
        )
    except Exception as error:
        summary = {
            "ok": False,
            "error": repr(error),
            "checks": topology.checks,
            "details": topology.details,
        }
        raise
    finally:
        if SUMMARY_PATH:
            Path(SUMMARY_PATH).write_text(json.dumps(summary, indent=1, default=str) + "\n")
        if KEEP:
            print(f"[f20-prod] workspace kept at {root}", flush=True)
        else:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    main()

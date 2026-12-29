#!/usr/bin/env bash
# Run inside a dedicated systemd service with Delegate=yes, as the test user.
set -euo pipefail
relative=$(sed -n 's/^0:://p' /proc/self/cgroup)
[[ "$relative" == /* && "$relative" != "/" ]]
export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"
mkdir "$FLOWRA_CGROUP_ROOT/harness"
echo "$$" > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"
echo "+cpu +memory +io" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"
if [[ "${1:-}" == "stream-worker" ]]; then
    export FLOWRA_TEST_SCHEDULED=yes
    exec python3 -Bu scripts/test_stream_worker.py
fi
if [[ "${1:-}" == "p01b" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/bench_p01b.py rust
fi
if [[ "${1:-}" == "p11" || "${1:-}" == "p12" || "${1:-}" == "p12_faults" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu "scripts/test_${1}_cluster.py"
fi
if [[ "${1:-}" == "p10" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_p10_cluster.py
fi
if [[ "${1:-}" == "p09-rolling" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_p09_rolling.py
fi
if [[ "${1:-}" == "p09-storage" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_p09_storage.py
fi
if [[ "${1:-}" == "p09" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_p09_cluster.py
fi
if [[ "${1:-}" == "p07" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_p07_cluster.py
fi
if [[ "${1:-}" == "p06" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -B scripts/test_p06_sync.py
fi
if [[ "${1:-}" == "kafka-managed" ]]; then
    export FLOWRA_P05_RELEASE=1 FLOWRA_P05_SKIP_BUILD=1
    exec python3 -Bu scripts/test_kafka_export_cluster.py
fi
cargo +stable test --locked --workspace

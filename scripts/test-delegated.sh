#!/usr/bin/env bash
# Run inside a dedicated systemd service with Delegate=yes, as the test user.
set -euo pipefail
relative=$(sed -n 's/^0:://p' /proc/self/cgroup)
[[ "$relative" == /* && "$relative" != "/" ]]
export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"
mkdir "$FLOWRA_CGROUP_ROOT/harness"
echo "$$" > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"
echo "+cpu +memory +io" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"
cargo +stable test --locked --workspace

#!/usr/bin/env bash
# F22 dedicated cgroup-delegated runner. Run inside systemd-run -p Delegate=yes.
set -euo pipefail
relative=$(sed -n 's/^0:://p' /proc/self/cgroup)
[[ "$relative" == /* && "$relative" != "/" ]]
export FLOWRA_CGROUP_ROOT="/sys/fs/cgroup$relative"
mkdir -p "$FLOWRA_CGROUP_ROOT/harness"
echo "$$" > "$FLOWRA_CGROUP_ROOT/harness/cgroup.procs"
echo "+cpu +memory +io" > "$FLOWRA_CGROUP_ROOT/cgroup.subtree_control"
export FLOWRA_P05_RELEASE="${FLOWRA_P05_RELEASE:-1}"
export FLOWRA_P05_SKIP_BUILD="${FLOWRA_P05_SKIP_BUILD:-1}"
exec python3 -Bu scripts/test_f22_zones.py

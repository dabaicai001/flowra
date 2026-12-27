#!/usr/bin/env bash
# Failure-path checks for the textfile adapter only. The real viewer and scrape
# round trip run separately in test_p11_cluster.py.
set -euo pipefail
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
export FLOWRA_CONFIG=fixture FLOWRA_IDENTITY=monitor PATH="$tmp:$PATH"
cat > "$tmp/flowra" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
[[ "$*" == "--timeout-ms 10000 invoke process.observe" ]]
jq -e '.syncIds == ["orders.t0","orders.t1"]' >/dev/null
case "$RESPONSE" in
  failure) exit 4 ;;
  invalid) printf 'incomplete' ;;
  denied) printf '{"ok":false}' ;;
  empty) printf '{"ok":true,"result":{"prometheus":""}}' ;;
  valid) jq -cn --arg metrics $'flowra_sample_timestamp_seconds{node="a"} 100\n# HELP flowra_sample_timestamp_seconds Sample timestamp.\n# HELP flowra_ready Node readiness.\nflowra_ready{node="a"} 1\n' \
      '{ok:true,result:{nodeId:"a",ready:true,prometheus:$metrics}}' ;;
esac
EOF
chmod 0700 -- "$tmp/flowra"
out="$tmp/a.prom"
printf 'previous sample\n' > "$out"
for kind in failure invalid denied empty; do
    if RESPONSE=$kind bash ops/collect.sh "$out" orders.t0 orders.t1 2>/dev/null; then
        echo "collector unexpectedly accepted $kind" >&2
        exit 1
    fi
    [[ $(cat "$out") == "previous sample" ]]
    ! compgen -G "$out.*" >/dev/null || exit 1
done
RESPONSE=valid bash ops/collect.sh "$out" orders.t0 orders.t1 |
    jq -e '.ready and .nodeId == "a" and (has("prometheus") | not)' >/dev/null
[[ $(stat -c %a "$out") == "640" ]]
grep -qx 'flowra_ready{node="a"} 1' "$out"
promtool check metrics < "$out"

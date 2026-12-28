#!/usr/bin/env bash
# Run under a per-target service timer. Only replace a complete, valid sample.
set -euo pipefail
umask 027
: "${FLOWRA_CONFIG:?}" "${FLOWRA_IDENTITY:?}"
output=${1:?expected textfile path ending in .prom}
[[ $output == *.prom ]]
shift
tmp=$(mktemp -- "$output.XXXXXX")
trap 'rm -f -- "$tmp"' EXIT
sample=$(jq -cn --args '{syncIds: $ARGS.positional}' -- "$@" |
    timeout 15s flowra --timeout-ms 10000 invoke process.observe)
jq -er 'select(.ok and (.result.prometheus | startswith("flowra_sample_timestamp_seconds{"))) | .result.prometheus' <<<"$sample" > "$tmp"
chmod 0640 -- "$tmp"
mv -fT -- "$tmp" "$output"
jq -c '.result | del(.prometheus)' <<<"$sample"

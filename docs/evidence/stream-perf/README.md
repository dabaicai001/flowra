# stream-perf evidence index (B2)

This directory is the archived evidence for the B2 stream performance baseline
(`scripts/bench_stream.py`). Narrative, method, results, limitations and
threshold suggestions are in [../../stream-perf.md](../../stream-perf.md).

## Main (final) run: attempt 5, 2026-12-29 14:22-14:25 +08:00

- `summary.json` — final run: candidate/binary hashes, topology, workload,
  per-round metrics, correctness checks, method and limits. `ok=true`, 18 checks.
- `rounds/warmup.json`, `rounds/steady-1.json`, `steady-2.json`, `steady-3.json`,
  `rounds/saturation.json` — raw per-row latency rows, monitor samples and
  resource samples for the final run.
- `environment.txt` / `environment.json`, `preflight.json`, `binaries.sha256`,
  `run.txt`, `idle-wsl-before-formal.txt` — final run environment and logs.
- `precleanup.json`, `host-idle-before-formal*.json`, `idle-before.json` —
  pre-run cleanup of 8 leftover Windows review Flowra processes and the
  host/WSL idle samples.

## Earlier attempts (kept for completeness, not cherry-picked)

- `attempts/formal-attempt-1/` — failed run (1,024-batch staging quota hit
  because the harness did not confirm outputs), failure note and debugcum
  reproduction/diagnostic. Raw rounds were not aggregated.
- `attempts/formal-attempt-2/` — complete run; saturation used unpaced
  500-row transactions but did not build a queue (post-producer 0.263 s);
  summary + note only, raw rounds removed to keep the archive small.
- `attempts/formal-attempt-3/` — complete run with single 6000-row burst;
  steady rounds tight; backlog metric under-counted (fixed later); summary + note only.
- `attempts/formal-attempt-4/` — complete run with burst saturation; steady
  P99/P95 tail jittered (P99 up to 1326 ms) and is retained as such;
  summary + note only.
- The main directory is attempt 5 (latest complete run), not the "best" run.
  See `docs/stream-perf.md` for the run-to-run range and limitations.

## Reproduce

From WSL2 (root, systemd, Docker; run after stopping other Flowra/test workloads):

```sh
cd /mnt/d/flowra
FLOWRA_P05_BIN_DIR=/root/flowra-f20-target/release \
  python3 -B scripts/bench_stream.py --profile formal \
  --out /mnt/d/flowra/docs/evidence/stream-perf
```

The script re-executes itself in `systemd-run -p Delegate=yes`; it creates only
`flowra-stream-perf-*` containers/networks and removes them on exit. Use
`--profile smoke` for a short correctness smoke; `debug*` profiles are for
development only and are not baseline evidence.

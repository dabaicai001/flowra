#!/usr/bin/env python3
"""Rebuild the checked-in example plugin artifacts for ../examples/plugins.

The `.wasm` files next to each example's plugin.toml are distributable plugin
artifacts, not ordinary build output. CI runs this script before tests so the
WASM sources and the installed catalog examples stay aligned.

Usage:
    python scripts/build_example_plugins.py
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TARGET = "wasm32-unknown-unknown"
PLUGINS = {
    "flowra-example-normalize": ("normalize", "flowra_example_normalize.wasm"),
    "flowra-example-normalize-v2": ("normalize-v2", "flowra_example_normalize_v2.wasm"),
    "flowra-example-synthetic-source": ("synthetic-source", "flowra_example_synthetic_source.wasm"),
}


def main() -> int:
    env = os.environ.copy()
    env.update(
        {
            "CARGO_PROFILE_RELEASE_OPT_LEVEL": "s",
            "CARGO_PROFILE_RELEASE_LTO": "true",
            "CARGO_PROFILE_RELEASE_CODEGEN_UNITS": "1",
            "CARGO_PROFILE_RELEASE_PANIC": "abort",
            "CARGO_PROFILE_RELEASE_STRIP": "symbols",
        }
    )
    command = [os.environ.get("CARGO", "cargo")]
    if toolchain := os.environ.get("CARGO_TOOLCHAIN"):
        command.append(f"+{toolchain}")
    command.extend(["build", "--locked", "--release", "--target", TARGET])
    for package in PLUGINS:
        command.extend(["-p", package])
    subprocess.run(command, cwd=ROOT, env=env, check=True)

    release = ROOT / "target" / TARGET / "release"
    for folder, artifact in PLUGINS.values():
        source = release / artifact
        destination = ROOT / "examples" / "plugins" / folder / "plugin.wasm"
        if not source.is_file():
            print(f"missing WASM output: {source}", file=sys.stderr)
            return 1
        shutil.copyfile(source, destination)
        print(f"{destination.relative_to(ROOT)} <- {artifact} ({destination.stat().st_size} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

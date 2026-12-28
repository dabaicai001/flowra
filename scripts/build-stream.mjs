// Package the Worker transform without checking a WASM binary into git.
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const target = resolve(root, process.env.CARGO_TARGET_DIR || "target");
execFileSync(process.env.CARGO || "cargo",
  ["build", "--locked", "--release", "--target", "wasm32-unknown-unknown", "-p", "flowra-stream"],
  { cwd: root, stdio: "inherit", env: { ...process.env, CARGO_PROFILE_RELEASE_LTO: "true",
    CARGO_PROFILE_RELEASE_OPT_LEVEL: "s", CARGO_PROFILE_RELEASE_STRIP: "symbols",
    CARGO_PROFILE_RELEASE_PANIC: "abort", CARGO_PROFILE_RELEASE_CODEGEN_UNITS: "1" } });
const dest = join(target, "packages", "stream-sum");
mkdirSync(dest, { recursive: true });
for (const f of ["plugin.toml", "schema.json"]) {
  copyFileSync(join(root,"connectors","stream-sum",f), join(dest, f));
}
copyFileSync(join(target, "wasm32-unknown-unknown", "release", "flowra_stream.wasm"), join(dest, "plugin.wasm"));
console.log(dest);

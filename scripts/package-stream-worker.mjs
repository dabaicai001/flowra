// Assemble a native package for the target Worker OS. Signing and distribution
// remain separate administrator operations. Never copy the vault into the bundle.
import { copyFileSync, mkdirSync } from "node:fs";
import { join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const target = resolve(root, process.env.CARGO_TARGET_DIR || "target");
const dir = resolve(process.argv[2] || join(target, "release"));
const dest = join(target, "packages", "stream-worker");
mkdirSync(dest, { recursive: true });
for (const file of ["plugin.toml", "schema.json"]) {
  copyFileSync(join(root, "connectors", "stream-worker-rust", file), join(dest, file));
}
copyFileSync(join(dir, "flowra-stream-worker" + (process.platform === "win32" ? ".exe" : "")), join(dest, "plugin.bin"));
console.log(dest);

// Package independent, version-pinned Rust WASM plugins for installation.
import { execFileSync } from "node:child_process";
import { mkdirSync, writeFileSync, copyFileSync } from "node:fs";
import { resolve, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = fileURLToPath(new URL("..", import.meta.url));
const target = resolve(root, process.env.CARGO_TARGET_DIR || "target");
const actions = [
  ["uppercase", "转大写", "将文本字段转换为大写，保留其余字段。"],
  ["lowercase", "转小写", "将文本字段转换为小写，保留其余字段。"],
  ["rename", "字段重命名", "更改字段名。目标字段已存在时停止。"],
  ["project", "提取字段", "只保留选中的字段。"],
  ["drop", "移除字段", "从每条记录移除选中的字段。"],
  ["filter", "按值筛选", "只保留文本字段与指定值完全相同的记录。"],
  ["distinct", "批内去重", "按字段去重，保留本批次第一次出现的记录。"],
  ["require", "非空检查", "遇到缺失、空值或空白字符串时报告行号。", true],
  ["unique", "唯一性检查", "遇到批内重复值时停止，并定位重复记录。", true],
  ["count", "记录计数", "返回本批次的记录数，空批次返回 0。", true],
  ["sum", "整数求和", "计算本批次的整数总和，拒绝非整数与溢出。", true],
];
for (const [key, name, description, action] of actions) {
  const env = { ...process.env, FLOWRA_OPERATOR:key, CARGO_PROFILE_RELEASE_LTO:"true",
    CARGO_PROFILE_RELEASE_OPT_LEVEL:"s", CARGO_PROFILE_RELEASE_STRIP:"symbols",
    CARGO_PROFILE_RELEASE_PANIC:"abort", CARGO_PROFILE_RELEASE_CODEGEN_UNITS:"1" };
  execFileSync(process.env.CARGO || "cargo",
    ["build", "--locked", "--release", "--target", "wasm32-unknown-unknown", "-p", "flowra-operators"],
    { cwd:root, stdio:"inherit", env });
  const dest = join(target,"packages","operators",key);
  mkdirSync(dest, { recursive:true });
  const fields = key === "count" ? [] : [{ key:"column", label:"输入字段", component:["uppercase","lowercase","filter"].includes(key) ? "column-select" : "text", required:true }];
  if (key === "rename") fields.push({ key:"output", label:"新字段名", component:"text", required:true });
  if (key === "filter") fields.push({ key:"value", label:"匹配文本", component:"text", required:true });
  const manifest = { id:"org.flowra.batch." + key, name, version:"1.0.1", type:"transform",
    category:action ? "行动" : "转换", description, sdk_version:1 };
  writeFileSync(join(dest,"plugin.toml"), "[plugin]\n" + Object.entries(manifest)
    .map(([k,v]) => k + " = " + JSON.stringify(v)).join("\n") + "\n");
  writeFileSync(join(dest,"schema.json"), JSON.stringify({fields}) + "\n");
  copyFileSync(join(target,"wasm32-unknown-unknown","release","flowra_operators.wasm"), join(dest,"plugin.wasm"));
}

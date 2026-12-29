// Index staged Git objects so file sizes and IDs stay identical across checkout settings.
import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { extname } from 'node:path';
import { fileURLToPath } from 'node:url';

process.chdir(fileURLToPath(new URL('../', import.meta.url)));
const args = process.argv.slice(2);
if (args.length && (args.length !== 1 || args[0] !== '--check')) {
  throw new Error('Usage: node scripts/index-evidence.mjs [--check]');
}

const root = 'docs/evidence/';
const manifest = root + 'index.json';
const overview = root + 'README.md';
const sections = {
  '候选复核和后续开发': {
    f14: '0.2 冻结复验与早期对照',
    p12c: 'P12 最终复核与偏差',
    'stream-worker': 'Worker 持续写入与接管',
    f16: 'Kafka 与 Doris',
    f18: 'PostgreSQL CDC',
    k01: 'Kafka 输出与按键镜像',
    'k01-managed': 'Kafka 托管整链与浏览器走查',
    f21: '分片迁移',
    f22: '容灾切换',
    f23: '权限、审计与回滚',
    'f17-fresh': '画布、SQL 与订单预览复验',
    'stream-e2e': '流式全链：Kafka→worker→Doris→settle',
    'stream-prod': '流式 production 拓扑基线（1C+3W）',
    'f23-roles': '角色权限矩阵与 R30 边界',
    'stream-faults': '流式故障与恢复语义（A5）',
    'stream-perf': '流式性能基线（B2）',
    'stream-scale': '流式扩缩容与状态迁移（A7）',
    'f20-prod': 'F20 生产拓扑迁移复核（A6）',
  },
  '生产整改与故障演练': {
    p00: '风险基线',
    p01: '宿主与资源隔离',
    'p01b-50': '轮询间隔对照',
    p02a: '存储适配器',
    p02b: '共享后端切换',
    p03: '通信与凭证',
    p04: 'Rust MySQL 源',
    p05: 'Rust MySQL 目标',
    p06a: '检查点决议',
    p06b: '调用时限',
    p06c: 'Studio 配对',
    p06d: 'Worker 代次',
    p06e: '事务栅栏',
    p06f: '单表故障恢复',
    'p06-timeout-fix': '超时修复回归摘要',
    p07: '多表与分片',
    'p07-studio': '多表任务界面',
    p08: '管理压力',
    p09: '主节点选举与切换',
    p10: '配额和回收',
    p11: '监控与恢复',
    p12: '准入检查',
    p12b: '隔离演练与早期复核',
  },
  '工作台、开发基线与历史原型': {
    'ui-01': '界面设计',
    ui02: 'UI-02 工作流、账号与按需加载',
    f06: 'Studio 节点与预览',
    f06a: '调度设置',
    f07: '0.1 集成验收',
    f08: '计划与状态',
    f09: '检查点协议',
    f10: 'MySQL 快照',
    f11: '增量续读',
    f13: '同步向导',
  },
};
const records = {
  p02a: 'p02', p06a: 'p06', 'p06-timeout-fix': 'f14', 'p07-studio': 'p07',
  'f17-fresh': 'f17', 'stream-e2e': 'stream-worker', 'stream-prod': 'stream-worker',
  'f23-roles': 'f23',
  k01: 'kafka-export',
  'k01-managed': 'kafka-export',
  'stream-faults': 'stream-worker',
  'stream-scale': 'stream-worker',
  'f20-prod': 'f20',
};
const groups = new Map();
for (const [section, entries] of Object.entries(sections)) {
  for (const [id, title] of Object.entries(entries)) {
    groups.set(id, { id, title, section, record: 'docs/' + (records[id] ?? id) + '.md', files: [] });
  }
}

function git(args, input) {
  return execFileSync('git', args, { encoding: 'utf8', input, maxBuffer: 16 * 1024 * 1024 });
}
const staged = git(['ls-files', '--stage', '-z', '--', root]).split('\0').filter(Boolean);
const trackedDocs = new Set(git(['ls-files', '-z', '--', 'docs/*.md']).split('\0'));
const files = [];
for (const line of staged) {
  const match = /^100644 ([a-f0-9]+) 0\t(.+)$/.exec(line);
  if (!match) throw new Error('Expected an ordinary staged file: ' + line);
  const [, gitBlob, path] = match;
  if (path === manifest || path === overview) continue;
  const id = path.slice(root.length).split('/')[0];
  if (!groups.has(id)) throw new Error('Add the evidence group to sections: ' + path);
  files.push({ id, path, gitBlob });
}
const sizes = git(['cat-file', '--batch-check=%(objectsize)'], files.map(f => f.gitBlob + '\n').join(''))
  .trim().split(/\r?\n/);
for (const [i, { id, path, gitBlob }] of files.entries()) {
  if (!/^\d+$/.test(sizes[i])) throw new Error('Missing object: ' + path);
  groups.get(id).files.push({ path, format: extname(path).slice(1), bytes: Number(sizes[i]), gitBlob });
}

function formats(items) {
  const counts = new Map();
  for (const { format } of items) counts.set(format, (counts.get(format) ?? 0) + 1);
  return [...counts].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)
    .map(([format, count]) => format.toUpperCase() + ' × ' + count).join(' · ');
}
const index = { schemaVersion: 1, fileCount: files.length, groups: [...groups.values()] };
const lines = [
  '# 测试数据与验收证据', '',
  '[文档中心](../README.md) · [预发布评审](../release-readiness.md) · [机器清单](index.json)', '',
  `共 **${files.length}** 份原始材料，分为 **${groups.size}** 组。目录收录通过、失败、中断和历史对照，结果以对应提交的复核记录为准。`, '',
  formats(index.groups.flatMap(group => group.files)), '',
  '## 常用对照', '',
  '- **0.2 候选**　[P10 完整结果](f14/p10-600s.json)与[中断记录](f14/p10-interrupted-1.txt)，[P07 六个窗口](f14/p07.json)与[不完整运行](f14/p07-incomplete.json)。',
  '- **浏览器**　[冻结候选 16 图](f14/studio-5a1e1eb/)与[开发工作树预览](f14/studio/)分开引用。',
  '- **性能偏差**　[P01b 300 ms 对照](p12c/p01b-300.json)与[P08 压力失败](p12c/p08-failure.json)绑定 P12c，详见[原门槛与实测](../release-readiness.md)。',
  '- **流处理**　[Worker 600 秒采样](stream-worker/600s.json)绑定 5d49ec2，接管步骤见[演练记录](../stream-worker.md)。',
];
for (const section of Object.keys(sections)) {
  lines.push('', '## ' + section, '', '| 目录 | 复核记录 | 文件数 | 格式 |', '| --- | --- | ---: | --- |');
  for (const { id, title, record, files } of groups.values()) {
    if (!(id in sections[section])) continue;
    if (!files.length) throw new Error('Empty evidence group: ' + id);
    if (!trackedDocs.has(record)) throw new Error('Missing record: ' + record);
    lines.push(`| [${id}](${id}/) | [${title}](../${record.slice(5)}) | ${files.length} | ${formats(files)} |`);
  }
}
lines.push('', '## 维护与引用', '',
  '运行结果按任务归档，保留原始失败与重跑。每次引用写明提交、环境、输入规模和测量窗口。凭证、个人信息和未脱敏日志禁止入库。', '',
  '清单中的 path 和 record 相对仓库根目录。bytes 与 gitBlob 对应 Git 中的文件大小和对象 ID。制品校验仍以各次运行的 SHA-256 为准。', '',
  '本页和 index.json 由[索引脚本](../../scripts/index-evidence.mjs)生成。先暂存原始材料与复核记录，再在仓库根目录执行以下命令。', '',
  '```sh', 'node scripts/index-evidence.mjs', 'node scripts/index-evidence.mjs --check',
  'git add docs/evidence/README.md docs/evidence/index.json', '```', '');
for (const [path, content] of [[overview, lines.join('\n')], [manifest, JSON.stringify(index, null, 2) + '\n']]) {
  if (!args.length) writeFileSync(path, content);
  else if (readFileSync(path, 'utf8').replaceAll('\r\n', '\n') !== content) {
    console.error(path + ' is stale. Run node scripts/index-evidence.mjs');
    process.exitCode = 1;
  }
}
if (!process.exitCode) console.log(`${files.length} files in ${groups.size} evidence groups`);

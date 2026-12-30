// T01 可点击原型：只在 docs/v02/design/prototype/ 内运行的隔离演示，
// 不调用真实 API、不修改 studio/、不接触生产或用户现有服务。

const view = document.getElementById("main-view");
const live = document.getElementById("live-region");

const esc = (value) =>
  String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;",
    "<": "&lt;",
    ">": "&gt;",
    '"': "&quot;",
    "'": "&#39;",
  }[ch]));
const icon = (name, size = 17) =>
  `<svg class="icon" width="${size}" height="${size}" aria-hidden="true"><use href="#i-${name}"/></svg>`;
const store = {
  get(key) {
    try { return localStorage.getItem(key); } catch { return null; }
  },
  set(key, value) {
    try { localStorage.setItem(key, value); } catch { /* 隔离原型：存储不可用时忽略 */ }
  },
  remove(key) {
    try { localStorage.removeItem(key); } catch { /* ignore */ }
  },
};

const ROLE_INFO = {
  admin: { label: "管理员 admin", short: "管理员", desc: "全部读写；危险操作保留确认（原型演示）", canSync: true, canDraft: true, canAdmin: true },
  operator: { label: "运维员 operator", short: "运维员", desc: "同步写与诊断；不含草稿保存/插件安装（原型演示）", canSync: true, canDraft: false, canAdmin: false },
  designer: { label: "设计者 designer", short: "设计者", desc: "草稿与预览；不含同步写（原型演示）", canSync: false, canDraft: true, canAdmin: false },
  viewer: { label: "只读 viewer", short: "只读", desc: "仅查看；所有写操作应被拒绝（原型演示）", canSync: false, canDraft: false, canAdmin: false },
};

const WORKERS = [
  {
    id: "worker-a", status: "online", pool: "default", labels: "tier=dev · zone=east",
    slots: 2, cpuMillis: 2000, memoryMiB: 2048, heartbeat: "2 秒前", uptime: "3 小时 12 分",
    registered: ["org.flowra.mysql.source@1.3.1", "org.flowra.mysql.sink@1.3.0", "org.flowra.example.normalize@0.1.0"],
    loaded: ["org.flowra.mysql.source@1.3.1"],
  },
  {
    id: "worker-b", status: "online", pool: "analytics", labels: "tier=batch · zone=west",
    slots: 2, cpuMillis: 2000, memoryMiB: 2048, heartbeat: "5 秒前", uptime: "1 小时 40 分",
    registered: ["org.flowra.mysql.source@1.3.1", "org.flowra.mysql.sink@1.3.0"],
    loaded: [],
  },
  {
    id: "worker-c", status: "offline", pool: "default", labels: "tier=dev · zone=west",
    slots: 2, cpuMillis: 2000, memoryMiB: 2048, heartbeat: "6 分钟前", uptime: "—",
    registered: [], loaded: [],
  },
];

const PLUGINS = {
  "org.flowra.mysql.source@1.3.1": {
    id: "org.flowra.mysql.source", version: "1.3.1", name: "MySQL 数据源", kind: "数据源（Source）",
    digest: "演示摘要 sha256:demo-8f2c…7d1a", description: "读取 MySQL 表快照与增量变更；支持共享检查点与源日志预检。",
    capabilities: ["全量快照", "实时增量", "共享检查点", "源字段检查"],
    registeredOn: ["worker-a", "worker-b"], loadedOn: ["worker-a"], usedBy: ["sync-orders", "sync-events"],
    permissions: ["读取源库结构与数据"],
  },
  "org.flowra.mysql.sink@1.3.0": {
    id: "org.flowra.mysql.sink", version: "1.3.0", name: "MySQL 写入目标", kind: "写入目标（Sink）",
    digest: "演示摘要 sha256:demo-4b91…0c3e", description: "按主键批量写入并维护目标账本；支持待确认提交的幂等重试。",
    capabilities: ["批量写入", "目标账本", "幂等重试"],
    registeredOn: ["worker-a", "worker-b"], loadedOn: [], usedBy: [],
    permissions: ["写入目标库表与账本"],
  },
  "org.flowra.example.normalize@0.1.0": {
    id: "org.flowra.example.normalize", version: "0.1.0", name: "字段规范化", kind: "处理插件（Transform）",
    digest: "演示摘要 sha256:demo-1a77…9f20", description: "示例处理插件：按字段名重命名与清理空白，用于演示预览链路。",
    capabilities: ["重命名", "批内处理", "无跨批状态"],
    registeredOn: ["worker-a"], loadedOn: [], usedBy: [],
    permissions: [],
  },
};

const TASKS = {
  "sync-orders": {
    id: "sync-orders", name: "订单同步", worker: "worker-a", status: "运行中", tone: "ok",
    source: "MySQL · demo_orders.orders（演示隔离连接）", target: "MySQL · demo_dw.orders（演示隔离连接）",
    mode: "全量 + 实时增量", pluginRef: "org.flowra.mysql.source@1.3.1",
    checkpoint: "输出已确认 #42", lag: "820 ms", updated: "10 秒前", table: "orders",
    note: "演示数据：当前延迟正常，没有待确认输出。",
  },
  "sync-events": {
    id: "sync-events", name: "事件归档", worker: "worker-b", status: "失败", tone: "danger",
    source: "MySQL · demo_orders.events（演示隔离连接）", target: "MySQL · demo_dw.events（演示隔离连接）",
    mode: "全量 + 实时增量", pluginRef: "org.flowra.mysql.source@1.3.1",
    checkpoint: "输出已确认 #17", lag: "—", updated: "2 分钟前", table: "events",
    note: "演示诊断：source_log_unavailable · 源日志位点已不可用，需核对后校准（正式路径由 T05 提供恢复入口）。",
  },
};

const MAP_ROWS = [
  { source: "order_id", sourceType: "BIGINT", target: "", targetType: "BIGINT", required: true, label: "主键" },
  { source: "customer_id", sourceType: "VARCHAR(64)", target: "customer_id", targetType: "VARCHAR(64)", required: false, label: "客户" },
  { source: "amount", sourceType: "DECIMAL(18,2)", target: "amount", targetType: "BIGINT", required: true, label: "金额" },
  { source: "status", sourceType: "VARCHAR(16)", target: "status", targetType: "VARCHAR(16)", required: true, label: "状态" },
  { source: "created_at", sourceType: "TIMESTAMP", target: "created_at", targetType: "TIMESTAMP", required: false, label: "创建时间" },
  { source: "note", sourceType: "TEXT", target: "", targetType: "TEXT", required: false, label: "备注" },
];
const TYPE_OPTIONS = {
  order_id: ["BIGINT", "VARCHAR(64)"],
  customer_id: ["VARCHAR(64)", "VARCHAR(32)"],
  amount: ["DECIMAL(18,2)", "DECIMAL(18,4)", "BIGINT"],
  status: ["VARCHAR(16)", "VARCHAR(32)"],
  created_at: ["TIMESTAMP", "DATE"],
  note: ["TEXT", "VARCHAR(255)"],
};
const PREVIEW_SAMPLES = [
  { order_id: 1001, customer_id: "C-0100", amount: 99.5, status: "paid", created_at: "2026-12-30 08:00:00", note: "首单" },
  { order_id: 1002, customer_id: "C-0101", amount: 45, status: "paid", created_at: "2026-12-30 08:01:12", note: "" },
];

function freshMapping() {
  return MAP_ROWS.map((row) => ({ ...row }));
}

const state = {
  role: ROLE_INFO[store.get("t01.prototype.role")] ? store.get("t01.prototype.role") : "admin",
  scene: "normal",
  mode: store.get("t01.prototype.mode") === "dark" ? "dark" : "light",
  workerFilters: { status: "all", pool: "all", q: "" },
  returnCtx: null,
  restoreScrollY: null,
  wizardStep: 1,
  wizardTable: "orders",
  mapping: freshMapping(),
  mappingErrors: [],
  mappingChecked: false,
  preview: null,
  users: [
    { name: "alice", role: "admin", scope: "全部项目（演示）" },
    { name: "bob", role: "designer", scope: "项目 A（演示）" },
  ],
};

function parseRoute() {
  const raw = (location.hash || "#/cluster").replace(/^#/, "");
  const [pathPart, queryPart = ""] = raw.split("?");
  const segments = pathPart.split("/").filter(Boolean).map((s) => {
    try { return decodeURIComponent(s); } catch { return s; }
  });
  const query = Object.fromEntries(new URLSearchParams(queryPart));
  return { segments, query };
}

function routeRoot() {
  return parseRoute().segments[0] || "cluster";
}

function announce(message) {
  if (!live) return;
  live.textContent = "";
  requestAnimationFrame(() => { live.textContent = message; });
}

let toastTimer = null;
function toast(message, tone = "ok") {
  const node = document.getElementById("toast");
  if (!node) return;
  node.textContent = message;
  node.className = "toast" + (tone === "error" ? " error" : "");
  node.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { node.hidden = true; }, 3600);
}

function applyTheme() {
  document.documentElement.dataset.mode = state.mode;
  const btn = document.getElementById("proto-mode-toggle");
  if (btn) btn.textContent = state.mode === "dark" ? "切换为浅色" : "切换为深色";
}

function syncControls() {
  const roleSelect = document.getElementById("role-select");
  if (roleSelect && roleSelect.value !== state.role) roleSelect.value = state.role;
  const sceneSelect = document.getElementById("scene-select");
  if (sceneSelect && sceneSelect.value !== state.scene) sceneSelect.value = state.scene;
  applyTheme();
}

function canSyncWrite() { return Boolean(ROLE_INFO[state.role]?.canSync); }
function canDraftWrite() { return Boolean(ROLE_INFO[state.role]?.canDraft); }
function canAdmin() { return Boolean(ROLE_INFO[state.role]?.canAdmin); }

function setChrome(route) {
  const root = route.segments[0] || "cluster";
  const sub = route.segments[1];
  for (const link of document.querySelectorAll("[data-nav]")) {
    const active = link.dataset.nav === root;
    link.classList.toggle("active", active);
    if (active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
  const info = ROLE_INFO[state.role];
  const session = document.getElementById("session");
  if (session) {
    session.innerHTML = `
      <div class="who"><span class="avatar" aria-hidden="true">${esc(state.role.slice(0, 1).toUpperCase())}</span>
        <div><div><strong>${esc(info.label)}</strong></div><div class="small muted">${esc(info.desc)}</div></div>
      </div>
      <div class="small muted">身份与权限为原型演示，不代表正式账号模型。</div>`;
  }
  let trail = ["Flowra Studio", "未找到页面"];
  if (root === "cluster") trail = sub ? ["集群与 Worker", sub] : ["运行与治理", "集群与 Worker"];
  else if (root === "tasks") trail = sub ? ["运行任务", TASKS[sub]?.name || sub] : ["运行与治理", "运行任务"];
  else if (root === "plugins") trail = sub ? ["插件中心", sub] : ["运行与治理", "插件中心"];
  else if (root === "syncs") trail = sub === "new" ? ["同步任务", "新建同步"] : ["工作流", "同步任务"];
  else if (root === "workflows") trail = ["工作流", "工作流"];
  else if (root === "connections") trail = ["工作流", "数据连接"];
  else if (root === "access") trail = ["运行与治理", "账号与权限"];
  const crumb = document.getElementById("breadcrumb");
  if (crumb) {
    crumb.innerHTML = trail
      .map((part, i) => i === trail.length - 1 ? `<strong>${esc(part)}</strong>` : `<span>${esc(part)}</span>`)
      .join(`<svg class="icon" width="13" height="13" aria-hidden="true"><use href="#i-next"/></svg>`);
  }
  document.title = `${trail[trail.length - 1]} · Flowra Studio 原型`;
}

function deniedHtml(title, required) {
  const info = ROLE_INFO[state.role];
  return `
    <section class="card stack" data-testid="permission-denied">
      <div class="row"><span class="badge danger">${icon("warning", 13)} 无权限</span><span class="badge muted">原型演示</span></div>
      <h1>${esc(title)}：当前角色不能执行此操作</h1>
      <p class="muted">当前演示角色为 <strong>${esc(info.label)}</strong>：${esc(info.desc)}</p>
      <div class="notice info">${icon("info")}<div>需要权限 <span class="mono">${esc(required)}</span>。正式实现由服务端在页面、API 与 AI CLI 上按同一身份校验，不能只隐藏按钮（T14–T18）。</div></div>
      <div class="row">
        <a class="btn" href="#/cluster">返回集群与 Worker</a>
        <a class="btn ghost" href="#/syncs">返回同步任务</a>
      </div>
    </section>`;
}

function notFoundHtml(route) {
  return `
    <section class="card stack" data-testid="not-found">
      <h1>页面或对象不存在</h1>
      <p class="muted">没有找到 <span class="mono">#/${esc(route.segments.join("/"))}</span>。演示原型不包含该对象。</p>
      <div><a class="btn primary" href="#/cluster">返回集群与 Worker</a></div>
    </section>`;
}

function renderOffline() {
  view.innerHTML = `
    <section class="card card-pad stack state-card" data-testid="offline-page" role="alert">
      <div class="row"><span class="badge danger">离线</span><span class="badge muted">演示状态</span></div>
      <h1>无法连接 Flowra Studio</h1>
      <p class="muted">演示离线状态：发往 Studio 的请求失败或会话不可达。请保留当前上下文，恢复网络后重新连接。</p>
      <div class="notice warn">${icon("warning")}<div>恢复连接不会重置已保存的表单或筛选；正式实现需保留未提交输入并给出可恢复路径（T02）。</div></div>
      <div class="row"><button class="btn primary" type="button" data-testid="reconnect" data-action="reconnect">${icon("refresh")}重新连接</button></div>
    </section>`;
}

function renderLoadError() {
  view.innerHTML = `
    <section class="card card-pad stack state-card" data-testid="load-error" role="alert">
      <div class="row"><span class="badge danger">加载失败</span><span class="badge muted">演示状态</span></div>
      <h1>页面数据读取失败</h1>
      <p class="muted">演示场景：当前页面的数据请求失败，现有筛选与已填写的非敏感输入不会清空。</p>
      <p class="mono">error: upstream_unreachable · 本地演示</p>
      <div class="row"><button class="btn primary" type="button" data-testid="retry-load" data-action="retry-load">${icon("refresh")}重试加载</button></div>
    </section>`;
}

/* ------------------------------ Cluster ------------------------------ */

function filteredWorkers() {
  if (state.scene === "empty") return [];
  const f = state.workerFilters;
  const q = f.q.trim().toLowerCase();
  return WORKERS.filter((worker) => {
    if (f.status !== "all" && worker.status !== f.status) return false;
    if (f.pool !== "all" && worker.pool !== f.pool) return false;
    if (q) {
      const haystack = [worker.id, worker.pool, worker.labels, ...worker.registered].join(" ").toLowerCase();
      if (!haystack.includes(q)) return false;
    }
    return true;
  });
}

function updateUrlFilters() {
  if (!location.hash.startsWith("#/cluster")) return;
  const params = new URLSearchParams();
  if (state.workerFilters.status !== "all") params.set("status", state.workerFilters.status);
  if (state.workerFilters.pool !== "all") params.set("pool", state.workerFilters.pool);
  if (state.workerFilters.q) params.set("q", state.workerFilters.q);
  const query = params.toString();
  history.replaceState(null, "", "#/cluster" + (query ? `?${query}` : ""));
}

function workerCardHtml(worker) {
  const taskCount = Object.values(TASKS).filter((task) => task.worker === worker.id).length;
  const statusBadge = worker.status === "online"
    ? `<span class="badge ok">${icon("check", 13)} 在线</span>`
    : `<span class="badge danger">${icon("warning", 13)} 离线</span>`;
  return `
    <a class="card worker-card" href="#/cluster/${encodeURIComponent(worker.id)}" data-testid="worker-card-${esc(worker.id)}" data-action="worker-link" aria-label="打开 Worker ${esc(worker.id)}">
      <div class="row between">
        <h2 class="mono">${esc(worker.id)}</h2>
        ${statusBadge}
      </div>
      <dl class="kv">
        <dt>资源池</dt><dd>${esc(worker.pool)}</dd>
        <dt>标签</dt><dd>${esc(worker.labels)}</dd>
        <dt>配额</dt><dd>${worker.slots} 槽 · ${worker.cpuMillis}m CPU · ${worker.memoryMiB} MiB</dd>
        <dt>最后心跳</dt><dd>${esc(worker.heartbeat)}</dd>
      </dl>
      <div class="row">
        <span class="badge accent">已注册插件 ${worker.registered.length}</span>
        <span class="badge info">运行时已加载 ${worker.loaded.length}</span>
        <span class="badge muted">任务 ${taskCount}</span>
      </div>
    </a>`;
}

function renderWorkerList() {
  const host = document.getElementById("worker-list");
  if (!host) return;
  const items = filteredWorkers();
  const f = state.workerFilters;
  const count = document.getElementById("worker-count");
  if (count) {
    count.textContent = `共 ${items.length} 个 Worker · 筛选：${f.status === "all" ? "全部状态" : f.status === "online" ? "在线" : "离线"} · ${f.pool === "all" ? "全部资源池" : `资源池 ${f.pool}`}${f.q ? ` · 搜索“${f.q}”` : ""}`;
  }
  if (!items.length) {
    const isEmptyScene = state.scene === "empty";
    host.innerHTML = `
      <div class="card empty-state" style="grid-column:1/-1" data-testid="${isEmptyScene ? "workers-empty" : "workers-no-match"}">
        <div aria-hidden="true">${icon("dns", 30)}</div>
        <h2>${isEmptyScene ? "还没有 Worker（演示空集）" : "当前筛选下没有 Worker"}</h2>
        <p>${isEmptyScene ? "隔离演示数据为空；可切换演示状态或重置演示。" : "调整筛选条件，或清除筛选查看全部 Worker。"}</p>
        <div class="row" style="justify-content:center">
          ${isEmptyScene
            ? `<button class="btn primary" type="button" data-action="reset-demo">重置演示</button>`
            : `<button class="btn primary" type="button" data-action="reset-filters">清除筛选</button>`}
        </div>
      </div>`;
    return;
  }
  host.innerHTML = items.map(workerCardHtml).join("");
}

function renderClusterList(route) {
  if ("status" in route.query && ["all", "online", "offline"].includes(route.query.status)) {
    state.workerFilters.status = route.query.status;
  }
  if ("pool" in route.query && ["all", "default", "analytics"].includes(route.query.pool)) {
    state.workerFilters.pool = route.query.pool;
  }
  if ("q" in route.query) state.workerFilters.q = route.query.q || "";
  const f = state.workerFilters;
  view.innerHTML = `
    <div class="page-head">
      <div>
        <h1>集群与 Worker</h1>
        <p>从列表筛选进入 Worker 详情，再沿运行任务与插件版本下钻；返回时恢复原筛选（状态、资源池、搜索词与滚动位置）。</p>
      </div>
      <div class="head-actions">
        <button class="btn" type="button" data-testid="refresh-cluster" data-action="refresh-cluster">${icon("refresh")}刷新</button>
      </div>
    </div>
    <section class="card stack" aria-label="Worker 筛选">
      <div class="filter-grid">
        <div class="form-field">
          <label for="worker-status">状态</label>
          <select id="worker-status" class="input" data-testid="worker-status-filter">
            <option value="all" ${f.status === "all" ? "selected" : ""}>全部状态</option>
            <option value="online" ${f.status === "online" ? "selected" : ""}>在线</option>
            <option value="offline" ${f.status === "offline" ? "selected" : ""}>离线</option>
          </select>
        </div>
        <div class="form-field">
          <label for="worker-pool">资源池</label>
          <select id="worker-pool" class="input" data-testid="worker-pool-filter">
            <option value="all" ${f.pool === "all" ? "selected" : ""}>全部资源池</option>
            <option value="default" ${f.pool === "default" ? "selected" : ""}>default</option>
            <option value="analytics" ${f.pool === "analytics" ? "selected" : ""}>analytics</option>
          </select>
        </div>
        <div class="form-field">
          <label for="worker-search">搜索 Worker</label>
          <input id="worker-search" class="input" type="search" placeholder="名称、标签或插件" data-testid="worker-search-filter" value="${esc(f.q)}">
        </div>
        <div>
          <button class="btn small" type="button" data-testid="worker-filters-reset" data-action="reset-filters">清除筛选</button>
        </div>
      </div>
      <p class="small muted" id="worker-count" role="status"></p>
    </section>
    <div id="worker-list" class="worker-grid" style="margin-top:14px" aria-label="Worker 列表"></div>`;
  renderWorkerList();
  if (state.restoreScrollY != null) {
    const y = state.restoreScrollY;
    state.restoreScrollY = null;
    requestAnimationFrame(() => window.scrollTo(0, y));
  }
}

function renderClusterDetail(workerId) {
  const worker = WORKERS.find((item) => item.id === workerId);
  if (!worker) {
    view.innerHTML = `
      <section class="card stack" data-testid="worker-not-found">
        <h1>未找到 Worker</h1>
        <p class="muted">演示数据中没有 Worker <span class="mono">${esc(workerId)}</span>。</p>
        <div><a class="btn primary" href="#/cluster">返回 Worker 列表</a></div>
      </section>`;
    return;
  }
  const tasks = Object.values(TASKS).filter((task) => task.worker === worker.id);
  const statusBadge = worker.status === "online"
    ? `<span class="badge ok">${icon("check", 13)} 在线</span>`
    : `<span class="badge danger">${icon("warning", 13)} 离线</span>`;
  const pluginLink = (ref) => PLUGINS[ref]
    ? `<a class="mono" href="#/plugins/${encodeURIComponent(ref)}" data-testid="worker-plugin-link-${esc(ref)}">${esc(ref)}</a>`
    : `<span class="mono">${esc(ref)}</span>`;
  const registered = worker.registered.length
    ? worker.registered.map((ref) => `<span class="badge info">${pluginLink(ref)}</span>`).join("")
    : `<span class="muted">尚未注册插件</span>`;
  const loaded = worker.loaded.length
    ? worker.loaded.map((ref) => `<span class="badge accent">${pluginLink(ref)} <em>已加载</em></span>`).join("")
    : `<span class="muted">当前没有运行时已加载的插件（注册≠已加载）</span>`;
  const taskRows = tasks.length
    ? tasks.map((task) => `
        <a class="card list-card" href="#/tasks/${encodeURIComponent(task.id)}" data-testid="task-link-${esc(task.id)}">
          <div><strong>${esc(task.name)}</strong><div class="small muted mono">${esc(task.id)} · ${esc(task.source)} → ${esc(task.target)}</div></div>
          <span class="badge ${task.tone}">${esc(task.status)}</span>
        </a>`).join("")
    : `<div class="notice info">${icon("info")}<div>此 Worker 当前没有运行任务。Worker 历史分配与事件日志由 T04/T05 承接。</div></div>`;
  view.innerHTML = `
    <div class="row" style="margin-bottom:12px">
      <button class="btn small" type="button" data-testid="back-workers" data-action="back-workers">${icon("back")}返回 Worker 列表（保留原筛选）</button>
    </div>
    <div class="page-head">
      <div>
        <div class="row"><h1 class="mono">${esc(worker.id)}</h1>${statusBadge}</div>
        <p>Worker 详情（原型目标页，正式实现由 T04 承接）。已注册插件与运行时实际加载插件分开显示。</p>
      </div>
    </div>
    <div class="stack">
      <section class="card stack" data-testid="worker-summary">
        <h2>身份与心跳</h2>
        <dl class="kv">
          <dt>状态</dt><dd>${worker.status === "online" ? "在线" : "离线（最后心跳 " + esc(worker.heartbeat) + "）"}</dd>
          <dt>最后心跳</dt><dd>${esc(worker.heartbeat)}</dd>
          <dt>在线时长</dt><dd>${esc(worker.uptime)}</dd>
          <dt>资源池 / 标签</dt><dd>${esc(worker.pool)} · ${esc(worker.labels)}</dd>
          <dt>配额</dt><dd>${worker.slots} 槽位 · ${worker.cpuMillis}m CPU · ${worker.memoryMiB} MiB 内存</dd>
        </dl>
      </section>
      <section class="card stack" data-testid="worker-plugins">
        <h2>插件：注册与加载分离</h2>
        <div class="notice info">${icon("info")}<div><strong>已注册</strong>表示可调度清单；<strong>运行时已加载</strong>表示当前实际占用的模块/进程。磁盘已有或注册可调度都不代表已加载（T12）。</div></div>
        <div>
          <div class="field-label">已注册插件（可调度清单）</div>
          <div class="chip-list">${registered}</div>
        </div>
        <div>
          <div class="field-label">运行时已加载插件</div>
          <div class="chip-list">${loaded}</div>
        </div>
      </section>
      <section class="card stack" data-testid="worker-tasks">
        <h2>运行任务</h2>
        ${taskRows}
      </section>
    </div>`;
}

/* ------------------------------ Tasks & Plugins ------------------------------ */

function renderTaskDetail(taskId) {
  const task = TASKS[taskId];
  if (!task) { view.innerHTML = notFoundHtml(parseRoute()); return; }
  const worker = WORKERS.find((item) => item.id === task.worker);
  view.innerHTML = `
    <div class="row" style="margin-bottom:12px">
      <a class="btn small" href="#/cluster/${encodeURIComponent(task.worker)}" data-testid="task-back-worker">${icon("back")}返回 Worker ${esc(task.worker)}</a>
      <button class="btn small ghost" type="button" data-testid="task-return-workers" data-action="return-workers">返回 Worker 列表并恢复原筛选</button>
    </div>
    <div class="page-head">
      <div>
        <div class="row"><h1>${esc(task.name)}</h1><span class="badge ${task.tone}">${esc(task.status)}</span><span class="badge muted">原型演示</span></div>
        <p>运行任务详情（原型目标页，正式实现由 T05 承接）。<span class="mono">${esc(task.id)}</span></p>
      </div>
      <div class="head-actions">
        <button class="btn" type="button" data-testid="task-diagnose" data-action="diagnose-demo">${icon("info")}诊断（演示）</button>
      </div>
    </div>
    <div class="stack">
      ${task.tone === "danger" ? `<div class="notice error" data-testid="task-error">${icon("warning")}<div><strong>故障定位（演示）</strong><div>${esc(task.note)}</div></div></div>` : `<div class="notice ok">${icon("check")}<div>${esc(task.note)}</div></div>`}
      <section class="card stack">
        <h2>运行概述</h2>
        <dl class="kv">
          <dt>执行 Worker</dt><dd><a href="#/cluster/${encodeURIComponent(task.worker)}" data-testid="task-worker-link">${esc(task.worker)}</a> ${worker?.status === "online" ? '<span class="badge ok">在线</span>' : '<span class="badge danger">离线</span>'}</dd>
          <dt>源 → 目标</dt><dd>${esc(task.source)} → ${esc(task.target)}</dd>
          <dt>同步方式 / 表</dt><dd>${esc(task.mode)} · 单表 <span class="mono">${esc(task.table)}</span></dd>
          <dt>插件版本</dt><dd><a class="mono" href="#/plugins/${encodeURIComponent(task.pluginRef)}" data-testid="task-plugin-link">${esc(task.pluginRef)}</a> <span class="small muted">（运行时已加载）</span></dd>
          <dt>检查点</dt><dd>${esc(task.checkpoint)}</dd>
          <dt>延迟</dt><dd>${esc(task.lag)}</dd>
          <dt>最近更新</dt><dd>${esc(task.updated)}</dd>
        </dl>
      </section>
      <section class="card stack">
        <h2>下钻路径</h2>
        <p class="small muted">Worker ${esc(task.worker)} → 本运行任务 → 插件版本 <span class="mono">${esc(task.pluginRef)}</span> → 返回 Worker 列表并恢复原筛选。</p>
        <div class="row"><a class="btn primary" href="#/plugins/${encodeURIComponent(task.pluginRef)}" data-testid="task-open-plugin">${icon("plug")}查看插件版本</a></div>
      </section>
    </div>`;
}

function renderTasksList() {
  const tasks = state.scene === "empty" ? [] : Object.values(TASKS);
  view.innerHTML = `
    <div class="page-head">
      <div><h1>运行任务</h1><p>运行任务列表（原型目标页，T05 承接）。实际提交与状态以后端为准。</p></div>
      <div class="head-actions"><a class="btn" href="#/cluster">${icon("dns")}查看集群与 Worker</a></div>
    </div>
    ${tasks.length ? `<div class="stack">${tasks.map((task) => `
      <a class="card list-card" href="#/tasks/${encodeURIComponent(task.id)}" data-testid="task-row-${esc(task.id)}">
        <div><strong>${esc(task.name)}</strong><div class="small muted mono">${esc(task.id)} · Worker ${esc(task.worker)} · ${esc(task.pluginRef)}</div></div>
        <span class="badge ${task.tone}">${esc(task.status)}</span>
      </a>`).join("")}</div>`
      : `<div class="card empty-state" data-testid="tasks-empty">${icon("queue", 30)}<h2>还没有运行任务</h2><p>提交运行或同步任务后可在这里查看进度、Worker 与插件版本。</p><a class="btn primary" href="#/syncs">去同步任务</a></div>`}`;
}

function renderPluginDetail(ref) {
  const plugin = PLUGINS[ref];
  if (!plugin) { view.innerHTML = notFoundHtml(parseRoute()); return; }
  const registered = plugin.registeredOn.map((id) => `<a href="#/cluster/${encodeURIComponent(id)}" class="badge info mono">${esc(id)}</a>`).join("");
  const loaded = plugin.loadedOn.length
    ? plugin.loadedOn.map((id) => `<a href="#/cluster/${encodeURIComponent(id)}" class="badge accent mono">${esc(id)}</a>`).join("")
    : `<span class="muted">当前没有 Worker 加载该版本</span>`;
  const usedBy = plugin.usedBy.length
    ? plugin.usedBy.map((id) => TASKS[id] ? `<a href="#/tasks/${encodeURIComponent(id)}">${esc(TASKS[id].name)}（${esc(id)}）</a>` : esc(id)).join("、")
    : "—";
  view.innerHTML = `
    <div class="row" style="margin-bottom:12px">
      <button class="btn small" type="button" data-testid="return-workers" data-action="return-workers">${icon("back")}返回 Worker 列表（保留原筛选）</button>
      <a class="btn small ghost" href="#/tasks/sync-orders" data-testid="return-task">返回任务详情</a>
    </div>
    <div class="page-head">
      <div>
        <div class="row"><h1>${esc(plugin.name)}</h1><span class="badge muted">插件版本详情 · 原型</span></div>
        <p><span class="mono">${esc(ref)}</span> · ${esc(plugin.kind)} · 正式实现由 T10–T12 承接。</p>
      </div>
    </div>
    <div class="stack">
      <section class="card stack" data-testid="plugin-summary">
        <h2>版本与摘要</h2>
        <dl class="kv">
          <dt>插件 ID</dt><dd class="mono">${esc(plugin.id)}</dd>
          <dt>版本</dt><dd class="mono">${esc(plugin.version)}</dd>
          <dt>产物摘要</dt><dd class="mono">${esc(plugin.digest)}</dd>
          <dt>类型 / 能力</dt><dd>${esc(plugin.kind)} · ${plugin.capabilities.map(esc).join("、")}</dd>
          <dt>权限需求</dt><dd>${plugin.permissions.length ? plugin.permissions.map(esc).join("、") : "无额外声明"}</dd>
          <dt>说明</dt><dd>${esc(plugin.description)}</dd>
        </dl>
      </section>
      <section class="card stack" data-testid="plugin-usage">
        <h2>注册、加载与引用</h2>
        <div class="notice info">${icon("info")}<div>“已注册”只是可调度清单；是否已加载取决于当前任务是否需要该版本。任务固定 ID、版本与摘要，升级不会静默替换（T10/T12）。</div></div>
        <dl class="kv">
          <dt>已注册 Worker</dt><dd><div class="chip-list">${registered || "—"}</div></dd>
          <dt>运行时已加载</dt><dd><div class="chip-list">${loaded}</div></dd>
          <dt>引用任务</dt><dd>${usedBy}</dd>
        </dl>
        <div class="row"><button class="btn primary" type="button" data-testid="plugin-return-workers-primary" data-action="return-workers">${icon("back")}返回 Worker 列表并恢复筛选</button></div>
      </section>
    </div>`;
}

function renderPluginsList() {
  const plugins = state.scene === "empty" ? [] : Object.values(PLUGINS);
  view.innerHTML = `
    <div class="page-head">
      <div><h1>插件中心</h1><p>插件目录与版本详情（原型目标页，T10–T12 承接）。当前仅演示浏览与关联跳转；离线导入/版本管理不在 T01 实现。</p></div>
    </div>
    ${plugins.length ? `<div class="plugin-grid">${plugins.map((plugin) => {
      const ref = `${plugin.id}@${plugin.version}`;
      return `<a class="card worker-card" href="#/plugins/${encodeURIComponent(ref)}" data-testid="plugin-row-${esc(ref)}">
        <div class="row between"><strong>${esc(plugin.name)}</strong><span class="badge info">${esc(plugin.kind)}</span></div>
        <div class="mono small">${esc(ref)}</div>
        <div class="small muted">${esc(plugin.description)}</div>
        <div class="row"><span class="badge accent">已注册 Worker ${plugin.registeredOn.length}</span><span class="badge info">已加载 ${plugin.loadedOn.length}</span><span class="badge muted">引用任务 ${plugin.usedBy.length}</span></div>
      </a>`;
    }).join("")}</div>`
      : `<div class="card empty-state" data-testid="plugins-empty">${icon("plug", 30)}<h2>还没有可用插件版本</h2><p>管理员离线导入插件包后，此处才会出现可调度版本；磁盘存在不等于运行时已加载。</p></div>`}`;
}

/* ------------------------------ Syncs & Wizard ------------------------------ */

function resetWizard() {
  state.wizardStep = 1;
  state.wizardTable = "orders";
  state.mapping = freshMapping();
  state.mappingErrors = [];
  state.mappingChecked = false;
  state.preview = null;
}

function openNewSync() {
  if (!canSyncWrite()) {
    location.hash = "#/syncs/new";
    return;
  }
  resetWizard();
  if (location.hash === "#/syncs/new") render();
  else location.hash = "#/syncs/new";
}

function renderSyncs() {
  const tasks = state.scene === "empty" ? [] : Object.values(TASKS);
  const writable = canSyncWrite();
  view.innerHTML = `
    <div class="page-head">
      <div><h1>同步任务</h1><p>列出单表同步与多表同步；支持筛选、详情与诊断（正式实现由 T05/T06 等承接）。</p></div>
      <div class="head-actions">
        <button class="btn primary" type="button" data-testid="new-sync" data-action="new-sync" ${writable ? "" : "disabled"}>${icon("add")}新建同步</button>
      </div>
    </div>
    ${writable ? "" : `<div class="notice info" data-testid="readonly-notice">${icon("info")}<div>当前角色（${esc(ROLE_INFO[state.role].label)}）不含同步编辑权限：可以查看列表与详情，写操作应由服务端拒绝。</div></div>`}
    <div style="margin-top:14px">
      ${tasks.length ? tasks.map((task) => `
        <a class="card list-card" href="#/tasks/${encodeURIComponent(task.id)}" data-testid="sync-row-${esc(task.id)}">
          <div><strong>${esc(task.name)}</strong><div class="small muted">${esc(task.source)} → ${esc(task.target)}</div><div class="small muted">执行节点：${esc(task.worker)} · 延迟 ${esc(task.lag)} · 检查点 ${esc(task.checkpoint)}</div></div>
          <span class="badge ${task.tone}">${esc(task.status)}</span>
        </a>`).join("")
        : `<div class="card empty-state" data-testid="syncs-empty">${icon("sync", 30)}<h2>还没有同步任务</h2><p>连接数据源和目标，选择数据表并配置同步方式。</p>${writable ? `<button class="btn primary" type="button" data-testid="new-sync-empty" data-action="new-sync">${icon("add")}新建同步</button>` : ""}</div>`}
    </div>`;
}

function mappingErrorsHtml() {
  if (!state.mappingChecked) return "";
  if (!state.mappingErrors.length) {
    return `<div class="notice ok" data-testid="mapping-valid">${icon("check")}<div>映射校验通过：0 个错误。</div></div>`;
  }
  const items = state.mappingErrors.map((error, index) => `
    <div class="error-item">
      <div class="error-meta">
        <strong>${index + 1}. 字段 ${esc(error.field)} · ${esc(error.message)}</strong>
        <span>对象：映射.${esc(error.field)} · 下一步：${esc(error.suggestion)}</span>
      </div>
      <button class="btn small outlined" type="button" data-action="focus-error" data-field="${esc(error.field)}" data-testid="focus-error-${esc(error.field)}">${icon("warning", 13)}定位字段</button>
    </div>`).join("");
  return `
    <section class="error-panel" role="alert" aria-labelledby="mapping-errors-heading" data-testid="mapping-errors">
      <h2 id="mapping-errors-heading" tabindex="-1">发现 ${state.mappingErrors.length} 个映射错误，请定位并修正</h2>
      ${items}
    </section>`;
}

function mappingTableHtml() {
  const rows = state.mapping.map((row) => {
    const missing = state.mappingErrors.find((e) => e.field === row.source && (e.kind === "missing_target" || e.kind === "duplicate_target"));
    const narrowing = state.mappingErrors.find((e) => e.field === row.source && e.kind === "type_narrow");
    const inputInvalid = Boolean(missing);
    const selectInvalid = Boolean(narrowing);
    const describedBy = [missing ? `err-map-${row.source}` : "", narrowing ? `err-type-${row.source}` : ""].filter(Boolean).join(" ");
    const options = Array.from(new Set([...(TYPE_OPTIONS[row.source] || [row.targetType]), row.targetType]));
    return `
      <tr data-map-row="${esc(row.source)}" id="mapping-row-${esc(row.source)}" class="${inputInvalid || selectInvalid ? "row-invalid" : ""}">
        <td><span class="mono">${esc(row.source)}</span><div class="small muted">${esc(row.sourceType)} · ${esc(row.label)}</div></td>
        <td>
          <label class="sr-only" for="map-${esc(row.source)}">目标列：${esc(row.source)}</label>
          <input id="map-${esc(row.source)}" data-testid="map-target-${esc(row.source)}" data-map-target="${esc(row.source)}" class="input" value="${esc(row.target)}" placeholder="不映射请留空" aria-invalid="${inputInvalid ? "true" : "false"}" ${describedBy ? `aria-describedby="${describedBy}"` : ""}>
          ${missing ? `<div class="field-error" id="err-map-${esc(row.source)}" data-testid="field-error-${esc(row.source)}">${esc(missing.message)}</div>` : ""}
        </td>
        <td>
          <label class="sr-only" for="type-${esc(row.source)}">目标类型：${esc(row.source)}</label>
          <select id="type-${esc(row.source)}" data-testid="map-type-${esc(row.source)}" data-map-type="${esc(row.source)}" class="input" aria-invalid="${selectInvalid ? "true" : "false"}" ${selectInvalid ? `aria-describedby="err-type-${esc(row.source)}"` : ""}>
            ${options.map((option) => `<option value="${esc(option)}" ${option === row.targetType ? "selected" : ""}>${esc(option)}</option>`).join("")}
          </select>
          ${narrowing ? `<div class="field-error" id="err-type-${esc(row.source)}" data-testid="field-error-type-${esc(row.source)}">${esc(narrowing.message)}</div>` : ""}
        </td>
        <td>${row.required ? '<span class="badge warn">必填</span>' : '<span class="badge muted">可选</span>'}</td>
        <td class="small muted">${row.target ? `写入目标列 <span class="mono">${esc(row.target)}</span>` : "不写入目标"}</td>
      </tr>`;
  }).join("");
  return `
    <div class="table-wrap">
      <table class="data-table mapping-table" data-testid="mapping-table" aria-label="字段映射">
        <thead><tr><th>源字段与类型</th><th>目标列</th><th>目标类型</th><th>约束</th><th>说明</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>`;
}

function stepperHtml() {
  const labels = ["连接", "选表", "方式", "映射", "预览"];
  const items = labels.map((label, index) => {
    const number = index + 1;
    const current = number === state.wizardStep;
    const done = state.wizardStep === 5 ? true : number < state.wizardStep;
    return `<li ${current ? 'aria-current="step"' : ""} ${done && !current ? 'class="done"' : ""}><span>${number}</span>${esc(label)}${done && !current ? " ✓" : ""}</li>`;
  }).join("");
  return `<ol class="stepper" aria-label="新建同步步骤">${items}</ol>`;
}

function previewHtml() {
  const preview = state.preview;
  if (!preview) return "";
  const head = preview.columns.map((column) => `<th>${esc(column)}</th>`).join("");
  const body = preview.rows.map((row) => `
    <tr>${preview.columns.map((column) => `<td class="mono">${esc(row[column] ?? "")}</td>`).join("")}</tr>`).join("");
  return `
    <section class="stack" data-testid="preview-result">
      <div class="row between">
        <h2 id="preview-heading" tabindex="-1" data-testid="preview-heading">只读预览 · 不写入目标</h2>
        <span class="badge ok">${icon("check", 13)} 映射校验通过</span>
      </div>
      <div class="notice ok">${icon("check")}<div>校验通过：${preview.columns.length} 个目标字段，0 个错误，${preview.warnings.length} 条提示（${preview.warnings.map(esc).join("；")}）。预览在 Worker 上只读执行，目标端零写入。</div></div>
      <dl class="kv preview-meta">
        <dt>来源 → 目标</dt><dd>订单 orders · MySQL · demo_orders.orders（演示隔离） → MySQL · demo_dw.orders（演示隔离）</dd>
        <dt>执行 Worker</dt><dd><span class="mono">${esc(preview.worker)}</span>（演示）</dd>
        <dt>插件版本</dt><dd class="mono">${esc(preview.sourcePlugin)} → ${esc(preview.targetPlugin)}</dd>
        <dt>同步方式</dt><dd>${esc(preview.mode)}</dd>
        <dt>输入样例</dt><dd>2 条隔离演示记录</dd>
      </dl>
      <div class="table-wrap">
        <table class="data-table" data-testid="preview-table" aria-label="预览输出（只读）">
          <thead><tr>${head}</tr></thead>
          <tbody>${body}</tbody>
        </table>
      </div>
      <p class="small muted">演示数据仅在隔离原型中使用；不会调用任何真实目标或数据库。</p>
      <div class="row">
        <button class="btn" type="button" data-testid="back-to-mapping" data-action="back-to-mapping">${icon("back")}返回修改映射</button>
        <button class="btn" type="button" data-testid="save-draft" data-action="save-demo-draft">保存草稿（演示）</button>
        <button class="btn primary" type="button" data-testid="finish-demo" data-action="finish-demo">完成并返回同步任务</button>
      </div>
    </section>`;
}

function computeMappingErrors() {
  const errors = [];
  const seenTargets = new Map();
  for (const row of state.mapping) {
    const target = row.target.trim();
    if (row.required && !target) {
      errors.push({
        field: row.source,
        kind: "missing_target",
        focusId: `map-${row.source}`,
        message: `必填字段 ${row.source} 尚未映射到目标列。`,
        suggestion: `在“${row.source}”行的目标列填写同名目标列（如 ${row.source}），再重新校验。`,
      });
    }
    if (target) {
      if (seenTargets.has(target)) {
        errors.push({
          field: row.source,
          kind: "duplicate_target",
          focusId: `map-${row.source}`,
          message: `目标列 ${target} 与字段 ${seenTargets.get(target)} 冲突。`,
          suggestion: `为 ${row.source} 指定不同的目标列名。`,
        });
      } else {
        seenTargets.set(target, row.source);
      }
    }
    if (row.source === "amount" && row.targetType === "BIGINT") {
      errors.push({
        field: row.source,
        kind: "type_narrow",
        focusId: `type-${row.source}`,
        message: "类型收窄：源 DECIMAL(18,2) → 目标 BIGINT 会丢失小数精度。",
        suggestion: "将目标类型改为 DECIMAL(18,2)，或添加显式类型转换/取整规则。",
      });
    }
  }
  return errors;
}

function buildPreview() {
  const active = state.mapping.filter((row) => row.target.trim());
  const columns = active.map((row) => row.target.trim());
  const rows = PREVIEW_SAMPLES.map((sample) => {
    const output = {};
    for (const row of active) output[row.target.trim()] = sample[row.source];
    return output;
  });
  return {
    columns,
    rows,
    worker: "worker-a",
    sourcePlugin: "org.flowra.mysql.source@1.3.1",
    targetPlugin: "org.flowra.mysql.sink@1.3.0",
    mode: "全量 + 实时增量",
    warnings: ["note 未映射，已忽略"],
  };
}

function validateMapping() {
  const errors = computeMappingErrors();
  state.mappingErrors = errors;
  state.mappingChecked = true;
  if (errors.length) {
    state.preview = null;
    state.wizardStep = 4;
    render();
    announce(`发现 ${errors.length} 个映射错误，请定位并修正。`);
    requestAnimationFrame(() => document.getElementById("mapping-errors-heading")?.focus());
    return;
  }
  state.preview = buildPreview();
  state.wizardStep = 5;
  render();
  announce("映射校验通过，已显示只读预览，不写入目标。");
  requestAnimationFrame(() => document.getElementById("preview-heading")?.focus());
}

function focusMappingField(field) {
  const error = state.mappingErrors.find((e) => e.field === field);
  if (!error) return;
  const element = document.getElementById(error.focusId);
  if (!element) return;
  for (const row of document.querySelectorAll("tr.field-focus")) row.classList.remove("field-focus");
  element.closest("tr")?.classList.add("field-focus");
  element.scrollIntoView({ block: "center" });
  element.focus({ preventScroll: true });
  if (element.getAttribute("aria-invalid") !== "true") element.setAttribute("aria-invalid", "true");
  announce(`已定位到字段 ${field}：${error.message}`);
}

function renderWizard() {
  if (!canSyncWrite()) {
    view.innerHTML = deniedHtml("新建同步", "syncs.save / syncs.test");
    return;
  }
  let body = "";
  if (state.wizardStep === 1) {
    body = `
      <div class="stack">
        <h2 id="wizard-step-heading" tabindex="-1">第 1 步：连接（演示隔离配置）</h2>
        <p class="muted">选择来源与目标连接。正式实现由 T06 提供可复用连接、测试与引用；原型不连接任何真实数据库。</p>
        <div class="notice info">${icon("info")}<div>演示连接均为隔离样例：只显示受控引用，不显示任何凭据。可点击“下一步”体验后续映射修正链路。</div></div>
        <div class="worker-grid">
          <section class="card stack"><div class="row between"><h3>来源连接</h3><span class="badge accent">演示隔离</span></div>
            <dl class="kv"><dt>连接名称</dt><dd>演示订单库（隔离引用）</dd><dt>源插件</dt><dd class="mono">org.flowra.mysql.source@1.3.1</dd><dt>执行 Worker</dt><dd class="mono">worker-a</dd></dl></section>
          <section class="card stack"><div class="row between"><h3>目标连接</h3><span class="badge accent">演示隔离</span></div>
            <dl class="kv"><dt>连接名称</dt><dd>演示数仓目标（隔离引用）</dd><dt>目标插件</dt><dd class="mono">org.flowra.mysql.sink@1.3.0</dd><dt>执行 Worker</dt><dd class="mono">worker-a</dd></dl></section>
        </div>
        <div class="row"><button class="btn primary" type="button" data-testid="wizard-next" data-action="wizard-next">下一步：选表 ${icon("next")}</button></div>
      </div>`;
  } else if (state.wizardStep === 2) {
    body = `
      <div class="stack">
        <div class="row between"><h2 id="wizard-step-heading" tabindex="-1">第 2 步：选表</h2><button class="btn small ghost" type="button" data-action="wizard-back">上一步</button></div>
        <p class="muted">演示隔离库中的已选表。正式实现支持搜索、跨 Worker 分片与逐表检查（T26/T27）。</p>
        <div class="table-wrap">
          <table class="data-table" data-testid="table-picker" aria-label="选择源表">
            <thead><tr><th>选择</th><th>源表</th><th>说明</th></tr></thead>
            <tbody>
              <tr><td><input type="radio" name="demo-table" id="table-orders" checked aria-label="选择表 orders"></td><td class="mono">orders</td><td>演示订单表：order_id、customer_id、amount、status、created_at、note</td></tr>
              <tr><td><input type="radio" name="demo-table" id="table-events" aria-label="选择表 events" disabled></td><td class="mono">events</td><td>演示用：不在本次映射样例中</td></tr>
            </tbody>
          </table>
        </div>
        <div class="row"><button class="btn primary" type="button" data-testid="wizard-next" data-action="wizard-next">下一步：方式 ${icon("next")}</button></div>
      </div>`;
  } else if (state.wizardStep === 3) {
    body = `
      <div class="stack">
        <div class="row between"><h2 id="wizard-step-heading" tabindex="-1">第 3 步：同步方式</h2><button class="btn small ghost" type="button" data-action="wizard-back">上一步</button></div>
        <p class="muted">先确认基线快照与增量策略；正式实现需要源日志预检与明确限制（T26–T28）。</p>
        <div class="stack">
          <label class="row"><input type="radio" name="demo-mode" checked> <span><strong>全量 + 实时增量</strong><span class="small muted"> · 先做基线快照，再持续消费源变更</span></span></label>
          <label class="row"><input type="radio" name="demo-mode" disabled> <span><strong>仅快照</strong><span class="small muted"> · 不持续消费增量（演示未启用）</span></span></label>
        </div>
        <div class="row"><button class="btn primary" type="button" data-testid="wizard-next" data-action="wizard-next">下一步：映射 ${icon("next")}</button></div>
      </div>`;
  } else if (state.wizardStep === 4) {
    body = `
      <div class="stack">
        <div class="row between"><h2 id="wizard-step-heading" tabindex="-1">第 4 步：字段映射</h2><button class="btn small ghost" type="button" data-action="wizard-back">上一步</button></div>
        <p class="muted">原型目标交互：可编辑目标列与类型；校验失败时按字段给出对象、原因与下一步，可直接定位并修正。正式实现由 T21/T22 承接（当前正式页面只读）。</p>
        <div class="notice info">${icon("info")}<div>请先点击“校验映射并预览”观察错误定位：必填字段 <span class="mono">order_id</span> 尚未映射，且 <span class="mono">amount</span> 存在类型收窄。修正后再次校验即可看到只读预览。</div></div>
        <div id="mapping-errors-region" aria-live="assertive">${mappingErrorsHtml()}</div>
        ${mappingTableHtml()}
        <div class="row">
          <button class="btn primary" type="button" data-testid="validate-preview" data-action="validate-preview">${icon("play")}校验映射并预览</button>
          <span class="small muted">预览只在 Worker 上只读执行，不写入目标；敏感值不进入日志。</span>
        </div>
      </div>`;
  } else {
    body = `<div class="stack">${state.mappingChecked && state.mappingErrors.length ? `<div class="notice warn">${icon("warning")}<div>当前仍有映射错误，请返回映射步骤修正。</div></div>` : ""}${previewHtml()}</div>`;
  }
  view.innerHTML = `
    <div class="page-head">
      <div><h1>新建同步</h1><p>演示“新建 → 映射 → 错误定位 → 修正 → 预览”链路；使用隔离演示数据，提交的正式能力由 T06/T21/T22/T24 承接。</p></div>
      <div class="head-actions"><a class="btn ghost" href="#/syncs">取消并返回</a></div>
    </div>
    <section class="card stack sync-wizard" data-testid="sync-wizard">
      ${stepperHtml()}
      <div class="stack sync-step-body" data-testid="sync-step-body-${state.wizardStep}">${body}</div>
    </section>`;
}

/* ------------------------------ Other pages ------------------------------ */

function renderWorkflows() {
  const writable = canDraftWrite();
  view.innerHTML = `
    <div class="page-head">
      <div><h1>工作流</h1><p>工作流列表（原型目标页，T07/T02 承接）。T01 的映射链路演示放在“新建同步”中。</p></div>
      <div class="head-actions">
        <button class="btn" type="button" data-testid="new-workflow" data-action="new-workflow" ${writable ? "" : "disabled"}>${icon("add")}新建草稿</button>
        <button class="btn primary" type="button" data-testid="open-new-sync" data-action="new-sync" ${canSyncWrite() ? "" : "disabled"}>${icon("sync")}新建同步与映射</button>
      </div>
    </div>
    <div class="notice info">${icon("info")}<div>当前正式前端没有独立映射编辑器；本原型的映射修正交互是目标设计（T21/T22/T24 承接），不是现状已交付。</div></div>
    <div class="stack" style="margin-top:14px">
      <div class="card list-card"><div><strong>订单规范化示例</strong><div class="small muted">修订 3 · 2 个节点 · 最近更新 5 分钟前（演示）</div></div><span class="badge muted">草稿</span></div>
      <div class="card list-card"><div><strong>事件时间聚合示例</strong><div class="small muted">修订 1 · 1 个节点 · 最近更新 1 小时前（演示）</div></div><span class="badge muted">草稿</span></div>
    </div>`;
}

function renderConnections() {
  const empty = state.scene === "empty";
  view.innerHTML = `
    <div class="page-head">
      <div><h1>数据连接</h1><p>统一管理可复用连接、受控密钥引用与测试（原型目标页，T06 承接）。当前正式页面仅在同步向导内嵌连接字段。</p></div>
    </div>
    ${empty
      ? `<div class="card empty-state" data-testid="connections-empty">${icon("database", 30)}<h2>还没有数据连接</h2><p>创建连接并完成测试后，可在同步任务中复用；页面不回显密钥。</p><button class="btn primary" type="button" data-action="new-sync">${icon("add")}新建同步（演示）</button></div>`
      : `<div class="table-wrap"><table class="data-table" data-testid="connections-table">
          <thead><tr><th>名称</th><th>方向</th><th>插件版本</th><th>被引用</th><th>凭据</th></tr></thead>
          <tbody>
            <tr><td>演示订单库（隔离）</td><td>来源</td><td class="mono">org.flowra.mysql.source@1.3.1</td><td>订单同步（演示）</td><td><span class="badge ok">受控密钥引用</span></td></tr>
            <tr><td>演示数仓目标（隔离）</td><td>目标</td><td class="mono">org.flowra.mysql.sink@1.3.0</td><td>订单同步（演示）</td><td><span class="badge ok">受控密钥引用</span></td></tr>
          </tbody>
        </table></div>
        <div class="notice info" style="margin-top:14px">${icon("info")}<div>原型不保存或显示任何凭据；真实连接测试、编辑、轮换与引用查看由 T06 实现。</div></div>`}`;
}

function userListHtml() {
  return state.users.map((user) => `
    <div class="card list-card" data-testid="user-row-${esc(user.name)}">
      <div><strong>${esc(user.name)}</strong><div class="small muted">角色：${esc(user.role)} · 范围：${esc(user.scope)}</div></div>
      <span class="badge ${user.role === "admin" ? "accent" : "muted"}">${esc(user.role)}</span>
    </div>`).join("");
}

function renderUserList() {
  const host = document.getElementById("user-list");
  if (host) host.innerHTML = userListHtml();
}

function renderAccess() {
  if (!canAdmin()) {
    view.innerHTML = deniedHtml("账号与权限", "管理身份 admin / 用户管理与授权");
    return;
  }
  view.innerHTML = `
    <div class="page-head">
      <div><h1>账号与权限（原型演示）</h1><p>目标：管理员创建子账号、分配角色与项目范围（T14/T15 承接）。当前基线只有固定角色与只读“我的权限”。</p></div>
    </div>
    <div class="stack">
      <section class="card stack" data-testid="create-user-card">
        <h2>创建子账号（演示）</h2>
        <p class="small muted">仅演示页面交互：不会创建真实账号；正式实现需要服务端校验、禁止越级授权与最后管理员保护。</p>
        <div class="filter-grid">
          <div class="form-field">
            <label for="new-user-name">账号名</label>
            <input id="new-user-name" class="input" data-testid="user-name" autocomplete="off" placeholder="例如 carol" aria-describedby="user-form-error">
          </div>
          <div class="form-field">
            <label for="new-user-role">角色</label>
            <select id="new-user-role" class="input" data-testid="user-role">
              <option value="designer">designer 设计者</option>
              <option value="operator">operator 运维员</option>
              <option value="viewer">viewer 只读</option>
            </select>
          </div>
          <div class="form-field">
            <label for="new-user-scope">项目范围</label>
            <select id="new-user-scope" class="input" data-testid="user-scope">
              <option value="项目 A（演示）">项目 A（演示）</option>
              <option value="项目 B（演示）">项目 B（演示）</option>
            </select>
          </div>
          <div>
            <button class="btn primary" type="button" data-testid="create-user" data-action="create-user">${icon("add")}创建子账号</button>
          </div>
        </div>
        <p class="field-error" id="user-form-error" data-testid="user-form-error" hidden></p>
      </section>
      <section class="stack">
        <h2>已有账号</h2>
        <div id="user-list" data-testid="user-list">${userListHtml()}</div>
      </section>
    </div>`;
}

function createUser() {
  const input = document.getElementById("new-user-name");
  const errorNode = document.getElementById("user-form-error");
  const name = input?.value.trim() || "";
  const showError = (message) => {
    if (!errorNode || !input) return;
    errorNode.hidden = false;
    errorNode.textContent = message;
    input.setAttribute("aria-invalid", "true");
    input.setAttribute("aria-describedby", "user-form-error");
    input.focus();
  };
  if (!/^[a-z][a-z0-9._-]{1,31}$/.test(name)) {
    showError("账号名需为 2–32 位小写字母、数字、点、下划线或连字符，且以字母开头（原型校验）。");
    return;
  }
  if (state.users.some((user) => user.name === name)) {
    showError(`账号 ${name} 已存在，请使用其他账号名（原型校验）。`);
    return;
  }
  const role = document.getElementById("new-user-role")?.value || "viewer";
  const scope = document.getElementById("new-user-scope")?.value || "项目 A（演示）";
  state.users.push({ name, role, scope });
  renderUserList();
  input.value = "";
  input.setAttribute("aria-invalid", "false");
  if (errorNode) errorNode.hidden = true;
  toast(`原型演示：已添加子账号 ${name}（${role}，${scope}）；未写入真实服务。`);
  announce(`已添加子账号 ${name}。`);
  const row = document.querySelector(`[data-testid="user-row-${CSS.escape(name)}"]`);
  row?.scrollIntoView({ block: "nearest" });
}

/* ------------------------------ Return context & routing ------------------------------ */

function startWorkerReturnContext() {
  state.returnCtx = { filters: { ...state.workerFilters }, scrollY: window.scrollY };
}

function returnToWorkers() {
  const ctx = state.returnCtx;
  if (ctx?.filters) {
    state.workerFilters = { ...ctx.filters };
    state.restoreScrollY = ctx.scrollY ?? 0;
  }
  state.returnCtx = null;
  const params = new URLSearchParams();
  if (state.workerFilters.status !== "all") params.set("status", state.workerFilters.status);
  if (state.workerFilters.pool !== "all") params.set("pool", state.workerFilters.pool);
  if (state.workerFilters.q) params.set("q", state.workerFilters.q);
  const query = params.toString();
  const target = "#/cluster" + (query ? `?${query}` : "");
  if (location.hash === target) render();
  else location.hash = target;
}

function resetDemo() {
  state.scene = "normal";
  state.mode = "light";
  state.role = "admin";
  state.workerFilters = { status: "all", pool: "all", q: "" };
  state.returnCtx = null;
  state.restoreScrollY = null;
  resetWizard();
  store.remove("t01.prototype.role");
  store.remove("t01.prototype.mode");
  syncControls();
  history.replaceState(null, "", "#/cluster");
  render();
  toast("已重置原型演示状态。");
}

const actions = {
  "skip-main": () => { document.getElementById("main-view")?.focus(); },
  "worker-link": () => { startWorkerReturnContext(); },
  "back-workers": () => returnToWorkers(),
  "return-workers": () => returnToWorkers(),
  "retry-load": () => { state.scene = "normal"; syncControls(); render(); },
  "reconnect": () => { state.scene = "normal"; syncControls(); render(); announce("已重新连接。"); },
  "reset-demo": () => resetDemo(),
  "reset-filters": () => {
    state.workerFilters = { status: "all", pool: "all", q: "" };
    updateUrlFilters();
    render();
  },
  "refresh-cluster": () => { toast("已刷新（原型演示数据）。"); render(); },
  "new-sync": () => openNewSync(),
  "wizard-next": () => {
    if (state.wizardStep < 4) {
      state.wizardStep += 1;
      render();
      requestAnimationFrame(() => document.getElementById("wizard-step-heading")?.focus());
    }
  },
  "wizard-back": () => {
    if (state.wizardStep > 1) {
      state.wizardStep = Math.max(1, state.wizardStep - 1);
      render();
      requestAnimationFrame(() => document.getElementById("wizard-step-heading")?.focus());
    }
  },
  "validate-preview": () => validateMapping(),
  "focus-error": (target) => focusMappingField(target.dataset.field),
  "back-to-mapping": () => {
    state.wizardStep = 4;
    render();
    requestAnimationFrame(() => document.getElementById("wizard-step-heading")?.focus());
  },
  "save-demo-draft": () => {
    store.set("t01.prototype.draft", JSON.stringify({ savedAt: new Date().toISOString(), mapping: state.mapping, preview: state.preview }));
    toast("已保存到隔离演示草稿（仅浏览器 localStorage，不代表正式保存）。");
  },
  "finish-demo": () => { location.hash = "#/syncs"; },
  "diagnose-demo": () => { toast("原型诊断：请沿 Worker → 运行任务 → 插件版本核对上下文（演示）。"); },
  "create-user": () => createUser(),
  "new-workflow": () => { toast("原型演示：草稿创建与画布编辑由 T07 承接；本轮可体验“新建同步与映射”。"); },
};

document.addEventListener("click", (event) => {
  const target = event.target.closest("[data-action]");
  if (!target) return;
  const action = target.dataset.action;
  if (action === "worker-link") {
    startWorkerReturnContext();
    return; // 允许链接默认跳转到 Worker 详情
  }
  if (target.tagName === "A") event.preventDefault();
  if (target.disabled) return;
  const handler = actions[action];
  if (handler) handler(target);
});

document.addEventListener("input", (event) => {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  if (target.id === "worker-search") {
    state.workerFilters.q = target.value;
    updateUrlFilters();
    renderWorkerList();
    return;
  }
  if (target.dataset.mapTarget) {
    const row = state.mapping.find((item) => item.source === target.dataset.mapTarget);
    if (row) row.target = target.value;
  }
});

document.addEventListener("change", (event) => {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  if (target.id === "role-select") {
    state.role = target.value;
    store.set("t01.prototype.role", state.role);
    render();
    return;
  }
  if (target.id === "scene-select") {
    state.scene = target.value;
    render();
    return;
  }
  if (target.id === "worker-status") {
    state.workerFilters.status = target.value;
    updateUrlFilters();
    renderWorkerList();
    return;
  }
  if (target.id === "worker-pool") {
    state.workerFilters.pool = target.value;
    updateUrlFilters();
    renderWorkerList();
    return;
  }
  if (target.dataset.mapType) {
    const row = state.mapping.find((item) => item.source === target.dataset.mapType);
    if (row) row.targetType = target.value;
  }
});

document.getElementById("proto-mode-toggle")?.addEventListener("click", () => {
  state.mode = state.mode === "dark" ? "light" : "dark";
  store.set("t01.prototype.mode", state.mode);
  applyTheme();
});

function render() {
  syncControls();
  const route = parseRoute();
  setChrome(route);
  if (state.scene === "offline") { renderOffline(); return; }
  if (state.scene === "load-error") { renderLoadError(); return; }
  const root = route.segments[0] || "cluster";
  const sub = route.segments[1];
  switch (root) {
    case "cluster":
      if (sub) renderClusterDetail(sub);
      else renderClusterList(route);
      break;
    case "tasks":
      if (sub) renderTaskDetail(sub);
      else renderTasksList();
      break;
    case "plugins":
      if (sub) renderPluginDetail(sub);
      else renderPluginsList();
      break;
    case "syncs":
      if (sub === "new") renderWizard();
      else renderSyncs();
      break;
    case "workflows":
      renderWorkflows();
      break;
    case "connections":
      renderConnections();
      break;
    case "access":
      renderAccess();
      break;
    default:
      view.innerHTML = notFoundHtml(route);
  }
}

window.addEventListener("hashchange", render);
if (!location.hash) history.replaceState(null, "", "#/cluster");
applyTheme();
render();

// Flowra Studio F06a — dependency-free single-page client.
// All plugin and draft text is inserted as text nodes, never as HTML.

const viewEl = document.getElementById("view");
const sessionEl = document.getElementById("session");
const bannerEl = document.getElementById("banner");
const toastEl = document.getElementById("toast");
// The frontend SQL plan entry is deferred for this candidate; keep the implementation for later.
const SQL_ENTRY_ENABLED = false;
const KNOWN_VIEWS = ["home", "alerts", "events", "builder", "drafts", "queue", "nodes", "node", "syncs", "sync", "job", "connections", "connection", "plugins", "plugin", "plugin-import"];

const state = {
  boot: null,
  editRevision: 0,
  settingsOpen: false,
  bootError: null,
  plugins: [],
  catalogRevision: null,
  pluginDetails: new Map(),
  pluginCatalog: null,
  pluginCatalogLoading: false,
  pluginCatalogError: null,
  pluginCatalogSkeletonVisible: false,
  pluginCatalogTimer: null,
  pluginCatalogToken: 0,
  pluginDetail: null,
  pluginDetailKey: null,
  pluginDetailLoading: false,
  pluginDetailError: null,
  pluginDetailSkeletonVisible: false,
  pluginDetailTimer: null,
  pluginDetailToken: 0,
  pluginActionBusy: null,
  pluginActionError: null,
  pluginImport: {
    phase: "idle", fileName: null, fileSize: 0, fileSha: null, uploadId: null, chunkSize: 0, chunkCount: 0,
    received: [], missing: [], complete: false, expiresAtMs: null, preview: null, error: null, notice: null,
    progress: 0, resumeInfo: null, busy: false, cancelRequested: false, attempt: 0, result: null,
    selectedFile: null, restoring: false,
  },
  pluginVersionBusy: null,
  pluginVersionError: null,
  drafts: [],
  draft: null,
  selectedNodeId: null,
  nodes: [],
  nodesError: null,
  nodesLoading: false,
  nodesIncludeOffline: false,
  nodeId: null,
  node: null,
  nodeError: null,
  nodeLoading: false,
  nodeSkeletonVisible: false,
  nodeSkeletonTimer: null,
  nodeLoadToken: 0,
  nodePollTimer: null,
  nodePollError: null,
  nodeTasks: null,
  nodeTasksLoading: false,
  nodeTasksError: null,
  nodeEvents: null,
  nodeEventsLoading: false,
  nodeEventsError: null,
  nodeTasksToken: 0,
  nodeEventsToken: 0,
  nodeRenderedSignature: null,
  nodeFocusNotice: null,
  route: parseRoute(),
  samples: new Map(),
  validations: new Map(),
  previews: new Map(),
  search: "",
  dirty: false,
  saving: false,
  banner: null,
  versionPrompt: null,
  loadingDraft: false,
  builderLoadError: null,
  selectedNodeIds: new Set(),
  selectedEdgeKey: null,
  pendingConnect: null,
  clipboard: null,
  canvasView: { zoom: 1, panX: 24, panY: 24, fitted: false },
  history: { undo: [], redo: [], lastKey: null, lastAt: 0 },
  diagnostics: { status: "idle", issues: [], summary: null, plan: null, error: null, token: 0, timer: null },
  workflowPreview: { status: "idle", steps: [], token: 0, error: null, cancelled: false, currentRunId: null, currentJobId: null },
  publishState: { status: "idle", plan: null, error: null, planList: [], planListError: null, planListLoading: false },
  autosave: { timer: null, localTimer: null, retryTimer: null, localSavedAt: null, offline: false, lastError: null, blocked: false, pending: false },
  conflict: null,
  conflictBusy: false,
  recovery: null,
  recoveryChecked: null,
  savedSnapshot: null,
  builderSkeletonVisible: false,
  builderSkeletonTimer: null,
  pendingFocus: null,
  shortcutHelpOpen: false,
  syncs: [],
  syncFilter: "all",
  syncsError: null,
  syncsLoading: false,
  syncsLoaded: false,
  syncsSkeletonVisible: false,
  syncsLoadToken: 0,
  syncsSkeletonTimer: null,
  sync: null,
  syncError: null,
  syncLoading: false,
  syncBusy: false,
  syncForm: null,
  syncFormDirty: false,
  syncTableSearch: "",
  syncQuery: "",
  syncsPage: 1,
  draftsQuery: "",
  draftsPage: 1,
  nodesQuery: "",
  nodesStatus: "all",
  queueCursors: { 1: 0 },
  bootNotice: null,
  expired: false,
  leavingDialogOpen: false,
  allowNavigation: false,
  currentHash: typeof location === "undefined" ? "" : (location.hash || "#/"),
  lastRenderedHash: null,
  syncReturnHash: null,
  syncCalibration: null,
  syncDiagnosis: null,
  syncPollTimer: null,
  syncPluginLoading: false,
  job: null,
  jobId: null,
  jobError: null,
  jobLoading: false,
  jobSkeletonVisible: false,
  jobSkeletonTimer: null,
  jobLoadToken: 0,
  jobPollTimer: null,
  jobPollError: null,
  jobRenderedSignature: null,
  jobAction: null,
  jobActionUnknown: null,
  jobActionError: null,
  jobs: [],
  jobsError: null,
  jobsLoading: false,
  jobsLoaded: false,
  jobsPage: 1,
  jobsTotal: 0,
  jobsScanLimited: false,
  jobsSnapshotAtMs: null,
  jobsSkeletonVisible: false,
  jobsSkeletonTimer: null,
  jobsLoadToken: 0,
  jobsSyncOptions: null,
  jobsSyncsError: null,
  jobFilters: { status: "all", sync: "", worker: "", from: "", to: "", q: "" },
  home: null,
  homeKey: "",
  homeLoading: false,
  homeError: null,
  homeLoaded: false,
  homeSkeletonVisible: false,
  homeSkeletonTimer: null,
  homeLoadToken: 0,
  homeRenderedSignature: null,
  homePollTimer: null,
  homePollError: null,
  alertsData: null,
  alertsLoading: false,
  alertsError: null,
  alertsSkeletonVisible: false,
  alertsSkeletonTimer: null,
  alertsLoadToken: 0,
  eventsData: null,
  eventsLoading: false,
  eventsError: null,
  eventsSkeletonVisible: false,
  eventsSkeletonTimer: null,
  eventsLoadToken: 0,
  nodeMaint: { action: null, busy: false, error: null, unknown: null, result: null, preview: null, token: null, requestId: null, notice: null },
  pins: [],
  connections: [],
  connectionsLoaded: false,
  connectionsLoading: false,
  connectionsError: null,
  connectionsSkeletonVisible: false,
  connectionsSkeletonTimer: null,
  connectionsLoadToken: 0,
  connection: null,
  connectionId: null,
  connectionNew: false,
  connectionError: null,
  connectionLoading: false,
  connectionSkeletonVisible: false,
  connectionSkeletonTimer: null,
  connectionLoadToken: 0,
  connectionBusy: false,
  connectionForm: null,
  connectionDirty: false,
  connectionFormError: null,
  connectionTestError: null,
  connectionActionError: null,
  connectionNotice: null,
  connectionFocus: null,
  connectionPollTimer: null,
  connectionTestWorker: "",
};
let accountMenu = null;

class ApiError extends Error {
  constructor(error, status = 0) {
    super(error && error.message ? error.message : (error && error.code) || "请求失败");
    this.name = "ApiError";
    this.code = (error && error.code) || "request_failed";
    this.kind = (error && error.kind) || "failed";
    this.path = error && error.path;
    this.retryable = Boolean(error && error.retryable);
    this.details = error && error.details;
    this.status = status;
  }
}

function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === null || value === undefined || value === false) continue;
    if (key === "class") el.className = value;
    else if (key === "text") el.textContent = value;
    else if (key === "dataset") Object.assign(el.dataset, value);
    else if (key.startsWith("on") && typeof value === "function") {
      el.addEventListener(key.slice(2).toLowerCase(), value);
    } else if (key === "value" || key === "checked" || key === "disabled" || key === "selected") {
      el[key] = value;
    } else if (value === true) el.setAttribute(key, "");
    else el.setAttribute(key, String(value));
  }
  const append = (child) => {
    if (child === null || child === undefined || child === false) return;
    if (Array.isArray(child)) child.forEach(append);
    else if (child instanceof Node) el.appendChild(child);
    else el.appendChild(document.createTextNode(String(child)));
  };
  children.forEach(append);
  return el;
}

function icon(name, size = 16) {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("class", "icon");
  svg.setAttribute("aria-hidden", "true");
  svg.setAttribute("focusable", "false");
  svg.setAttribute("width", String(size));
  svg.setAttribute("height", String(size));
  const use = document.createElementNS(ns, "use");
  use.setAttribute("href", "#i-" + name);
  svg.appendChild(use);
  return svg;
}

function disclosureIcon() {
  return h("span", { class: "disclosure-icon", "aria-hidden": "true" }, icon("chevron-down", 14));
}

function disclosureSummary(attrs, ...children) {
  const attributes = attrs && typeof attrs === "object" && !(attrs instanceof Node) ? { ...attrs } : {};
  const label = attributes.text;
  delete attributes.text;
  const content = attrs && typeof attrs === "object" && !(attrs instanceof Node) ? children : [attrs, ...children];
  return h("summary", attributes, disclosureIcon(),
    label ? h("span", { class: "summary-label", text: label }) : null, ...content);
}

function flowBadge(text) {
  const parts = String(text || "").split("→").map((part) => part.trim()).filter(Boolean);
  const from = parts[0] || "";
  const to = parts.slice(1).join(" → ");
  return h("span", {
    class: "badge info flow-badge", role: "img", "data-testid": "intent-flow-badge",
    "aria-label": parts.length > 1 ? `流向：${from} 到 ${to}` : String(text || ""),
  },
    h("span", { text: from }),
    parts.length > 1 ? icon("arrow-right", 13) : null,
    parts.length > 1 ? h("span", { text: to }) : null);
}

function backLink(href, testId, label, extra = {}) {
  return h("a", { class: "btn ghost small back-link", href, "data-testid": testId, ...extra },
    icon("arrow-left", 14), h("span", { text: label }));
}

const themes = { indigo: "靛蓝", iris: "鸢尾", amber: "琥珀", teal: "青瓷" };
const reducedMotionQuery = matchMedia("(prefers-reduced-motion: reduce)");
const SKELETON_DELAY_MS = 140;
function prefersReducedMotion() { return reducedMotionQuery.matches; }

function preference(key) {
  try { return localStorage.getItem("flowra-studio-" + key); } catch { return null; }
}

function remember(key, value) {
  try { localStorage.setItem("flowra-studio-" + key, value); } catch { /* session only */ }
}

function initAppearance() {
  const root = document.documentElement;
  const palette = document.getElementById("theme-toggle");
  const mode = document.getElementById("mode-toggle");
  const panel = document.getElementById("panel-toggle");
  const system = matchMedia("(prefers-color-scheme: dark)");
  const saved = preference("mode");
  let explicit = ["light", "dark"].includes(saved) ? saved : null;
  function setTheme(id) {
    const theme = Object.hasOwn(themes, id) ? id : "indigo";
    root.dataset.theme = theme;
    palette.title = "切换强调色（当前为" + themes[theme] + "）";
    palette.setAttribute("aria-label", palette.title);
  }
  function setMode() {
    root.dataset.mode = explicit || (system.matches ? "dark" : "light");
    const dark = root.dataset.mode === "dark";
    mode.replaceChildren(icon(dark ? "sun" : "moon"));
    mode.title = dark ? "切换到浅色模式" : "切换到深色模式";
    mode.setAttribute("aria-label", mode.title);
  }
  function setPanel(collapsed) {
    root.classList.toggle("collapsed", collapsed);
    panel.setAttribute("aria-expanded", String(!collapsed));
    panel.title = collapsed ? "展开侧栏" : "折叠侧栏";
    panel.setAttribute("aria-label", panel.title);
  }
  setTheme(preference("theme"));
  setMode();
  setPanel(preference("sidebar") === "collapsed");
  system.addEventListener("change", setMode);
  palette.onclick = () => {
    const keys = Object.keys(themes);
    setTheme(keys[(keys.indexOf(root.dataset.theme) + 1) % keys.length]);
    remember("theme", root.dataset.theme);
    setToast("强调色已切换为" + themes[root.dataset.theme], "ok");
  };
  mode.onclick = () => {
    explicit = root.dataset.mode === "dark" ? "light" : "dark";
    setMode();
    remember("mode", explicit);
  };
  panel.onclick = () => {
    setPanel(!root.classList.contains("collapsed"));
    remember("sidebar", root.classList.contains("collapsed") ? "collapsed" : "expanded");
  };
}

async function apiRequest(method, path, body, attempt = 0) {
  const init = { method, headers: {} };
  if (body !== undefined) {
    init.headers["Content-Type"] = "application/json";
    init.body = JSON.stringify(body);
  }
  let response;
  try {
    response = await fetch(path, init);
  } catch {
    throw new ApiError({ code: "studio_unreachable", kind: "unavailable", retryable: true, message: "无法连接 Studio 服务，请确认 flowra-studio 仍在运行。" });
  }
  let data;
  try {
    data = await response.json();
  } catch {
    throw new ApiError({ code: "invalid_response", kind: "failed", message: `Studio 返回了无法解析的响应（HTTP ${response.status}）。` }, response.status);
  }
  // A burst of reads on startup can fill a small management queue.
  // Retry only explicit backpressure on reads, never replay a mutation.
  if (method === "GET" && data.error?.code === "server_busy" && attempt < 3) {
    await new Promise((resolve) => setTimeout(resolve, 100 * 2 ** attempt));
    return apiRequest(method, path, body, attempt + 1);
  }
  if (response.status === 401 && state.boot) expireSession();
  if (!response.ok || data.ok === false) throw new ApiError(data.error || { code: `http_${response.status}` }, response.status);
  return data;
}

const api = {
  studio: () => apiRequest("GET", "/api/v1/studio"),
  plugins: (cursor = null) => apiRequest("GET", `/api/v1/plugins?limit=200${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`),
  plugin: (id, version) => apiRequest("GET", `/api/v1/plugins/${encodeURIComponent(`${id}@${version}`)}`),
  pluginCatalog: (params = {}) => apiRequest("GET", "/api/v1/plugins/catalog" + querySuffix(params)),
  pluginAction: (ref, action, requestId) => apiRequest("POST", `/api/v1/plugins/${encodeURIComponent(ref)}/${action}`, { requestId }),
  pluginImportBegin: (body) => apiRequest("POST", "/api/v1/plugins/import/begin", body),
  pluginImportChunk: (body) => apiRequest("POST", "/api/v1/plugins/import/chunk", body),
  pluginImportStatus: (uploadId) => apiRequest("GET", `/api/v1/plugins/import/status?uploadId=${encodeURIComponent(uploadId)}`),
  pluginImportPreview: (uploadId) => apiRequest("POST", "/api/v1/plugins/import/preview", { uploadId }),
  pluginImportCommit: (body) => apiRequest("POST", "/api/v1/plugins/import/commit", body),
  pluginImportAbort: (uploadId, requestId) => apiRequest("POST", "/api/v1/plugins/import/abort", { uploadId, requestId }),
  pluginSwitch: (body) => apiRequest("POST", "/api/v1/plugins/version/switch", body),
  pluginUninstall: (ref, requestId) => apiRequest("POST", `/api/v1/plugins/${encodeURIComponent(ref)}/uninstall`, { requestId }),
  nodes: (cursor, includeOffline = false) => {
    const params = new URLSearchParams();
    if (cursor) params.set("cursor", cursor);
    if (includeOffline) params.set("includeOffline", "1");
    const query = params.toString();
    return apiRequest("GET", "/api/v1/nodes" + (query ? "?" + query : ""));
  },
  node: (id) => apiRequest("GET", `/api/v1/nodes/${encodeURIComponent(id)}`),
  nodeTasks: (id, scope, page = 1, limit = 8) => apiRequest("GET", `/api/v1/jobs?worker=${encodeURIComponent(id)}&scope=${encodeURIComponent(scope)}&limit=${limit}&page=${page}`),
  nodeEvents: (id, cursor = null, limit = 10) => apiRequest("GET", `/api/v1/nodes/${encodeURIComponent(id)}/events?limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`),
  job: (id) => apiRequest("GET", `/api/v1/jobs/${encodeURIComponent(id)}`),
  jobs: (query = "") => apiRequest("GET", "/api/v1/jobs" + (query ? `?${query}` : "")),
  drafts: () => apiRequest("GET", "/api/v1/drafts?limit=200"),
  draft: (id) => apiRequest("GET", `/api/v1/drafts/${encodeURIComponent(id)}`),
  createDraft: (payload) => apiRequest("POST", "/api/v1/drafts", payload),
  deleteDraft: ({id,revision}) => apiRequest("POST", "/api/v1/drafts/" + encodeURIComponent(id) + "/delete", {expectedRevision: revision}),
  updateDraft: (id, payload) => apiRequest("PUT", `/api/v1/drafts/${encodeURIComponent(id)}`, payload),
  queue: (cursor) => apiRequest("GET", `/api/v1/scheduling/queue?cursor=${encodeURIComponent(cursor)}`),
  placement: (spec) => apiRequest("POST", "/api/v1/jobs/placement-preview", spec),
  validate: (spec) => apiRequest("POST", "/api/v1/jobs/validate", spec),
  submit: (spec) => apiRequest("POST", "/api/v1/jobs/submit", spec),
  preview: (spec) => apiRequest("POST", "/api/v1/jobs/preview", spec),
  diagnose: (payload) => apiRequest("POST", "/api/v1/plans/diagnose", payload),
  validatePlan: (payload) => apiRequest("POST", "/api/v1/plans/validate", payload),
  publishPlan: (payload) => apiRequest("POST", "/api/v1/plans/publish", payload),
  plans: (taskId) => apiRequest("GET", "/api/v1/plans?limit=200" + (taskId ? `&taskId=${encodeURIComponent(taskId)}` : "")),
  plan: (planId) => apiRequest("GET", `/api/v1/plans/${encodeURIComponent(planId)}`),
  cancelRun: (runId, requestId) => apiRequest("POST", `/api/v1/runs/${encodeURIComponent(runId)}/cancel`, { requestId }),
  syncs: (cursor = null) => apiRequest("GET", `/api/v1/syncs?limit=200${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`),
  sync: (id) => apiRequest("GET", `/api/v1/syncs/${encodeURIComponent(id)}`),
  saveSync: (payload) => apiRequest("POST", "/api/v1/syncs", payload),
  syncAction: (id, action, body = {}) => apiRequest("POST", `/api/v1/syncs/${encodeURIComponent(id)}/${action}`, body),
  connections: (query = "") => apiRequest("GET", "/api/v1/connections" + (query ? `?${query}` : "")),
  connection: (id) => apiRequest("GET", `/api/v1/connections/${encodeURIComponent(id)}`),
  saveConnection: (payload, update = false) => update
    ? apiRequest("PUT", `/api/v1/connections/${encodeURIComponent(payload.id)}`, payload)
    : apiRequest("POST", "/api/v1/connections", payload),
  testConnection: (id, body = {}) => apiRequest("POST", `/api/v1/connections/${encodeURIComponent(id)}/test`, body),
  connectionAction: (id, action, body = {}) => apiRequest("POST", `/api/v1/connections/${encodeURIComponent(id)}/${action}`, body),
  workbench: (params = {}) => apiRequest("GET", "/api/v1/workbench" + querySuffix(params)),
  alerts: (params = {}) => apiRequest("GET", "/api/v1/alerts" + querySuffix(params)),
  eventsSearch: (params = {}) => apiRequest("GET", "/api/v1/events" + querySuffix(params)),
  event: (seq) => apiRequest("GET", `/api/v1/events/${encodeURIComponent(seq)}`),
  nodeMaintenance: (id, action, body = {}) => apiRequest("POST", `/api/v1/nodes/${encodeURIComponent(id)}/${action}`, body),
};

function querySuffix(params = {}) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value === null || value === undefined || value === "") continue;
    query.set(key, String(value));
  }
  const text = query.toString();
  return text ? `?${text}` : "";
}

function parseRoute() {
  const raw = location.hash.replace(/^#\/?/, "");
  const [path, query = ""] = raw.split("?");
  const params = new URLSearchParams(query);
  const view = KNOWN_VIEWS.includes(path) ? path : (path === "" ? "builder" : "notfound");
  const stepText = params.get("step");
  const stepNumber = stepText && /^[1-5]$/.test(stepText) ? Number(stepText) : null;
  const pageText = params.get("page");
  const pageNumber = pageText && /^[1-9][0-9]{0,5}$/.test(pageText) ? Number(pageText) : 1;
  const workerId = params.get("id");
  const tabText = params.get("tab");
  const nodeTabs = ["overview", "resources", "plugins", "tasks", "events", "config", "maintenance"];
  const syncTabs = ["overview", "attempts", "operations", "checkpoint", "diagnostics", "config"];
  const tab = view === "node"
    ? (nodeTabs.includes(tabText) ? tabText : "overview")
    : (view === "sync" && syncTabs.includes(tabText) ? tabText : null);
  const backText = params.get("back");
  const back = backText && backText.startsWith("#/") && backText.length <= 2048 ? backText : null;
  const atText = params.get("at");
  const atMs = atText && /^[0-9]{1,16}$/.test(atText) ? Number(atText) : null;
  const fromText = params.get("from");
  const toText = params.get("to");
  const alertId = view === "alerts" ? params.get("id") : null;
  const eventText = params.get("event");
  const eventSeq = view === "events" && eventText && /^[0-9]{1,18}$/.test(eventText) ? eventText : null;
  const pluginId = view === "plugin" ? params.get("id") : null;
  const pluginVersion = view === "plugin" ? params.get("version") : null;
  return { view, rawPath: path, draftId: params.get("draft"), nodeId: params.get("node"),
    selectedIds: (params.get("sel") || "").split(",").map((id) => id.trim()).filter(Boolean).slice(0, 64),
    syncId: params.get("syncId") || params.get("id"), newGroup: params.get("newGroup") === "1", step: stepNumber,
    newSync: params.get("new") === "1", sourceConn: params.get("sourceConn") || null, targetConn: params.get("targetConn") || null,
    connectionId: params.get("id") || null, newConnection: params.get("new") === "1",
    status: params.get("status") || null, q: params.get("q") || "", page: pageNumber,
    cursor: params.get("cursor") || null, workerId, tab, back,
    plugin: params.get("plugin") || null, jobId: params.get("job") || null, atMs,
    runId: params.get("run") || null,
    syncFilter: params.get("sync") || null,
    groupFilter: params.get("group") || null,
    workerFilter: params.get("worker") || null,
    from: fromText && /^[0-9]{1,16}$/.test(fromText) ? fromText : null,
    to: toText && /^[0-9]{1,16}$/.test(toText) ? toText : null,
    alertId, eventSeq,
    severity: params.get("severity") || null, kind: params.get("kind") || null,
    objectType: params.get("objectType") || null, objectId: params.get("objectId") || null,
    identity: params.get("identity") || "", operation: params.get("operation") || "", outcome: params.get("outcome") || "",
    resourceType: params.get("resourceType") || "", resourceId: params.get("resourceId") || "", requestId: params.get("requestId") || "",
    includeOffline: params.get("includeOffline") === "1",
    pluginId, pluginVersion,
    capability: params.get("capability") || null, family: params.get("family") || null,
    pluginType: params.get("type") || null };
}

function routeHash(view, { draftId = null, nodeId = null, sel = null, syncId = null, step = null, newGroup = false,
  status = null, q = "", page = 1, cursor = null, workerId = null, tab = null, back = null,
  plugin = null, jobId = null, atMs = null, includeOffline = false, runId = null,
  syncFilter = null, groupFilter = null, workerFilter = null, from = null, to = null,
  newSync = false, sourceConn = null, targetConn = null, newConnection = false,
  alertId = null, eventSeq = null, severity = null, kind = null, objectType = null, objectId = null,
  identity = null, operation = null, outcome = null, resourceType = null, resourceId = null, requestId = null,
  pluginId = null, pluginVersion = null, capability = null, family = null, pluginType = null } = {}) {
  const params = new URLSearchParams();
  if (draftId) params.set("draft", draftId);
  if (nodeId) params.set("node", nodeId);
  if (sel) params.set("sel", sel);
  if (syncId) params.set("syncId", syncId);
  if (newGroup) params.set("newGroup", "1");
  if (step) params.set("step", String(step));
  if (status) params.set("status", status);
  if (q) params.set("q", q);
  if (Number(page) > 1) params.set("page", String(page));
  if (cursor !== null && cursor !== undefined && String(cursor) !== "" && String(cursor) !== "0") params.set("cursor", String(cursor));
  if (workerId) params.set("id", workerId);
  if (tab && tab !== "overview") params.set("tab", tab);
  if (back) params.set("back", back);
  if (plugin) params.set("plugin", plugin);
  if (jobId) params.set("job", jobId);
  if (atMs) params.set("at", String(atMs));
  if (includeOffline) params.set("includeOffline", "1");
  if (runId) params.set("run", runId);
  if (syncFilter) params.set("sync", syncFilter);
  if (groupFilter) params.set("group", groupFilter);
  if (workerFilter) params.set("worker", workerFilter);
  if (from) params.set("from", String(from));
  if (to) params.set("to", String(to));
  if (newSync || newConnection) params.set("new", "1");
  if (sourceConn) params.set("sourceConn", sourceConn);
  if (targetConn) params.set("targetConn", targetConn);
  if (alertId) params.set("id", alertId);
  if (eventSeq) params.set("event", String(eventSeq));
  if (severity) params.set("severity", severity);
  if (kind) params.set("kind", kind);
  if (objectType) params.set("objectType", objectType);
  if (objectId) params.set("objectId", objectId);
  if (identity) params.set("identity", identity);
  if (operation) params.set("operation", operation);
  if (outcome) params.set("outcome", outcome);
  if (resourceType) params.set("resourceType", resourceType);
  if (resourceId) params.set("resourceId", resourceId);
  if (requestId) params.set("requestId", requestId);
  if (pluginId) params.set("id", pluginId);
  if (pluginVersion) params.set("version", pluginVersion);
  if (capability) params.set("capability", capability);
  if (family) params.set("family", family);
  if (pluginType) params.set("type", pluginType);
  const query = params.toString();
  return `#/${view}${query ? `?${query}` : ""}`;
}

function replaceHash(target) {
  history.replaceState(history.state, "", target);
}

function go(view, options = {}, replace = false) {
  const target = routeHash(view, options);
  if ((location.hash || "#/") === target) {
    onRoute();
  } else if (replace) {
    replaceHash(target);
    onRoute();
  } else {
    location.hash = target;
  }
}

function updateRouteQuery(view, options, replace = true) {
  const target = routeHash(view, options);
  if (location.hash === target) return false;
  if (replace) replaceHash(target);
  else { location.hash = target; return true; }
  state.route = parseRoute();
  updateNav();
  return false;
}

function refreshRouteFromUrl() {
  state.route = parseRoute();
}

let modalSeq = 0;
function openModal({ title, description = null, body = null, actions = [], testId = null, danger = false,
  dismissible = true, className = "", trigger = null }) {
  return new Promise((resolve) => {
    const opener = trigger || document.activeElement;
    const id = ++modalSeq;
    const titleId = `modal-title-${id}`;
    const descId = description ? `modal-desc-${id}` : null;
    let settled = false;
    const dialog = h("dialog", {
      class: `modal-dialog${danger ? " danger" : ""}${className ? ` ${className}` : ""}`,
      "aria-labelledby": titleId,
      "aria-label": title,
      tabindex: "-1",
      ...(descId ? { "aria-describedby": descId } : {}),
      ...(testId ? { "data-testid": testId } : {}),
    });
    const finish = (value) => {
      if (settled) return;
      settled = true;
      const complete = () => {
        if (dialog.open) dialog.close();
        dialog.remove();
        if (opener && opener.isConnected && typeof opener.focus === "function") opener.focus({ preventScroll: true });
        else if (viewEl?.isConnected) viewEl.focus({ preventScroll: true });
        resolve(value);
      };
      if (prefersReducedMotion() || typeof dialog.animate !== "function" || !dialog.open) {
        complete();
        return;
      }
      dialog.classList.add("closing");
      let ended = false;
      const end = () => { if (ended) return; ended = true; complete(); };
      try {
        const animation = dialog.animate(
          [{ opacity: 1, transform: "translateY(0) scale(1)" }, { opacity: 0, transform: "translateY(4px) scale(.98)" }],
          { duration: 120, easing: "cubic-bezier(.2, 0, .2, 1)", fill: "forwards" },
        );
        animation.addEventListener("finish", end);
        animation.addEventListener("cancel", end);
      } catch { end(); return; }
      setTimeout(end, 220);
    };
    const head = h("div", { class: "modal-close-row" }, h("h2", { id: titleId, text: title }));
    if (dismissible) {
      head.appendChild(h("button", { type: "button", class: "icon-button", "aria-label": "关闭", title: "关闭", onClick: () => finish(null) }, icon("close")));
    }
    dialog.appendChild(head);
    if (description) dialog.appendChild(h("p", { id: descId, text: description }));
    if (body) dialog.appendChild(h("div", { class: "modal-body" }, body));
    let initialControl = null;
    if (actions.length) {
      const row = h("div", { class: "modal-actions" });
      for (const action of actions) {
        const button = h("button", {
          type: "button",
          class: `btn ${action.className || ""}`.trim(),
          ...(action.testId ? { "data-testid": action.testId } : {}),
          onClick: () => finish(action.value),
        }, action.label);
        row.appendChild(button);
        if (action.initial) initialControl = button;
      }
      dialog.appendChild(row);
    }
    dialog.addEventListener("cancel", (event) => {
      event.preventDefault();
      if (dismissible) finish(null);
    });
    dialog.addEventListener("keydown", (event) => {
      if (event.key !== "Tab") return;
      const focusables = [...dialog.querySelectorAll('button, a[href], input, select, textarea, [tabindex]:not([tabindex="-1"])')]
        .filter((el) => el instanceof HTMLElement && !el.disabled && !el.hidden && el.offsetParent !== null);
      if (!focusables.length) { event.preventDefault(); dialog.focus(); return; }
      const first = focusables[0];
      const last = focusables[focusables.length - 1];
      const active = document.activeElement;
      if (event.shiftKey && (active === first || !dialog.contains(active))) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && (active === last || !dialog.contains(active))) {
        event.preventDefault();
        first.focus();
      }
    });
    dialog.addEventListener("click", (event) => {
      if (event.target === dialog && dismissible) finish(null);
    });
    document.body.appendChild(dialog);
    dialog.showModal();
    (initialControl || dialog.querySelector("button, input, select, textarea"))?.focus();
  });
}

function confirmDialog({ title, description, confirmLabel = "确认", cancelLabel = "取消",
  tone = "danger", testId = "confirm-dialog", trigger = null }) {
  return openModal({
    title,
    description,
    testId,
    trigger,
    danger: tone === "danger",
    actions: [
      { label: cancelLabel, value: false, className: "btn ghost", testId: `${testId}-cancel`, initial: true },
      { label: confirmLabel, value: true, className: tone === "danger" ? "btn danger-solid" : "btn primary", testId: `${testId}-confirm` },
    ],
  }).then((value) => value === true);
}

function errorNotice(error, {
  title = "请求失败", testId = null, hint = null, retry = null, tone = "error",
  object = null, impact = null, next = null, hintTestId = null,
} = {}) {
  const g = errorGuidance(error, { object, impact, next });
  const base = testId || "error";
  const detail = {
    code: g.code,
    status: error?.status ?? null,
    kind: error?.kind ?? null,
    retryable: Boolean(error?.retryable),
    path: g.path,
    message: g.message || title,
    guidance: { object: g.object, impact: g.impact, next: g.next },
  };
  return h("div", {
    class: `notice ${tone}`, role: tone === "error" ? "alert" : "status",
    ...(testId ? { "data-testid": testId } : {}), "data-error-code": g.code,
  },
    icon("warning", 18),
    h("div", { class: "grow error-guidance" },
      h("div", { class: "error-heading" },
        h("strong", { text: title }),
        h("code", { class: "mono error-code", "data-testid": `${base}-code`, text: g.code }),
        copyCodeButton(g.code, { testId: "error-copy-code" })),
      g.message && g.message !== g.code ? h("div", { class: "small error-message", text: g.message }) : null,
      g.path ? h("div", { class: "small mono error-path", text: g.path }) : null,
      h("dl", { class: "error-facts" },
        h("dt", { text: "对象" }), h("dd", { "data-testid": `${base}-object`, text: g.object }),
        h("dt", { text: "影响" }), h("dd", { "data-testid": `${base}-impact`, text: g.impact }),
        h("dt", { text: "下一步" }), h("dd", { "data-testid": `${base}-next`, text: g.next })),
      hint ? h("div", { class: "small error-hint", ...(hintTestId ? { "data-testid": hintTestId } : {}), text: hint }) : null,
      h("details", { class: "error-details" },
        disclosureSummary({ text: "错误详情（可复制编码）" }),
        h("pre", { text: JSON.stringify(detail, null, 2) }))),
    retry ? h("button", { type: "button", class: "btn small", onClick: retry }, icon("refresh"), "重试") : null);
}

function notice(kind, title, description = "", options = {}) {
  return h("div", { class: `notice ${kind}`, role: kind === "error" ? "alert" : "status", ...(options.testId ? { "data-testid": options.testId } : {}) },
    icon(kind === "ok" ? "check" : kind === "warn" || kind === "error" ? "warning" : "info", 18),
    h("div", { class: "grow" }, h("strong", { text: title }), description ? h("div", { class: "small", text: description }) : null),
    options.action || null);
}

function pageHead(title, subtitle, actions = [], testId = null) {
  return h("div", { class: "page-head", ...(testId ? { "data-testid": testId } : {}) },
    h("div", {}, h("h1", { text: title }), subtitle ? h("p", { class: "page-subtitle", text: subtitle }) : null),
    actions.length ? h("div", { class: "head-actions" }, ...actions) : null);
}

function pager({ page, total, pageSize, onPage, label = "分页" }) {
  const pages = Math.max(1, Math.ceil(total / pageSize));
  if (pages <= 1) return null;
  const current = Math.min(Math.max(1, page), pages);
  return h("nav", { class: "pager", "aria-label": label },
    h("span", { class: "pager-info", "data-testid": "pager-info", text: `第 ${current} / ${pages} 页 · 共 ${total} 项` }),
    h("div", { class: "pager-controls" },
      h("button", { type: "button", class: "btn small", "data-testid": "pager-prev", disabled: current <= 1,
        onClick: () => onPage(current - 1), text: "上一页" }),
      h("button", { type: "button", class: "btn small", "data-testid": "pager-next", disabled: current >= pages,
        onClick: () => onPage(current + 1), text: "下一页" })));
}

const scrollMemory = new Map();
let scrollSaveTimer = null;
function loadScrollMemory() {
  try {
    const raw = sessionStorage.getItem("flowra-studio-scroll");
    if (!raw) return;
    for (const [key, value] of Object.entries(JSON.parse(raw))) {
      if (typeof key === "string" && Number.isFinite(value)) scrollMemory.set(key, value);
    }
  } catch { /* storage unavailable */ }
}
function persistScrollMemory() {
  try {
    const entries = [...scrollMemory.entries()].slice(-40);
    sessionStorage.setItem("flowra-studio-scroll", JSON.stringify(Object.fromEntries(entries)));
  } catch { /* session only */ }
}
function rememberScrollNow() {
  const key = location.hash || "#/";
  scrollMemory.set(key, Math.max(0, window.scrollY));
  if (scrollMemory.size > 40) scrollMemory.delete(scrollMemory.keys().next().value);
  persistScrollMemory();
}
function restoreScrollFor(hash) {
  const y = scrollMemory.get(hash || "#/") ?? 0;
  requestAnimationFrame(() => requestAnimationFrame(() => {
    window.scrollTo(0, y);
    if (state.lastRenderedHash === (hash || "#/")) state.lastRenderedHash = null;
  }));
}

function resetUserState() {
  stopSyncPolling();
  stopNodePoll();
  stopJobPolling();
  clearDraftTimers();
  state.boot = null;
  state.bootError = null;
  state.drafts = [];
  state.draft = null;
  state.selectedNodeId = null;
  state.selectedNodeIds = new Set();
  state.selectedEdgeKey = null;
  state.pendingConnect = null;
  state.pendingFocus = null;
  state.clipboard = null;
  state.history = { undo: [], redo: [], lastKey: null, lastAt: 0 };
  state.diagnostics = { status: "idle", issues: [], summary: null, plan: null, error: null, token: (state.diagnostics?.token || 0) + 1, timer: null };
  state.workflowPreview = { status: "idle", steps: [], token: (state.workflowPreview?.token || 0) + 1, error: null, cancelled: false, currentRunId: null, currentJobId: null };
  state.publishState = { status: "idle", plan: null, error: null, planList: [], planListError: null, planListLoading: false };
  state.autosave = { timer: null, localTimer: null, retryTimer: null, localSavedAt: null, offline: false, lastError: null, blocked: false, pending: false };
  state.conflict = null;
  state.recovery = null;
  state.recoveryChecked = null;
  state.builderLoadError = null;
  state.builderSkeletonVisible = false;
  state.savedSnapshot = null;
  state.nodes = [];
  state.nodesError = null;
  state.nodeId = null;
  state.node = null;
  state.nodeError = null;
  state.nodeLoading = false;
  state.nodeSkeletonVisible = false;
  state.nodeLoadToken++;
  if (state.nodeSkeletonTimer) { clearTimeout(state.nodeSkeletonTimer); state.nodeSkeletonTimer = null; }
  state.nodePollError = null;
  state.nodeTasks = null;
  state.nodeTasksError = null;
  state.nodeEvents = null;
  state.nodeEventsError = null;
  state.nodeRenderedSignature = null;
  state.plugins = [];
  state.pluginDetails = new Map();
  state.catalogRevision = null;
  state.samples = new Map();
  state.validations = new Map();
  state.previews.forEach(clearPreviewTimer);
  state.previews = new Map();
  state.syncs = [];
  state.syncsError = null;
  state.syncsLoading = false;
  state.syncsLoaded = false;
  state.syncsSkeletonVisible = false;
  state.syncsLoadToken++;
  if (state.syncsSkeletonTimer) { clearTimeout(state.syncsSkeletonTimer); state.syncsSkeletonTimer = null; }
  state.sync = null;
  state.syncError = null;
  state.syncForm = null;
  state.syncFormDirty = false;
  state.syncDiagnosis = null;
  state.syncCalibration = null;
  state.job = null;
  state.jobId = null;
  state.jobError = null;
  state.jobLoading = false;
  state.jobSkeletonVisible = false;
  state.jobLoadToken++;
  if (state.jobSkeletonTimer) { clearTimeout(state.jobSkeletonTimer); state.jobSkeletonTimer = null; }
  state.jobPollError = null;
  state.jobRenderedSignature = null;
  state.jobAction = null;
  state.jobActionUnknown = null;
  state.jobActionError = null;
  state.jobs = [];
  state.jobsError = null;
  state.jobsLoading = false;
  state.jobsLoaded = false;
  state.jobsPage = 1;
  state.jobsTotal = 0;
  state.jobsScanLimited = false;
  state.jobsSnapshotAtMs = null;
  state.jobsSkeletonVisible = false;
  state.jobsLoadToken++;
  if (state.jobsSkeletonTimer) { clearTimeout(state.jobsSkeletonTimer); state.jobsSkeletonTimer = null; }
  state.jobsSyncOptions = null;
  state.jobsSyncsError = null;
  state.jobFilters = { status: "all", sync: "", worker: "", from: "", to: "", q: "" };
  state.versionPrompt = null;
  state.dirty = false;
  state.leavingDialogOpen = false;
  state.allowNavigation = false;
  state.route = parseRoute();
  try {
    for (const key of ["flowra-studio-scroll", "flowra-studio-queue-cursors", "flowra-studio-sync-return"]) {
      sessionStorage.removeItem(key);
    }
  } catch { /* session only */ }
  scrollMemory.clear();
  teardownAccountMenu();
  sessionEl.replaceChildren();
}

function randomHex(bytes = 6) {
  const data = new Uint8Array(bytes);
  crypto.getRandomValues(data);
  return Array.from(data, (byte) => byte.toString(16).padStart(2, "0")).join("");
}

function formatTime(ms) {
  if (!ms) return "—";
  return new Date(ms).toLocaleString("zh-CN", { hour12: false });
}

function nodeIdFor(prefix = "node") {
  return `${prefix}-${randomHex(6)}`;
}

function isTerminal(stateName) {
  return ["Completed", "Failed", "Cancelled"].includes(stateName);
}

function pluginTypeLabel(type) {
  return { source: "数据源", transform: "处理插件", sink: "写入目标" }[type] || type || "插件";
}

const stages = {
  source: ["数据源", "Source", "dns"],
  transform: ["处理插件", "Transform", "transform"],
  action: ["行动插件", "Action", "play"],
  sink: ["写入目标", "Sink", "database"],
};
function stageOf(plugin) {
  return plugin.type === "transform" && plugin.category === "行动" ? "action" : plugin.type;
}

/* --------------------- T03 naming dictionary and guidance --------------------- */

// Canonical user-facing vocabulary. Machine IDs, historical plugin packages,
// protocol versions and API field names are never changed here; this dictionary
// only controls presentation, search aliases and help text.
const NAMING = {
  intents: [
    {
      id: "ship-orders-to-kafka",
      phrase: "将订单发到 Kafka",
      testId: "intent-to-kafka",
      badge: "数据库变更 → Kafka",
      summary: "来源先选数据库数据源（如 MySQL 数据源），再到下方结果选“添加节点”把目标插件加入草稿。",
      alt: "要找从 Kafka 读取并写回数据库的目标？改用上方“消费后写回数据库”。",
      pluginIds: ["org.flowra.kafka.sink"],
      aliases: ["把订单发到 Kafka", "订单发到 Kafka", "写入 Kafka"],
    },
    {
      id: "consume-and-write-db",
      phrase: "消费后写回数据库",
      testId: "intent-consume-db",
      badge: "读取 Kafka → 专用镜像表",
      summary: "下方结果分别用于读取与写入：来源选“添加节点”加入读取插件，写入目标选“添加节点”加入镜像表插件。",
      alt: "",
      pluginIds: ["org.flowra.kafka.source", "org.flowra.kafka.mirror"],
      aliases: ["Kafka 写回数据库", "写回数据库", "消费 Kafka 写回"],
    },
  ],
  plugins: {
    "org.flowra.kafka.sink": {
      displayName: "写入 Kafka（数据库变更）",
      description: "把数据库变更事件批量发送到 Kafka 主题。",
      direction: "MySQL / PostgreSQL 数据库变更 → Kafka 主题",
      limits: "仅写入变更事件，不写回数据库；每个同步任务固定单表、单分区；至少一次，按事件 ID 去重。",
      formats: "Flowra JSON v1 / Canal JSON / Debezium JSON",
      protocol: "Rust 原生",
      aliases: ["Kafka CDC 批量写入", "写入 Kafka", "将订单发到 Kafka", "数据库变更写入 Kafka", "MySQL → Kafka", "PostgreSQL → Kafka"],
    },
    "org.flowra.kafka.source": {
      displayName: "读取 Kafka 变更",
      description: "从 Kafka 读取变更消息并写入共享变更批次。",
      direction: "Kafka 分区 → 共享变更批次（读取消息）",
      limits: "仅独立作业，尚未接入托管同步；必须显式指定分区与序号；跨分区不保证全局顺序；不写回数据库。",
      notes: "快照与批次写入共享 PostgreSQL。",
      protocol: "Rust 原生",
      aliases: ["Kafka 分区变更读取", "消费 Kafka", "读取 Kafka", "Kafka 输入", "消费后写回数据库"],
    },
    "org.flowra.kafka.mirror": {
      displayName: "Kafka → 数据库专用镜像表",
      description: "消费 Kafka 中的变更消息并写入专用镜像表。",
      direction: "Kafka 变更 → 按主键写入专用镜像表（仅保留最新值）",
      limits: "仅独立作业，尚未接入托管同步；只写专用镜像表，不是任意业务表复制，也不是完整审计日志；至少一次，按事件 ID/主键去重。",
      formats: "仅 Flowra JSON v1",
      protocol: "Rust 原生",
      aliases: ["Kafka → MySQL / PostgreSQL 按键镜像", "Kafka 按键镜像", "消费后写回数据库", "写回数据库", "Kafka 写回 MySQL", "Kafka 写回 PostgreSQL"],
    },
    "org.flowra.mysql.source": {
      displayName: "MySQL 数据源（快照 + 实时增量）",
      description: "读取 MySQL 8.0 一致快照与 binlog 增量。",
      direction: "MySQL 数据库 → 共享暂存批次",
      limits: "需 Worker 私有连接别名、TLS 与 rust-source-v1 授权；需 Coordinator 启用共享元数据与对象存储；日志断档停止并诊断，不跳过缺口。",
      formats: "MySQL 8.0 一致快照 + binlog 增量",
      protocol: "Rust 原生 · TLS · rust-source-v1",
      aliases: ["MySQL 8 Rust 源连接器", "MySQL 源", "读取 MySQL", "MySQL 8 Rust 源"],
    },
    "org.flowra.mysql.sink": {
      displayName: "MySQL 写入目标（幂等批写）",
      description: "把共享批次写入 MySQL 目标表。",
      direction: "共享暂存批次 → MySQL 目标表",
      limits: "需 rust-sink-v1 授权与共享存储；同事务写目标表与去重账本；基线会覆盖源键并删除目标多余行；需预先准备目标表。",
      protocol: "Rust 原生 · rust-sink-v1",
      aliases: ["MySQL 8 Rust 幂等批写", "MySQL 8 Rust 目标连接器", "MySQL 目标", "写回 MySQL"],
    },
    "org.flowra.postgres.cdc": {
      displayName: "PostgreSQL 变更源（触发器 CDC）",
      description: "用单表触发器捕获 PostgreSQL 变更并按持久化序号写入共享变更流，搭配事件写入目标。",
      direction: "PostgreSQL 表变更 → 共享变更流",
      limits: "单表触发器 CDC；需预先安装预置表结构；仅接受可无损 JSON 往返的列类型；搭配事件写入目标（例如写入 Kafka）。",
      aliases: ["PostgreSQL 托管变更流", "Postgres CDC", "读取 PostgreSQL 变更"],
    },
    "org.flowra.doris.sink": {
      displayName: "Doris 变更日志写入",
      description: "按共享句柄向独立 Doris 日志表批量写入变更结果，结果不明时停止确认。",
      direction: "共享变更批次 → Doris 日志表",
      limits: "仅独立作业，未接入托管同步；按共享句柄批量写入；结果不明时停止确认。",
      aliases: ["Doris 变更日志写入"],
    },
  },
  bannedTerms: ["转换算子", "行动算子", "可丢缓存", "永久删除"],
};

const ERROR_GUIDANCE = {
  resource_not_found: {
    object: "目标资源",
    impact: "服务端找不到该资源，无法读取或操作；不会修改任何数据。",
    next: "返回对应列表核对资源 ID 是否拼写正确，或该资源是否已移入回收站/删除。",
  },
  sync_not_found: {
    object: "目标同步任务",
    impact: "无法读取该同步任务的配置、进度与诊断；不会修改任何目标数据。",
    next: "返回同步任务列表，核对任务 ID、筛选条件或回收站后再打开。",
  },
  permission_denied: {
    object: "当前账号与目标资源",
    impact: "当前身份无权执行或读取该操作，服务端已拒绝，数据和配置未被改动。",
    next: "改用有权限的账号，或联系管理员授予对应资源的读取/操作权限后重试。",
  },
  untrusted_package: {
    object: "待导入的离线插件包",
    impact: "包未被登记，目录与制品对象没有变化；既有安装渠道与固定版本不受影响。",
    next: "浏览器离线导入只接受 Rust WASM 或原生包；历史 Python 进程包请改用既有受控 plugins.install 渠道，或迁移为 Rust 包后重试。",
  },
  unsupported_package_format: {
    object: "待导入的离线插件包",
    impact: "包未被上传或登记；暂存区没有新增记录。",
    next: "将 plugin.toml、schema.json 与 plugin.wasm（或 plugin.bin）放在归档根目录并打包为未压缩的 .tar 后重新选择。",
  },
  version_conflict: {
    object: "同 id@version 的已登记版本",
    impact: "拒绝覆盖已有版本；已发布任务固定的原版本与摘要保持不变。",
    next: "提升 manifest 的 version 后重新打包导入；或在目录中查看已登记版本的摘要，不要复用同一版本号。",
  },
  dependency_missing: {
    object: "当前插件声明的离线依赖",
    impact: "包不会被登记；不会自动联网下载依赖，也不会静默跳过依赖。",
    next: "先离线导入并启用满足版本约束的依赖插件，再重新预览/确认当前包。",
  },
  dependency_disabled: {
    object: "当前插件声明的离线依赖",
    impact: "包不会被登记；依赖未启用时目标版本无法被调度。",
    next: "在插件中心启用满足约束的依赖版本后重新预览/确认。",
  },
  upload_chunk_conflict: {
    object: "当前上传会话的同一分块",
    impact: "新分块未被接受，已收到的分块与目录保持不变。",
    next: "若包已变化，取消本次上传并重新选择文件；若包未变化，重新加载页面后重试续传。",
  },
  upload_expired: {
    object: "当前离线导入上传会话",
    impact: "暂存会话已过期并被清理；未登记任何插件版本。",
    next: "重新选择同一个包开始新的上传；已登记的插件与历史版本不受影响。",
  },
  upload_not_found: {
    object: "当前离线导入上传会话",
    impact: "找不到暂存会话；未登记任何插件版本。",
    next: "重新选择包开始上传；若页面刚被刷新，可取消当前会话后重新开始。",
  },
  upload_incomplete: {
    object: "当前离线导入上传会话",
    impact: "包尚未完整上传，未执行预览/登记。",
    next: "按“缺失分块”续传剩余块后再预览；不要重复上传已收到的块。",
  },
  preview_mismatch: {
    object: "预览与暂存字节的一致性",
    impact: "拒绝登记；暂存字节与预览不一致时不会写入目录。",
    next: "重新预览核对清单与摘要后再确认；若仍不一致，取消上传并重新导入。",
  },
  plugin_in_use: {
    object: "待卸载的固定版本及其引用对象",
    impact: "未卸载任何版本；任务、计划、同步、连接与历史制品保持不变。",
    next: "按错误详情列出的引用逐一迁移或删除引用对象，并处理依赖它的插件后再重试卸载。",
  },
  plugin_references_incomplete: {
    object: "卸载前的引用检查",
    impact: "因扫描达到上限无法证明未引用，本次未卸载任何版本。",
    next: "在引用对象较少时重试，或先停止/归档相关任务与同步后再检查；不得以“未看到引用”为由跳过检查。",
  },
  plugin_uninstalled: {
    object: "已卸载的插件版本",
    impact: "未改变启用状态；历史记录、固定摘要与制品对象仍可解析。",
    next: "在插件中心重新导入同版同摘要的包以恢复为已启用，或改用其他已安装版本。",
  },
  invalid_version_direction: {
    object: "升级/回退的源版本与目标版本",
    impact: "未切换任何版本，可调度状态保持不变。",
    next: "升级只能切到更高的已安装版本，回退只能切到更低的已安装版本；核对版本号后重试。",
  },
  version_not_active: {
    object: "升级/回退的源版本",
    impact: "未切换任何版本，可调度状态保持不变。",
    next: "源版本必须当前已启用；先启用或刷新详情核对当前可调度版本，再执行切换。",
  },
  login_required: {
    object: "当前登录会话",
    impact: "会话缺失或已失效，无法读取工作区数据。",
    next: "重新输入账号与密码登录；未保存的修改不会保留。",
  },
  studio_unreachable: {
    object: "flowra-studio 代理或本地网络",
    impact: "页面无法连接 Studio 服务，当前操作未提交。",
    next: "确认 flowra-studio 仍在运行且本机端口可达，然后重试。",
  },
  service_unavailable: {
    object: "Coordinator 管理接口",
    impact: "Studio 暂时无法读取协调端状态，当前操作未完成。",
    next: "确认 Coordinator 已启动且 management 配置与令牌文件有效，然后重新连接。",
  },
  invalid_response: {
    object: "Studio 服务响应",
    impact: "响应不是合法 JSON，页面无法判断操作结果。",
    next: "刷新页面核对状态；若操作写入了目标，请先查任务/作业记录再重试，避免重复提交。",
  },
  server_busy: {
    object: "Coordinator 管理队列",
    impact: "管理请求暂时无法受理，读请求已有限重试，写请求不会自动重放。",
    next: "稍等片刻后刷新或重试；写操作前先核对目标对象是否已变更，避免重复提交。",
  },
  shared_storage_required: {
    object: "Coordinator 显式共享存储配置",
    impact: "同步无法持久化检查点、共享暂存与幂等账本，测试或启动被阻止。",
    next: "按部署手册配置 storage.metadata 与 storage.objects（及凭证引用）并重启 Coordinator，再回到同步向导重试。",
  },
  mixed_sync_runtime: {
    object: "来源与写入目标插件运行时",
    impact: "来源与目标必须同为 Rust 原生或同为历史进程插件，当前组合无法保存或启动。",
    next: "把来源和写入目标改成同一运行时的插件版本后重新检查。",
  },
  outputs_pending: {
    object: "待确认的提交决议与目标批次",
    impact: "原批次目标事务结果尚未确认，校准或停止会越过待确认决议，已被拒绝。",
    next: "先点“按原决议重试”核对并完成同一批次确认，待确认消失后再校准或执行其他维护操作。",
  },
  sync_drain_required: {
    object: "仍有在途批次或未排空的同步任务",
    impact: "停止/移入回收站/接管被拒绝，避免丢失在途批次或悬空写入。",
    next: "先暂停并等待所有表进入“已暂停”，确认没有“输出待确认”批次，再预览并确认操作。",
  },
  invalid_retirement_state: {
    object: "同步任务当前退役状态",
    impact: "当前状态不允许该操作（例如尚未停止就移入回收站）。",
    next: "刷新任务状态：先排空并停止，再移入回收站；回收站中的任务用“接管”按原身份恢复。",
  },
  sync_revision_conflict: {
    object: "同步任务修订",
    impact: "页面上的任务版本已过期，本次保存或操作未覆盖服务端记录。",
    next: "刷新或重新打开任务核对最新修订，再基于最新内容保存或重试。",
  },
  event_source_mismatch: {
    object: "事件写入目标的来源别名与任务绑定",
    impact: "来源与写入目标的流标识/别名不一致，无法启动事件输出。",
    next: "核对来源与目标配置中的流标识和连接别名，修正后重新执行只读测试。",
  },
  stream_not_provisioned: {
    object: "事件流共享账本",
    impact: "目标事件流尚未在共享 PostgreSQL 预置，连接检查不写入消息。",
    next: "由管理员按部署文档执行预置脚本并登记该同步任务的流标识，然后重新检查连接。",
  },
  required_field: {
    object: "标出的插件配置字段",
    impact: "必填配置缺失，当前步骤无法保存或通过校验。",
    next: "按字段路径填写缺失值后重新保存或校验。",
  },
  invalid_input: {
    object: "当前输入或插件配置",
    impact: "输入未通过结构或格式校验，操作未向后端提交。",
    next: "按字段路径修正输入后重试。",
  },
  target_database_error: {
    object: "目标数据库事务或表结构",
    impact: "本批目标提交未确认；已提交批次与检查点保留，任务不会跳过该批继续推进。",
    next: "按诊断核对目标连接、权限、表结构与账本；修复后点“按原决议重试”同一批次，待确认期间不要校准。",
  },
  draft_conflict: {
    object: "当前草稿",
    impact: "草稿已被其他会话更新，本次保存被拒绝，未覆盖较新版本。",
    next: "先复制需要保留的修改，再点“重新加载草稿”核对最新内容后重新编辑保存。",
  },
  plugin_not_found: {
    object: "草稿引用的插件版本",
    impact: "该 id@version 不在目录中，无法读取表单或执行预览。",
    next: "由管理员安装并启用对应插件版本，确认 Worker 已注册后刷新目录。",
  },
  plugin_unavailable: {
    object: "指定 Worker 的插件注册",
    impact: "当前没有在线 Worker 注册该插件版本，作业或预览保持等待，不会自动改用未授权版本。",
    next: "核对插件版本与摘要、在 Worker 重载目录并确认节点在线，然后重试。",
  },
  stale_generation: {
    object: "旧同步代次或旧尝试",
    impact: "旧执行写入已被目标栅栏拒绝，目标行与账本保持不变。",
    next: "确认旧执行已停止，刷新任务核对最新代次，再按页面操作恢复或重试。",
  },
  stale_assignment: {
    object: "Worker 上的旧调度分配",
    impact: "该分配与协调端记录不再匹配，旧执行被拒绝。",
    next: "刷新任务或作业状态，核对当前分配与节点会话后再恢复。",
  },
  stale_sync_assignment: {
    object: "Worker 上的同步分配",
    impact: "同步任务配置或分配已变化，旧执行被拒绝。",
    next: "刷新同步任务核对修订与分配，确认旧执行停止后按原权限恢复。",
  },
  injected_failure: {
    object: "当前数据请求",
    impact: "读取未完成，页面保留已有内容并退出加载骨架。",
    next: "稍后重试；若持续失败，请复制原错误码并附上操作时间联系管理员。",
  },
  connection_not_found: {
    object: "目标数据连接",
    impact: "服务端找不到该连接，未读取或修改任何连接配置与任务。",
    next: "返回数据连接列表核对连接 ID，或重新从列表进入该连接。",
  },
  connection_in_use: {
    object: "仍被同步任务引用的数据连接",
    impact: "删除被拦截，连接、密钥引用与引用它的任务均保持不变。",
    next: "先到任务详情调整或删除引用该连接的任务（含多表成员与回收站任务），再重新预览删除。",
  },
  connection_revision_conflict: {
    object: "数据连接的配置修订",
    impact: "页面持有的修订已过期，本次保存/轮换/删除未覆盖服务端较新版本，旧密钥与任务保持不变。",
    next: "点击“重新加载最新连接”核对最新修订与字段后，再基于最新内容重试；需要保留的修改请先复制。",
  },
  connection_name_conflict: {
    object: "数据连接名称",
    impact: "已有同名连接，本次未保存，避免任务引用时无法区分。",
    next: "修改连接名称，使其在当前工作区唯一后重新保存。",
  },
  connection_side_immutable: {
    object: "数据连接方向",
    impact: "连接方向保存后不可更改，本次未保存。",
    next: "保留原方向，或返回列表新建一个所需方向的连接。",
  },
  connection_plugin_mismatch: {
    object: "任务端点插件与所选连接",
    impact: "显式端点插件与连接的插件不一致，同步配置未保存。",
    next: "让端点插件与连接保持同一 id@version，或取消连接引用后按任务单独填写配置。",
  },
  connection_side_mismatch: {
    object: "连接方向与任务端点",
    impact: "来源任务只能引用 source 连接，写入目标只能引用 sink 连接；同步配置未保存。",
    next: "在任务端点选择方向匹配的连接，或新建对应方向的连接。",
  },
  sensitive_field_rejected: {
    object: "连接配置中的敏感字段",
    impact: "连接配置只允许非敏感字段；密码/令牌/密钥未写入连接、任务、数据库、审计或日志。",
    next: "删除该字段，改用“受控密钥引用”中的管理加密密钥库或 Worker 私有别名保存凭证，再重新保存。",
  },
  sensitive_value_rejected: {
    object: "连接配置值中的明文凭证",
    impact: "检测到连接串或疑似凭证值，已拒绝保存；没有写入任何存储。",
    next: "从配置值中移除账号口令/令牌/私钥，改为非敏感地址与参数，并用受控密钥引用保存凭证。",
  },
  credential_not_rotatable: {
    object: "连接的凭证引用模式",
    impact: "只有 vault 受控密钥引用可在此轮换；当前连接未被修改。",
    next: "Worker 私有别名由该 Worker 管理员在受控文件中轮换；none 模式无需轮换。",
  },
  worker_alias_secret_forbidden: {
    object: "Worker 私有别名模式的密钥字段",
    impact: "Coordinator 不接收也不保存 Worker 私有别名的密钥值，本次未保存。",
    next: "只填写 Worker 上已配置的别名名称；实际密钥由 Worker 管理员在受控文件中维护。",
  },
  invalid_credential_mode: {
    object: "受控凭证引用模式",
    impact: "凭证模式不是 none、vault 或 worker-alias，本次未保存。",
    next: "选择页面提供的三种受控引用模式之一后重试。",
  },
  invalid_alias: {
    object: "Worker 私有别名",
    impact: "别名不是 1–64 个 ASCII 标识符字符，本次未保存。",
    next: "填写 Worker 上受控配置中的别名（字母、数字、._-）后重试。",
  },
  vault_unavailable: {
    object: "管理加密密钥库",
    impact: "Coordinator 未配置或无法打开管理密钥库，vault 模式未写入；连接记录与旧密钥保持不变。",
    next: "由管理员配置 management.vault 与密钥文件（0600）后重启 Coordinator；或改用 Worker 私有别名引用。",
  },
  vault_secret_missing: {
    object: "连接引用的密钥库条目",
    impact: "密钥库中找不到该连接的密钥，未执行轮换或保存，连接记录保持不变。",
    next: "在连接编辑页重新输入密钥并保存（写入 vault），或确认密钥库文件与主密钥未被替换。",
  },
  no_eligible_worker: {
    object: "可执行该连接插件探针的在线 Worker",
    impact: "当前没有在线且注册并获授权该插件的 Worker，未提交测试、未生成 Worker/时间结果。",
    next: "到集群节点确认 Worker 在线，并在 Worker 上安装、启用、授权该插件后重试；仍不可用时先创建连接稍后再测试。",
  },
  worker_not_eligible: {
    object: "所选测试 Worker",
    impact: "该 Worker 不在线或未注册/未获授权运行该连接插件，未提交测试。",
    next: "在测试 Worker 下拉框选择列出的合格 Worker，或到集群节点确认节点在线与插件授权。",
  },
  plugin_side_mismatch: {
    object: "连接方向与插件类型",
    impact: "所选插件不是该方向的连接器，连接未保存或测试被拒绝。",
    next: "source 连接选择来源插件，sink 连接选择写入目标插件后重试。",
  },
  probe_submit_failed: {
    object: "连接测试探针作业",
    impact: "探针未成功进入调度队列，本次没有 Worker 执行结果。",
    next: "核对调度队列与 Worker 状态后稍等重试；已保存的连接配置不受影响。",
  },
  tls_certificate_rejected: {
    object: "连接测试使用的服务器证书与 TLS 配置",
    impact: "证书校验失败，未建立受信任连接、未读取或写入业务数据。",
    next: "核对服务器证书有效期、CA 信任链与服务器名（SNI）配置，修正后保存并重新测试。",
  },
  test_failed: {
    object: "连接测试插件调用",
    impact: "连接测试作业失败，未产生成功的 Worker 测试结果。",
    next: "按错误码与路径核对连接配置、网络与凭据引用，修正后重新测试。",
  },
  unknown_column: {
    object: "节点配置引用的列",
    impact: "配置中指定的列在源表或上游结果中不存在，当前节点无法校验或预览；尚未写入目标。",
    next: "按路径 /config/... 找到列名字段，从上游列清单中重新选择或填写实际存在的列名（核对拼写、大小写和上游别名），再点“重新校验”。",
    fieldNext: "从上游列清单选择或填写实际存在的列名后重新校验。",
  },
};

const BLOCKER_GUIDANCE = {
  connection_test_required: "回到第 1 步点击“保存并测试连接”，确认来源与写入目标的只读检查都通过。",
  table_required: "在选表步骤选择一张源表并保存。",
  table_check_required: "保存所选表并重新检查源字段与目标结构。",
  incremental_not_ready: "核对源端日志预检、权限与日志保留，修正后重新测试再选择全量 + 实时增量。",
  target_table_missing: "先在目标库创建与源表一致的表，再重新测试；Flowra 不会自动建表或改列。",
  target_extra_columns: "在目标表删除多余列或改用与源表一致的表，再重新测试。",
  target_column_missing: "在目标表补齐缺失列后重新测试。",
  target_column_narrowed: "把目标列类型放宽到能容纳源列类型后重新测试。",
  mapping_unconfirmed: "核对字段映射、目标已有数据与影响说明，勾选确认后再继续。",
  target_ledger_exists: "打开原同步任务继续或校准；如确需新建，先备份并按保留策略显式处理旧账本表。",
  worker_required: "选择一台在线且已注册所需插件版本的执行 Worker。",
  source_plugin_required: "在来源选择一个已启用的数据源插件版本。",
  target_plugin_required: "在写入目标选择一个与来源运行时匹配的已启用插件版本。",
  check_running: "等待只读检查完成，期间不要修改表单或重复提交。",
  mapping_stale: "先点击“重新测试表结构”，再分析字段映射与目标已有数据。",
};

function pluginKeyOf(plugin) {
  return plugin ? `${plugin.id}@${plugin.version}` : "";
}

function pluginPresentation(plugin) {
  if (!plugin) return { displayName: "", description: "", direction: "", limits: "", formats: "", protocol: "", notes: "", aliases: [] };
  const named = NAMING.plugins[plugin.id] || {};
  const legacyName = plugin.name || plugin.id || "";
  return {
    displayName: named.displayName || legacyName || plugin.id,
    description: named.description || plugin.description || pluginTypeLabel(plugin.type),
    direction: named.direction || "",
    limits: named.limits || "",
    formats: named.formats || "",
    protocol: named.protocol || "",
    notes: named.notes || "",
    aliases: [legacyName, plugin.description, named.displayName, ...(named.aliases || [])].filter(Boolean),
  };
}

function pluginDisplayNameByKey(key) {
  const ref = parsePluginKey(key);
  if (!ref) return key || "";
  const plugin = (state.plugins || []).find((item) => pluginRefKey(item) === key)
    || state.pluginDetails.get(key)
    || ref;
  return pluginPresentation(plugin).displayName;
}

function pluginSearchText(plugin) {
  const pres = pluginPresentation(plugin);
  const io = pluginIo(plugin);
  const stageAliases = {
    source: ["数据源", "Source", "来源"],
    transform: ["处理插件", "转换算子", "Transform", "处理链"],
    action: ["行动插件", "行动算子", "Action"],
    sink: ["写入目标", "Sink", "目标"],
  }[stageOf(plugin)] || [];
  return [plugin.name, plugin.id, plugin.version, plugin.category, plugin.description,
    pres.displayName, pres.description, pres.direction, pres.limits,
    pres.formats, pres.protocol, pres.notes, ...pres.aliases, ...stageAliases,
    io.inputDescription, io.outputDescription, io.compatibility]
    .filter(Boolean).join(" ").toLowerCase();
}

function activeIntent() {
  const query = state.search.trim().toLowerCase();
  if (!query) return null;
  return NAMING.intents.find((intent) =>
    intent.phrase.toLowerCase() === query
    || (intent.aliases || []).some((alias) => alias.toLowerCase() === query)) || null;
}

function intentGuidanceNode() {
  const intent = activeIntent();
  if (!intent) return null;
  return h("section", { class: "intent-guidance card", "data-testid": "intent-guidance", "aria-label": "目标选型指引" },
    h("div", { class: "row between" },
      h("strong", { text: `目标：${intent.phrase}` }),
      flowBadge(intent.badge)),
    h("p", { class: "small", "data-testid": "intent-summary", text: intent.summary }),
    intent.alt ? h("p", { class: "small muted", "data-testid": "intent-alt", text: intent.alt }) : null);
}

function namingHelpDetails() {
  return h("details", { class: "catalog-help", "data-testid": "naming-help" },
    disclosureSummary({ text: "术语与流向说明（帮助）" }),
    h("div", { class: "catalog-help-body small" },
      h("p", {}, h("strong", { text: "三种 Kafka 方向不要混用： " }),
        "“读取 Kafka”是数据源（Kafka 分区 → 共享变更批次）；“写入 Kafka”是写入目标（数据库变更 → Kafka 主题）；“Kafka → 数据库专用镜像表”是按键合并、只保留最新值的专用表写入，不是任意业务表复制或完整审计日志。"),
      h("p", {}, h("strong", { text: "排空与停止： " }),
        "暂停请求后不再拉取新批次，但已读取并在途的批次仍会先完成目标提交再进入“已暂停”；停止（排空）仅在无在途批次、无“输出待确认”时可用，不会提交新批次，并保留目标数据、账本、检查点与审计。"),
      h("p", {}, h("strong", { text: "共享暂存与目标账本： " }),
        "共享暂存是跨主机可恢复的持久暂存，不是可丢缓存；目标账本记录已应用批次与键，用于幂等去重，必须按保留策略处理，不能按时间猜测清理。")));
}

function intentSearchBar() {
  const syncPressed = () => document.querySelectorAll(".intent-chip").forEach((button) => {
    button.setAttribute("aria-pressed", String(button.dataset.phrase === state.search.trim()));
  });
  return h("div", { class: "intent-bar", role: "group", "aria-label": "按目标寻找插件" },
    h("span", { class: "small muted intent-label", text: "按目标找" }),
    ...NAMING.intents.map((intent) => h("button", {
      type: "button", class: "intent-chip", "data-testid": intent.testId, "data-phrase": intent.phrase,
      "aria-pressed": String(state.search.trim() === intent.phrase), title: intent.summary,
      onClick: () => {
        state.search = intent.phrase;
        const input = document.querySelector(".search-input");
        if (input) input.value = intent.phrase;
        renderCatalogList();
        syncPressed();
      },
    }, intent.phrase)),
    h("button", {
      type: "button", class: "intent-clear", "data-testid": "intent-clear", title: "清空搜索",
      onClick: () => {
        state.search = "";
        const input = document.querySelector(".search-input");
        if (input) { input.value = ""; input.focus(); }
        renderCatalogList();
        syncPressed();
      },
    }, "清空"));
}

async function copyText(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch { /* fall through to legacy copy */ }
  try {
    const area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.position = "fixed";
    area.style.opacity = "0";
    document.body.appendChild(area);
    area.select();
    const ok = document.execCommand("copy");
    area.remove();
    return ok;
  } catch { return false; }
}

function copyCodeButton(code, { testId = "error-copy-code", label = "复制错误码" } = {}) {
  const btn = h("button", {
    type: "button", class: "btn small ghost copy-code", "data-testid": testId,
    "aria-label": `${label}：${code}`, title: `${label}：${code}`,
  }, icon("clipboard", 14), h("span", { text: label }));
  btn.addEventListener("click", async () => {
    const copied = await copyText(code);
    const span = btn.querySelector("span");
    if (copied) {
      setToast(`已复制错误码：${code}`, "ok");
      if (span) span.textContent = "已复制";
      setTimeout(() => { if (span) span.textContent = label; }, 1200);
    } else {
      setToast(`复制失败，请手动选择错误码：${code}`, "error");
    }
  });
  return btn;
}

function errorGuidance(error, context = {}) {
  const code = error?.code || context.code || "request_failed";
  const known = ERROR_GUIDANCE[code] || {};
  return {
    code,
    object: context.object || known.object || "当前操作请求",
    impact: context.impact || known.impact || "操作未完成，已保留页面与已保存数据。",
    next: context.next || known.next || "按错误详情修正后重试；若仍失败，请复制原错误码并附上操作时间联系管理员。",
    message: error?.message || context.message || "",
    path: error?.path ?? context.path ?? null,
  };
}

function errorFacts(g, { compact = false } = {}) {
  return h("dl", { class: `error-facts${compact ? " compact" : ""}` },
    h("dt", { text: "对象" }), h("dd", { text: g.object }),
    h("dt", { text: "影响" }), h("dd", { text: g.impact }),
    h("dt", { text: "下一步" }), h("dd", { text: g.next }));
}

function errorBannerText(error, context = {}) {
  const g = errorGuidance(error, context);
  return `${g.object}：${g.code}${g.message ? ` — ${g.message}` : ""}。影响：${g.impact} 下一步：${g.next}`;
}

function blockerNext(blocker) {
  return BLOCKER_GUIDANCE[blocker?.code] || "按提示完成对应步骤并重新检查后再继续。";
}

function setToast(message, tone = "") {
  state.toast = message ? { message, tone } : null;
  renderToast();
  if (state.toastTimer) clearTimeout(state.toastTimer);
  if (message) state.toastTimer = setTimeout(() => { state.toast = null; renderToast(); }, 2300);
}

function renderToast() {
  if (!state.toast) { toastEl.hidden = true; toastEl.textContent = ""; return; }
  toastEl.hidden = false;
  toastEl.className = `toast ${state.toast.tone || ""}`;
  toastEl.textContent = state.toast.message;
}

function setBanner(banner) {
  state.banner = banner;
  renderBanner();
}

function renderBanner() {
  bannerEl.replaceChildren();
  if (!state.banner) { bannerEl.hidden = true; return; }
  bannerEl.hidden = false;
  bannerEl.className = `banner ${state.banner.tone || "warning"}`;
  const actions = h("div", { class: "banner-actions" });
  if (state.banner.action === "reload-draft") {
    actions.appendChild(h("button", { class: "btn small", type: "button", onClick: reloadCurrentDraft, text: "重新加载草稿" }));
  }
  if (state.banner.dismissible !== false) {
    actions.appendChild(h("button", { class: "btn small ghost", type: "button", onClick: () => setBanner(null), text: "关闭" }));
  }
  bannerEl.appendChild(h("div", { class: "banner-text", text: state.banner.text }));
  bannerEl.appendChild(actions);
}

async function refreshPlugins() {
  let items = [];
  let cursor = null;
  let revision = state.catalogRevision;
  for (let page = 0; page < 10; page += 1) {
    const response = await api.plugins(cursor);
    items.push(...(response.result.items || []));
    if (typeof response.result.revision === "number") revision = response.result.revision;
    if (!response.result.hasMore) break;
    cursor = response.result.nextCursor;
    if (!cursor) break;
  }
  items.sort((a, b) => `${a.id}@${a.version}`.localeCompare(`${b.id}@${b.version}`));
  state.plugins = items;
  state.catalogRevision = revision;
  state.pluginDetails.clear();
}

async function refreshDrafts() {
  const response = await api.drafts();
  state.drafts = response.result.items || [];
}

async function getPluginDetail(pluginRef) {
  const key = `${pluginRef.id}@${pluginRef.version}`;
  if (state.pluginDetails.has(key)) return state.pluginDetails.get(key);
  try {
    const response = await api.plugin(pluginRef.id, pluginRef.version);
    const detail = response.result.resource;
    state.pluginDetails.set(key, detail);
    return detail;
  } catch (error) {
    if (error.status === 404) {
      state.pluginDetails.set(key, null);
      return null;
    }
    throw error;
  }
}

async function loadDraftDetails(draft) {
  if (!draft) return;
  for (const node of draft.nodes || []) {
    try {
      await getPluginDetail(node.plugin);
    } catch {
      // The panel renders a recoverable missing-plugin state; initialization
      // itself must keep working when one draft references an absent plugin.
    }
  }
}

function permitted(action) {
  return state.boot?.access?.includes(action) ?? state.boot?.caller?.role === "admin";
}

function canWrite() {
  if (state.route.view === "job") return permitted("syncs.save") || permitted("jobs.cancel");
  return permitted(["sync","syncs"].includes(state.route.view) ? "syncs.save" : "drafts.save");
}

const roleNames = { admin:"管理员", viewer:"只读", operator:"运维员", designer:"设计者" };

async function showLogin() {
  stopSyncPolling();
  teardownAccountMenu();
  document.body.classList.add("signing-in");
  sessionEl.replaceChildren();
  document.querySelectorAll("[data-nav]").forEach((link) => { link.hidden = true; });
  const options = await apiRequest("GET", "/api/v1/auth/options");
  const username = h("input", { class:"input", name:"username", autocomplete:"username", required:true, maxlength:64 });
  const password = h("input", { class:"input", type:"password", name:"password", autocomplete:"current-password", required:true, maxlength:256 });
  const error = h("div", { class:"login-error", role:"alert" });
  const renderLoginError = (code, text) => {
    error.replaceChildren(h("span", { text }), " ", copyCodeButton(code, { testId: "login-error-copy-code", label: "复制错误码" }));
  };
  if (location.search.includes("login=failed")) {
    renderLoginError("sso_failed", "登录失败：单点登录未通过，请检查证书和企业账号绑定。对象：当前登录账号；影响：未建立会话，无法进入 Studio；下一步：检查证书与企业账号绑定后重试。");
  }
  const notice = state.bootNotice ? h("div", { class: "notice warn", role: "status", "data-testid": "login-notice", text: state.bootNotice }) : null;
  const submit = h("button", { class:"btn primary", type:"submit", text:"登录" });
  const brand = document.querySelector(".brand").cloneNode(true);
  brand.removeAttribute("href");
  const form = h("form", { class:"signin card stack", "aria-label":"登录 Flowra Studio", onSubmit: async event => {
    event.preventDefault();
    if (submit.disabled || !options.password) return;
    submit.disabled = true;
    try {
      await apiRequest("POST", "/api/v1/auth/login", { username:username.value.trim(), password:password.value });
      history.replaceState(null, "", location.pathname + location.hash);
      state.bootNotice = null;
      location.reload();
    } catch (err) {
      const g = errorGuidance(err, {
        object: "当前登录账号",
        impact: "未建立登录会话，无法进入 Studio，未读取工作区数据。",
        next: "检查账号、密码和证书后重试，连续失败请稍后重试。",
      });
      renderLoginError(g.code, `登录失败。${g.message ? `${g.message} ` : ""}对象：${g.object}；影响：${g.impact}；下一步：${g.next}`);
      password.value = "";
      password.focus();
      submit.disabled = false;
    }
  } }, brand, h("h1", { text:"登录工作台" }), notice,
    options.password && [h("label", { class:"field" }, "账号", username),
    h("label", { class:"field" }, "密码", password), submit],
    options.sso && h("a", { class:"btn", href:"/api/v1/auth/sso", text:"使用企业单点登录" }), error);
  viewEl.replaceChildren(form);
  if (options.password) username.focus();
}

function accountMenuItems() {
  if (!accountMenu) return [];
  return [...accountMenu.menu.querySelectorAll('[role="menuitem"]')].filter((el) => !el.hidden && !el.disabled);
}

function unbindAccountMenuDocumentListeners() {
  if (!accountMenu?.handlers) return;
  const { onPointerDown, onKeyDown, onViewportChange } = accountMenu.handlers;
  document.removeEventListener("pointerdown", onPointerDown, true);
  document.removeEventListener("keydown", onKeyDown, true);
  window.removeEventListener("resize", onViewportChange);
  window.removeEventListener("scroll", onViewportChange, true);
  accountMenu.handlers = null;
}

function teardownAccountMenu() {
  if (!accountMenu) return;
  unbindAccountMenuDocumentListeners();
  if (accountMenu.closeTimer) { clearTimeout(accountMenu.closeTimer); accountMenu.closeTimer = null; }
  accountMenu.menu?.remove();
  accountMenu = null;
  document.documentElement.classList.remove("account-menu-open");
  sessionEl?.replaceChildren();
}

function positionAccountMenu() {
  if (!accountMenu || !accountMenu.open) return;
  const { trigger, menu } = accountMenu;
  const rect = trigger.getBoundingClientRect();
  const viewportWidth = document.documentElement.clientWidth || window.innerWidth;
  const viewportHeight = window.innerHeight;
  const margin = 12;
  const gap = 8;
  const compact = window.matchMedia("(max-width: 760px)").matches;
  const collapsed = document.documentElement.classList.contains("collapsed");
  if (!compact && collapsed) document.documentElement.classList.add("account-menu-open");
  else document.documentElement.classList.remove("account-menu-open");
  menu.style.maxHeight = "none";
  const width = menu.offsetWidth;
  const naturalHeight = menu.scrollHeight;
  const spaceAbove = rect.top - gap - margin;
  const spaceBelow = viewportHeight - rect.bottom - gap - margin;
  const openUp = spaceAbove >= naturalHeight || (spaceAbove < naturalHeight && spaceBelow < naturalHeight && spaceAbove >= spaceBelow);
  const available = Math.max(120, openUp ? spaceAbove : spaceBelow);
  const heightLimit = Math.min(naturalHeight, available, viewportHeight - margin * 2);
  menu.style.maxHeight = `${Math.max(120, Math.floor(heightLimit))}px`;
  const height = Math.min(menu.scrollHeight, Math.max(120, Math.floor(heightLimit)));
  let top = openUp ? rect.top - gap - height : rect.bottom + gap;
  top = Math.min(Math.max(margin, top), Math.max(margin, viewportHeight - margin - height));
  const left = compact
    ? Math.min(Math.max(margin, rect.right - width), Math.max(margin, viewportWidth - margin - width))
    : 8;
  menu.style.left = `${Math.round(left)}px`;
  menu.style.top = `${Math.round(top)}px`;
  menu.dataset.placement = openUp ? "top" : "bottom";
}

function bindAccountMenuDocumentListeners() {
  if (!accountMenu || accountMenu.handlers) return;
  const onPointerDown = (event) => {
    if (!accountMenu?.open) return;
    const target = event.target;
    if (target instanceof Node && (accountMenu.menu.contains(target) || accountMenu.trigger.contains(target))) return;
    closeAccountMenu();
  };
  const onKeyDown = (event) => {
    if (event.key === "Escape" && accountMenu?.open) {
      event.preventDefault();
      closeAccountMenu({ restoreFocus: true });
    }
  };
  const onViewportChange = () => { if (accountMenu?.open) positionAccountMenu(); };
  document.addEventListener("pointerdown", onPointerDown, true);
  document.addEventListener("keydown", onKeyDown, true);
  window.addEventListener("resize", onViewportChange);
  window.addEventListener("scroll", onViewportChange, true);
  accountMenu.handlers = { onPointerDown, onKeyDown, onViewportChange };
}

function closeAccountMenu({ restoreFocus = false, immediate = false } = {}) {
  if (!accountMenu || !accountMenu.open) {
    if (restoreFocus && accountMenu?.trigger?.isConnected) accountMenu.trigger.focus({ preventScroll: true });
    return;
  }
  const { trigger, menu } = accountMenu;
  if (accountMenu.closeTimer) { clearTimeout(accountMenu.closeTimer); accountMenu.closeTimer = null; }
  accountMenu.open = false;
  trigger.setAttribute("aria-expanded", "false");
  trigger.classList.remove("open");
  menu.classList.remove("open");
  menu.dataset.closing = "true";
  unbindAccountMenuDocumentListeners();
  const finishClose = () => {
    if (!accountMenu || accountMenu.open) return;
    accountMenu.closeTimer = null;
    menu.hidden = true;
    delete menu.dataset.placement;
    delete menu.dataset.closing;
    document.documentElement.classList.remove("account-menu-open");
  };
  if (immediate || prefersReducedMotion()) finishClose();
  else accountMenu.closeTimer = setTimeout(finishClose, 150);
  if (restoreFocus && trigger.isConnected) trigger.focus({ preventScroll: true });
}

function openAccountMenu({ focusItem = "first" } = {}) {
  if (!accountMenu) return;
  const { trigger, menu } = accountMenu;
  if (accountMenu.closeTimer) { clearTimeout(accountMenu.closeTimer); accountMenu.closeTimer = null; }
  delete menu.dataset.closing;
  if (accountMenu.open) {
    positionAccountMenu();
  } else {
    menu.hidden = false;
    accountMenu.open = true;
    trigger.setAttribute("aria-expanded", "true");
    trigger.classList.add("open");
    menu.classList.remove("open");
    positionAccountMenu();
    if (prefersReducedMotion()) menu.classList.add("open");
    else {
      void menu.offsetWidth;
      menu.classList.add("open");
    }
    bindAccountMenuDocumentListeners();
  }
  const items = accountMenuItems();
  const target = focusItem === "last" ? items[items.length - 1] : items[0];
  target?.focus({ preventScroll: true });
}

function updateAccountMenuCopy() {
  if (!accountMenu) return;
  const target = state.boot?.target;
  if (!target) return;
  const revision = state.catalogRevision ?? "—";
  const caller = state.boot.caller || {};
  const roleLabel = roleNames[caller.role] || caller.role || target.role || "";
  const title = `${roleLabel} · 目录修订 ${revision}`;
  if (accountMenu.trigger.title !== title) accountMenu.trigger.title = title;
}

function buildAccountMenu(key) {
  if (accountMenu) {
    unbindAccountMenuDocumentListeners();
    if (accountMenu.closeTimer) { clearTimeout(accountMenu.closeTimer); accountMenu.closeTimer = null; }
    accountMenu.menu?.remove();
    accountMenu = null;
    document.documentElement.classList.remove("account-menu-open");
  }
  const target = state.boot.target;
  const caller = state.boot.caller || {};
  const identity = caller.identity || target.identity || "";
  const roleLabel = roleNames[caller.role] || caller.role || target.role || "";
  const trigger = h("button", {
    type: "button", id: "session-account", class: "account-trigger", "data-testid": "session-account",
    "aria-haspopup": "menu", "aria-controls": "session-menu", "aria-expanded": "false",
    "aria-label": `账号菜单：${identity}（${roleLabel}）`, title: "",
  },
    h("span", { class: "avatar", "aria-hidden": "true" }, icon("user", 16)),
    h("span", { class: "identity", text: identity }),
    h("span", { class: "account-chevron", "aria-hidden": "true" }, icon("chevron-down", 15)));
  const summary = h("div", { class: "account-summary", role: "presentation" },
    h("span", { class: "avatar avatar-lg", "aria-hidden": "true" }, icon("user", 18)),
    h("div", { class: "account-summary-text" },
      h("strong", { class: "account-summary-name", title: identity, text: identity }),
      h("span", { class: "account-summary-role", text: roleLabel })));
  const menu = h("div", {
    id: "session-menu", class: "account-menu", role: "menu", "aria-label": "账号菜单",
    "data-testid": "session-menu", hidden: true,
  },
    summary,
    h("div", { class: "account-menu-sep", role: "separator" }),
    h("button", {
      type: "button", class: "account-menu-item", role: "menuitem", "data-testid": "session-access",
      onClick: () => {
        const opener = accountMenu?.trigger || null;
        closeAccountMenu({ immediate: true });
        if (opener) opener.focus({ preventScroll: true });
        showAccess(opener);
      },
    }, h("span", { class: "account-menu-icon", "aria-hidden": "true" }, icon("info", 16)), h("span", { text: "我的权限" })),
    state.boot.loginEnabled && h("button", {
      type: "button", class: "account-menu-item", role: "menuitem", "data-testid": "session-logout",
      onClick: () => {
        const opener = accountMenu?.trigger || null;
        closeAccountMenu({ restoreFocus: true, immediate: true });
        signOut(opener);
      },
    }, h("span", { class: "account-menu-icon", "aria-hidden": "true" }, icon("log-out", 16)), h("span", { text: "退出登录" })));
  trigger.addEventListener("click", () => {
    if (accountMenu?.open) closeAccountMenu({ restoreFocus: true });
    else openAccountMenu({ focusItem: "first" });
  });
  trigger.addEventListener("keydown", (event) => {
    if (event.key !== "ArrowDown" && event.key !== "ArrowUp") return;
    event.preventDefault();
    openAccountMenu({ focusItem: event.key === "ArrowUp" ? "last" : "first" });
  });
  menu.addEventListener("keydown", (event) => {
    const items = accountMenuItems();
    if (!items.length) return;
    const index = items.indexOf(document.activeElement);
    if (event.key === "ArrowDown") {
      event.preventDefault();
      items[(index + 1 + items.length) % items.length].focus({ preventScroll: true });
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      items[(index - 1 + items.length) % items.length].focus({ preventScroll: true });
    } else if (event.key === "Home") {
      event.preventDefault();
      items[0].focus({ preventScroll: true });
    } else if (event.key === "End") {
      event.preventDefault();
      items[items.length - 1].focus({ preventScroll: true });
    } else if (event.key === "Tab") {
      closeAccountMenu({ restoreFocus: true });
    }
  });
  sessionEl.replaceChildren(trigger, menu);
  accountMenu = { key, trigger, menu, open: false, closeTimer: null, handlers: null };
  updateAccountMenuCopy();
}

async function signOut(trigger = null) {
  if (hasUnsavedChanges()) {
    const ok = await confirmDialog({
      title: "退出登录？",
      description: "当前有未保存的修改。退出会丢失这些修改。确定退出？",
      confirmLabel: "退出并放弃修改",
      cancelLabel: "继续编辑",
      testId: "signout-dialog",
      trigger: trigger || accountMenu?.trigger || null,
    });
    if (!ok) return;
  }
  try {
    await apiRequest("POST","/api/v1/auth/logout",{});
    resetUserState();
    history.replaceState(null, "", "/");
    location.reload();
  } catch (error) {
    setToast(errorBannerText(error, {
      object: "当前登录会话",
      impact: "退出登录未完成，页面仍保持当前会话。",
      next: "确认网络与 Studio 服务可用后重试退出登录。",
    }), "error");
  }
}

function showAccess(trigger = null) {
  const target = state.boot?.target || {};
  const revision = state.catalogRevision ?? "—";
  const body = h("div", { class: "stack" },
    h("p", { text: state.boot.caller.identity + " · " + roleNames[state.boot.caller.role] }),
    h("div", { class: "access-meta", "data-testid": "access-meta" },
      h("span", {}, "Coordinator 节点 ", h("strong", { class: "mono", text: target.nodeId || "—" })),
      h("span", {}, "目录修订 ", h("strong", { class: "mono", text: String(revision) }))),
    h("div", { class: "access-list" }, [
      ["编辑草稿","drafts.save"],["删除草稿","drafts.delete"],["运行预览","jobs.preview"],
      ["发布计划","plans.publish"],["执行原生作业","jobs.submit"],["取消运行","jobs.cancel"],
      ["配置同步","syncs.save"],["启动同步","syncs.start"],["暂停同步","syncs.pause"],
      ["排空并停止同步","syncs.stop"],["校准同步","syncs.calibrate"],["移入回收站（同步）","syncs.delete"],["接管同步","syncs.takeover"],
      ["安装插件","plugins.install"],["关闭服务","process.shutdown"],
    ].map(([label,key])=>h("div",{class:"row between"},label,h("span",{class:permitted(key)?"badge ok":"muted",text:permitted(key)?"允许":"无权限"})))));
  openModal({ title: "我的权限", body, testId: "access-dialog", className: "access-dialog", trigger: trigger || document.activeElement });
}

function expireSession() {
  if (state.expired) return;
  state.expired = true;
  stopSyncPolling();
  resetUserState();
  state.expired = true;
  state.bootNotice = "登录已失效，请重新登录。未保存的修改不会保留。";
  document.body.classList.add("signing-in");
  viewEl.replaceChildren(h("section", { class: "loading-card" }, h("h1", { text: "正在重新登录" }), h("p", { class: "muted", text: "当前会话已失效，请使用账号重新登录。" })));
  showLogin().catch(() => {
    state.bootNotice = null;
    document.body.classList.remove("signing-in");
    state.expired = false;
    setBanner({ tone: "error", text: "无法读取登录选项：对象：登录页配置；影响：无法显示登录方式或恢复会话；下一步：确认 Coordinator 与 Studio 可用后刷新重试。" });
  });
}

function openDraft(draft) {
  clearDraftTimers();
  state.samples.clear();
  state.validations.clear();
  clearAllPreviews();
  state.settingsOpen = false;
  state.policyLabels = null;
  state.selectedNodeIds = new Set();
  state.selectedEdgeKey = null;
  state.pendingConnect = null;
  state.pendingFocus = null;
  state.versionPrompt = null;
  state.history = { undo: [], redo: [], lastKey: null, lastAt: 0 };
  state.diagnostics = { status: "idle", issues: [], summary: null, plan: null, error: null, token: (state.diagnostics?.token || 0) + 1, timer: null };
  state.workflowPreview = { status: "idle", steps: [], token: (state.workflowPreview?.token || 0) + 1, error: null, cancelled: false, currentRunId: null, currentJobId: null };
  state.publishState = { status: "idle", plan: null, error: null, planList: [], planListError: null, planListLoading: false };
  state.autosave = { timer: null, localTimer: null, retryTimer: null, localSavedAt: null, offline: false, lastError: null, blocked: false, pending: false };
  state.conflict = null;
  state.conflictBusy = false;
  state.recovery = null;
  state.recoveryChecked = null;
  state.builderLoadError = null;
  state.savedSnapshot = null;
  state.dirty = false;
  state.saving = false;
  const normalized = draft && typeof draft === "object" ? draft : {};
  state.draft = {
    ...normalized,
    name: typeof normalized.name === "string" && normalized.name.trim() ? normalized.name : "未命名草稿",
    nodes: Array.isArray(normalized.nodes)
      ? normalized.nodes.filter((node) => node && typeof node === "object" && node.id && node.plugin).map((node) => ({
        ...node,
        config: node.config && typeof node.config === "object" && !Array.isArray(node.config) ? node.config : {},
      }))
      : [],
    edges: Array.isArray(normalized.edges) ? normalized.edges.filter((edge) => edge && edge.from && edge.to) : [],
    scheduling: normalized.scheduling && typeof normalized.scheduling === "object"
      ? normalized.scheduling
      : structuredClone(state.boot.schedulingDefaults),
  };
  state.savedSnapshot = draftCoreString(state.draft);
  state.canvasView = loadCanvasView();
}

function selectedNode() {
  if (!state.draft) return null;
  const wanted = state.selectedNodeId || state.route.nodeId;
  return state.draft.nodes.find((node) => node.id === wanted) || state.draft.nodes[0] || null;
}

async function reloadCurrentDraft() {
  const id = state.route.draftId || (state.draft && state.draft.id);
  if (!id) return;
  try {
    const response = await api.draft(id);
    clearLocalBackup(id);
    openDraft(response.result.resource);
    const nodeIds = new Set(state.draft.nodes.map((node) => node.id));
    const requested = state.route.selectedIds.filter((selected) => nodeIds.has(selected));
    state.selectedNodeId = state.route.nodeId && nodeIds.has(state.route.nodeId) ? state.route.nodeId : (requested[0] || state.draft.nodes[0]?.id || null);
    state.selectedNodeIds = new Set(requested);
    if (state.selectedNodeId) state.selectedNodeIds.add(state.selectedNodeId);
    await loadDraftDetails(state.draft);
    state.dirty = false;
    state.validations.clear();
    state.previews.forEach(clearPreviewTimer);
    state.previews.clear();
    state.versionPrompt = null;
    setBanner(null);
    syncRouteSelection();
    render();
    runDiagnostics();
    refreshPublishedPlans();
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "当前草稿",
      impact: "草稿未重新加载，页面仍保留当前内容，不会覆盖服务端保存的修订。",
      next: "核对草稿是否仍存在及修订号后重试；如仍未保存，先复制需要保留的修改。",
    }) });
  }
}

function updateSession() {
  if (state.bootError) {
    teardownAccountMenu();
    sessionEl.replaceChildren(h("span", { class: "offline-pill" }, h("span", { class: "dot offline" }), "Studio 离线"));
    return;
  }
  const target = state.boot?.target;
  if (!target) {
    teardownAccountMenu();
    return;
  }
  const caller = state.boot.caller || {};
  const key = [caller.identity || target.identity, caller.role || target.role, target.nodeId, target.role, state.boot.loginEnabled ? "1" : "0"].join("\u0000");
  if (!accountMenu || accountMenu.key !== key) buildAccountMenu(key);
  updateAccountMenuCopy();
  if (accountMenu.open) positionAccountMenu();
}

function updateNav() {
  const navSections = { home: "运维", alerts: "运维", events: "运维", builder: "工作流", drafts: "工作流", queue: "运行任务", syncs: "运行任务", sync: "运行任务", job: "运行任务", nodes: "集群", node: "集群", plugins: "插件", plugin: "插件",
    connections: "数据", connection: "数据" };
  let found = false;
  document.querySelectorAll("[data-nav]").forEach((link) => {
    const active = link.dataset.nav === state.route.view
      || (link.dataset.nav === "syncs" && ["sync", "job"].includes(state.route.view))
      || (link.dataset.nav === "nodes" && state.route.view === "node")
      || (link.dataset.nav === "connections" && state.route.view === "connection")
      || (link.dataset.nav === "plugins" && ["plugin", "plugin-import"].includes(state.route.view));
    if (link.dataset.nav === "builder") link.href = routeHash("builder", { draftId: state.draft?.id, nodeId: state.selectedNodeId });
    link.classList.toggle("active", active);
    if (active) {
      found = true;
      link.setAttribute("aria-current", "page");
      document.getElementById("nav-section").textContent = navSections[link.dataset.nav] || "工作流";
      document.getElementById("nav-page").textContent = state.route.view === "home"
        ? "运维工作台"
        : state.route.view === "alerts"
          ? "告警与异常"
          : state.route.view === "events"
            ? "事件检索"
          : state.route.view === "node"
        ? "Worker 详情"
        : state.route.view === "plugins"
          ? "插件中心"
        : state.route.view === "plugin"
            ? (state.route.pluginId ? "插件版本详情" : "插件版本详情")
            : state.route.view === "plugin-import"
              ? "离线导入插件包"
        : state.route.view === "job"
          ? (state.route.jobId || state.route.runId ? "作业详情" : "运行记录")
          : state.route.view === "connection"
            ? (state.route.newConnection && !state.connectionId ? "新建数据连接" : "连接详情")
          : link.textContent.trim();
    }
    else link.removeAttribute("aria-current");
  });
  if (!found) {
    document.getElementById("nav-section").textContent = state.route.view === "notfound" ? "页面不存在" : "访问受限";
    document.getElementById("nav-page").textContent = state.route.rawPath || "未知";
  }
}

function renderOffline() {
  const error = state.bootError;
  const action = h("button", { class: "btn primary", type: "button", onClick: retryBoot, text: "重新连接" });
  const code = error?.code || "service_unavailable";
  const detail = error?.message || "无法连接本地 Coordinator 的管理接口。";
  viewEl.replaceChildren(
    h("section", { class: "card card-pad stack", "data-testid": "offline-view" },
      h("h1", { text: "Studio 暂时无法连接 Coordinator" }),
      errorNotice(error || { code, message: detail }, {
        title: "Studio 无法读取 Coordinator",
        testId: "offline-error",
        hint: "请确认 Coordinator 已启动、配置文件路径正确，且 management 配置与令牌文件有效。",
      }),
      h("div", { class: "row" }, action)
    )
  );
}

async function retryBoot() {
  state.bootError = null;
  state.boot = null;
  viewEl.replaceChildren(h("section", { class: "loading-card" }, h("h1", { text: "正在重新连接" }), h("p", { class: "muted", text: "读取本地 Coordinator 与插件目录…" })));
  await init();
}

let bootPromise = null;
function viewAllowed(view) {
  if (!KNOWN_VIEWS.includes(view)) return true;
  const resource = {builder:"draft",drafts:"draft",sync:"sync",syncs:"sync",job:"job",queue:"job",nodes:"node",node:"node",
    connections:"connection",connection:"connection",home:"node",alerts:"node",events:"node",
    plugins:"plugin",plugin:"plugin","plugin-import":"plugin"}[view];
  return !state.boot?.readable || state.boot.readable.includes(resource);
}

function hasUnsavedChanges() {
  return state.dirty || state.syncFormDirty || state.connectionDirty;
}

function hasUnsavedForRoute(previous, next) {
  if (state.dirty && previous.view === "builder" && previous.draftId) {
    return !(next.view === "builder" && next.draftId === previous.draftId);
  }
  if (state.syncFormDirty && previous.view === "sync" && previous.syncId) {
    return !(next.view === "sync" && next.syncId === previous.syncId);
  }
  if (state.connectionDirty && previous.view === "connection") {
    return !(next.view === "connection" && next.connectionId === previous.connectionId && previous.newConnection === false);
  }
  return false;
}

function seedRouteState(route) {
  if (route.view === "syncs") {
    state.syncFilter = typeof syncFilters !== "undefined" && syncFilters[route.status] ? route.status : "all";
    state.syncQuery = route.q || "";
    state.syncsPage = route.page || 1;
  } else if (route.view === "drafts") {
    state.draftsQuery = route.q || "";
    state.draftsPage = route.page || 1;
  } else if (route.view === "nodes") {
    state.nodesQuery = route.q || "";
    state.nodesStatus = ["all", "online"].includes(route.status) ? route.status : "all";
    state.nodesIncludeOffline = route.includeOffline === true;
  } else if (route.view === "queue") {
    const page = route.page || 1;
    const cursor = route.cursor && /^[0-9]+$/.test(route.cursor) ? Number(route.cursor) : 0;
    state.queueCursors[page] = cursor;
  } else if (route.view === "job") {
    const statuses = ["all", "active", "terminal", "pending", "reserving", "starting", "running", "recovering", "cancelling", "cancelled", "completed", "failed"];
    state.jobFilters = {
      status: statuses.includes(route.status) ? route.status : "all",
      sync: route.syncFilter || route.groupFilter || "",
      worker: route.workerFilter || "",
      from: route.from || "",
      to: route.to || "",
      q: route.q || "",
    };
    state.jobsPage = route.page || 1;
  } else if (route.view === "connection") {
    state.connectionNew = Boolean(route.newConnection || !route.connectionId);
  }
}

async function init() {
  try {
    const response = await api.studio();
    state.boot = response.result;
    state.bootError = null;
    state.expired = false;
    state.bootNotice = null;
    document.querySelectorAll("[data-nav]").forEach(link => {link.hidden = !viewAllowed(link.dataset.nav);});
    await Promise.all([viewAllowed("syncs") || viewAllowed("drafts") ? refreshPlugins() : null,
      viewAllowed("drafts") ? refreshDrafts() : null, refreshNodes()]);
    await onRoute();
  } catch (error) {
    if (state.expired) return;
    if (error.code === "login_required") {
      try { await showLogin(); return; }
      catch { document.body.classList.remove("signing-in"); }
    }
    state.bootError = error;
    state.boot = null;
    render();
  }
}

let popNavigation = false;
let routeGeneration = 0;

async function onRoute() {
  if (!state.boot) return;
  if (state.expired) return;
  stopSyncPolling();
  stopNodePoll();
  stopJobPolling();
  stopConnectionPoll();
  stopHomePoll();
  const targetHash = location.hash || "#/";
  const nextRoute = parseRoute();
  const previousHash = state.currentHash || targetHash;
  if (targetHash !== previousHash && hasUnsavedForRoute(state.route, nextRoute) && !state.allowNavigation) {
    if (state.leavingDialogOpen) return;
    replaceHash(previousHash);
    state.route = parseRoute();
    updateNav();
    state.leavingDialogOpen = true;
    if (state.autosave.timer) { clearTimeout(state.autosave.timer); state.autosave.timer = null; }
    const leave = await confirmDialog({
      title: "离开当前页面？",
      description: "当前有未保存的修改。离开会丢失这些修改；选择“继续编辑”可返回并保留。",
      confirmLabel: "放弃修改并离开",
      cancelLabel: "继续编辑",
      testId: "unsaved-dialog",
    });
    state.leavingDialogOpen = false;
    if (!leave) {
      updateNav();
      if (state.dirty && state.route.view === "builder" && canWrite()) scheduleAutosave();
      return;
    }
    if (state.route.view === "builder" && state.draft) {
      const previousDraftId = state.draft.id;
      leaveBuilderContext();
      clearLocalBackup(previousDraftId);
      state.conflict = null;
      state.autosave.blocked = false;
      state.autosave.offline = false;
      state.pendingFocus = null;
    }
    state.dirty = false;
    state.syncFormDirty = false;
    state.allowNavigation = true;
    if (nextRoute.view === "builder" && !nextRoute.draftId) {
      state.draft = null;
      state.selectedNodeId = null;
      state.versionPrompt = null;
      clearAllPreviews();
    }
    if ((location.hash || "#/") === targetHash) onRoute();
    else location.hash = targetHash;
    return;
  }
  const navigating = targetHash !== previousHash;
  if (navigating && state.route.view === "builder" && state.draft
      && !(nextRoute.view === "builder" && nextRoute.draftId === state.route.draftId)) {
    leaveBuilderContext();
  }
  if (navigating && state.route.view === "syncs") state.syncReturnHash = previousHash;
  if (state.route.view === "syncs" && previousHash.startsWith("#/syncs")) state.syncReturnHash = previousHash;
  state.currentHash = targetHash;
  state.allowNavigation = false;
  state.route = nextRoute;
  seedRouteState(state.route);
  if (state.route.view === "builder" && targetHash === "#/") {
    if (!viewAllowed("builder")) {
      const landing = viewAllowed("syncs") ? "syncs" : viewAllowed("drafts") ? "drafts" : "nodes";
      replaceHash(routeHash(landing));
      state.currentHash = location.hash || "#/";
      state.route = parseRoute();
      seedRouteState(state.route);
    }
  }
  updateNav();
  state.syncError = null;
  state.syncDiagnosis = null;
  state.syncCalibration = null;
  const generation = ++routeGeneration;
  if (state.bootError) { render(); return; }
  if (state.route.view === "notfound") { render(); return; }
  if (!viewAllowed(state.route.view)) { render(); return; }
  try {
    if (state.route.view === "builder") {
      if (!state.route.draftId && state.draft) {
        state.dirty = false;
        state.draft = null;
        state.selectedNodeId = null;
        state.selectedNodeIds = new Set();
        state.selectedEdgeKey = null;
        clearAllPreviews();
      }
      if (state.route.draftId) {
        if (!state.draft || state.draft.id !== state.route.draftId) {
          state.dirty = false;
          state.loadingDraft = true;
          state.builderSkeletonVisible = false;
          state.builderLoadError = null;
          if (state.builderSkeletonTimer) clearTimeout(state.builderSkeletonTimer);
          const requestedId = state.route.draftId;
          state.builderSkeletonTimer = setTimeout(() => {
            state.builderSkeletonTimer = null;
            if (state.loadingDraft && state.route.draftId === requestedId) {
              state.builderSkeletonVisible = true;
              if (state.route.view === "builder" && state.route.draftId === requestedId) render();
            }
          }, SKELETON_DELAY_MS);
          render();
          try {
            const response = await api.draft(requestedId);
            if (requestedId !== state.route.draftId || generation !== routeGeneration) return;
            openDraft(response.result.resource);
            const nodeIds = new Set(state.draft.nodes.map((node) => node.id));
            const requestedSel = (state.route.selectedIds || []).filter((id) => nodeIds.has(id));
            state.selectedNodeId = state.route.nodeId && nodeIds.has(state.route.nodeId) ? state.route.nodeId : (requestedSel[0] || state.draft.nodes[0]?.id || null);
            state.selectedNodeIds = new Set(requestedSel);
            if (state.selectedNodeId) state.selectedNodeIds.add(state.selectedNodeId);
            await loadDraftDetails(state.draft);
            state.dirty = false;
            state.versionPrompt = null;
          } catch (error) {
            if (state.expired) return;
            state.draft = null;
            state.builderLoadError = { draftId: requestedId, error };
            setBanner(null);
          } finally {
            state.loadingDraft = false;
            state.builderSkeletonVisible = false;
            if (state.builderSkeletonTimer) { clearTimeout(state.builderSkeletonTimer); state.builderSkeletonTimer = null; }
          }
        } else if (state.route.nodeId || state.route.selectedIds.length) {
          const nodeIds = new Set(state.draft.nodes.map((node) => node.id));
          const requestedSel = (state.route.selectedIds || []).filter((id) => nodeIds.has(id));
          if (state.route.nodeId && nodeIds.has(state.route.nodeId)) {
            state.selectedNodeId = state.route.nodeId;
            state.selectedNodeIds = new Set(requestedSel.includes(state.selectedNodeId) ? requestedSel : [state.selectedNodeId, ...requestedSel]);
          } else if (requestedSel.length) {
            state.selectedNodeId = requestedSel[0];
            state.selectedNodeIds = new Set(requestedSel);
          }
          state.selectedEdgeKey = null;
        }
      }
      render();
      if (state.draft && state.route.draftId && state.draft.id === state.route.draftId && !state.builderLoadError) {
        await Promise.all([runDiagnostics(), refreshPublishedPlans()]);
        if (generation === routeGeneration && state.route.view === "builder" && state.draft?.id === state.route.draftId) maybeOfferRecovery();
      }
    } else if (state.route.view === "queue") {
      render();
    } else if (state.route.view === "drafts") {
      await refreshDrafts();
      render();
    } else if (state.route.view === "nodes") {
      await refreshNodes();
      render();
    } else if (state.route.view === "node") {
      if (!state.node || state.nodeId !== state.route.workerId) render();
      await loadNodeRoute(generation);
      if (generation !== routeGeneration || state.expired) return;
      render();
      scheduleNodePoll();
    } else if (state.route.view === "plugins") {
      const pending = loadPluginsRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "plugin") {
      const pending = loadPluginRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "plugin-import") {
      render();
      await restorePluginImportSession();
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "job") {
      if (state.route.jobId || state.route.runId) {
        if (!state.job || state.jobId !== (state.route.jobId || state.route.runId)) render();
        await loadJobRoute(generation);
        if (generation !== routeGeneration || state.expired) return;
        render();
        if (state.job && !state.jobError) scheduleJobPoll();
      } else {
        await loadJobsRoute(generation);
        if (generation !== routeGeneration || state.expired) return;
        render();
      }
    } else if (state.route.view === "home") {
      const pending = loadHomeRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
      scheduleHomePoll();
    } else if (state.route.view === "alerts") {
      const pending = loadAlertsRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "events") {
      const pending = loadEventsRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "connections") {
      const pending = loadConnectionsRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
    } else if (state.route.view === "connection") {
      const pending = loadConnectionRoute(generation);
      render();
      await pending;
      if (generation !== routeGeneration || state.expired) return;
      render();
      scheduleConnectionPoll();
    } else if (state.route.view === "sync" && state.route.newSync && !state.route.syncId) {
      await createSyncTaskFromRoute();
      return;
    } else if (state.route.view === "syncs") {
      if (!state.syncsLoaded) {
        await loadSyncsInitial(generation);
        if (state.expired) return;
      } else {
        render();
        scheduleSyncsPoll();
        refreshSyncsInPlace();
      }
    } else if (state.route.view === "sync" && state.route.tab === "attempts" && state.route.syncId) {
      location.hash = routeHash("job", { syncFilter: state.route.syncId, back: routeHash("sync", { syncId: state.route.syncId }) });
      return;
    } else if (state.route.view === "sync") {
      await loadSyncRoute();
      render();
      scheduleSyncPoll();
      if (state.route.tab) scrollToSyncTab(state.route.tab);
    }
  } catch (error) {
    if (state.expired) return;
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: `页面 ${location.hash || "#/"} 的数据请求`,
      impact: "当前页面数据未更新，已保留上一次可见内容（如有）。",
      next: "确认登录状态与 Coordinator 可用后重试或刷新页面。",
    }) });
    render();
  } finally {
    if (generation === routeGeneration && !state.expired) {
      if (popNavigation) {
        popNavigation = false;
        state.lastRenderedHash = targetHash;
        restoreScrollFor(targetHash);
      } else if (navigating) {
        if (scrollMemory.has(targetHash)) {
          state.lastRenderedHash = targetHash;
          restoreScrollFor(targetHash);
        } else {
          window.scrollTo(0, 0);
          state.lastRenderedHash = null;
        }
      }
    }
  }
}

async function refreshNodes() {
  state.nodesLoading = true;
  state.nodesError = null;
  try {
    const items = new Map();
    let cursor;
    do {
      const {result} = await api.nodes(cursor, state.nodesIncludeOffline);
      for (const item of result.items) items.set(item.id,item);
      if (result.hasMore && !(Number(result.nextCursor)>Number(cursor || 0))) throw new ApiError({code:"invalid_cursor"});
      cursor = result.hasMore ? result.nextCursor : null;
    } while (cursor);
    state.nodes = [...items.values()];
  } catch (error) {
    state.nodesError = error;
    state.nodes = [];
  } finally {
    state.nodesLoading = false;
  }
}

function render() {
  if (state.expired) return;
  const connectionFocusBefore = state.route.view === "connection" ? (document.activeElement?.dataset?.testid || null) : null;
  const explicitConnectionFocus = state.route.view === "connection" && Boolean(state.connectionFocus);
  updateNav();
  updateSession();
  renderBanner();
  renderToast();
  viewEl.replaceChildren();
  if (state.bootError) { renderOffline(); return; }
  if (state.route.view === "notfound") { renderNotFound(); return; }
  if (!viewAllowed(state.route.view)) { renderDenied(); return; }
  if (state.route.view === "builder") renderBuilder();
  else if (state.route.view === "drafts") renderDrafts();
  else if (state.route.view === "queue") renderQueue();
  else if (state.route.view === "home") renderHome();
  else if (state.route.view === "alerts") renderAlerts();
  else if (state.route.view === "events") renderEvents();
  else if (state.route.view === "connections") renderConnections();
  else if (state.route.view === "connection") renderConnection();
  else if (state.route.view === "nodes") renderNodes();
  else if (state.route.view === "node") renderNodeDetail();
  else if (state.route.view === "plugins") renderPlugins();
  else if (state.route.view === "plugin") renderPluginDetail();
  else if (state.route.view === "plugin-import") renderPluginImport();
  else if (state.route.view === "job") renderJob();
  else if (state.route.view === "syncs") renderSyncs();
  else renderSyncDetail();
  if (state.route.view === "connection" && connectionFocusBefore && !explicitConnectionFocus
    && (!document.activeElement || document.activeElement === document.body || !viewEl.contains(document.activeElement))) {
    const target = viewEl.querySelector(`[data-testid="${CSS.escape(connectionFocusBefore)}"]`);
    if (target && typeof target.focus === "function" && !target.disabled) target.focus({ preventScroll: true });
  }
  if (!canWrite()) {
    viewEl.querySelectorAll("#save-draft, #btn-preview, #btn-validate, #btn-place, [data-testid=remove-node], [data-testid=new-draft], .draft-name-input, [data-testid=version-select], [data-testid=plugin-form] :is(input,select,textarea), [data-testid=publish-plan-button], [data-testid=workflow-preview-run], [data-testid=undo-button], [data-testid=copy-nodes-button], [data-testid=paste-nodes-button], [data-testid=delete-selection-button], [data-testid=connect-mode-button], [data-testid=upstream-select], .canvas-port").forEach((control) => {
      control.disabled = true;
      control.title = "当前身份只读";
    });
  }
}

function renderNotFound() {
  viewEl.appendChild(h("section", { class: "card card-pad stack notfound-card", "data-testid": "not-found" },
    h("div", { class: "row" }, icon("info", 22), h("h1", { text: "页面不存在" })),
    h("p", { class: "muted", text: `未找到地址 #/${state.route.rawPath || ""} 对应的页面。请检查链接，或返回可用的工作区。` }),
    h("div", { class: "row" },
      h("a", { class: "btn primary", href: "#/builder", "data-testid": "not-found-home", text: "返回工作区" }),
      h("a", { class: "btn", href: "#/syncs", text: "同步任务" }))));
}

function renderDenied() {
  const labels = { builder: "工作流", drafts: "草稿", sync: "同步任务详情", syncs: "同步任务", job: "作业与运行详情", queue: "调度队列", nodes: "集群节点", node: "Worker 详情",
    connections: "数据连接", connection: "数据连接详情", plugins: "插件中心", plugin: "插件版本详情", "plugin-import": "离线导入插件包" };
  const landing = viewAllowed("builder") ? "builder" : viewAllowed("syncs") ? "syncs" : viewAllowed("drafts") ? "drafts" : "nodes";
  viewEl.appendChild(h("section", { class: "card card-pad stack notfound-card", "data-testid": "permission-denied", role: "alert" },
    h("div", { class: "row" }, icon("warning", 22), h("h1", { text: "无权访问该页面" })),
    h("p", { class: "muted", text: `当前身份（${state.boot?.caller?.identity || "未知"} · ${roleNames[state.boot?.caller?.role] || "未知角色"}）没有读取“${labels[state.route.view] || state.route.view}”的权限。可联系管理员调整角色或权限范围。` }),
    h("p", { class: "small muted", text: "页面校验只是提示，服务端仍按同一身份拒绝未授权的读取与操作。" }),
    h("div", { class: "row" }, h("a", { class: "btn primary", href: routeHash(landing), "data-testid": "denied-home", text: "前往可访问页面" }))));
}

/* ------------------------------ Builder ------------------------------ */

/* ---------------------- T07 canvas editing helpers ---------------------- */

const CANVAS_NODE_W = 208;
const CANVAS_NODE_H = 96;
const CANVAS_GRID = 8;
const CANVAS_MIN_ZOOM = 0.5;
const CANVAS_MAX_ZOOM = 1.75;
const HISTORY_LIMIT = 60;
const AUTOSAVE_DELAY_MS = 1600;
const LOCAL_BACKUP_DELAY_MS = 160;
const DIAGNOSE_DELAY_MS = 320;

function cloneJson(value) { return value === undefined ? undefined : JSON.parse(JSON.stringify(value)); }
function snapToGrid(value) { return Math.round(value / CANVAS_GRID) * CANVAS_GRID; }
function clampNumber(value, min, max) { return Math.min(max, Math.max(min, value)); }
function escapeAttr(value) { return String(value ?? "").replace(/["\\]/g, "\\$&"); }
function nodeById(id) { return state.draft?.nodes?.find((node) => node.id === id) || null; }
function parsePluginRef(ref) { return `${ref?.id || ""}@${ref?.version || ""}`; }
function shortText(value, max = 120) {
  const text = typeof value === "string" ? value : JSON.stringify(value);
  const flat = String(text ?? "").replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max - 1)}…` : flat;
}

function pluginIo(plugin) {
  if (plugin?.io && typeof plugin.io === "object") {
    return {
      inputs: Array.isArray(plugin.io.inputs) ? plugin.io.inputs : [],
      outputs: Array.isArray(plugin.io.outputs) ? plugin.io.outputs : [],
      inputDescription: plugin.io.inputDescription || "",
      outputDescription: plugin.io.outputDescription || "",
      previewable: plugin.io.previewable !== false,
      planNode: plugin.io.planNode !== false,
      requiresUpstream: Boolean(plugin.io.requiresUpstream),
      compatibility: plugin.io.compatibility || "",
      fields: Array.isArray(plugin.io.fields) ? plugin.io.fields : [],
    };
  }
  const type = plugin?.type || "transform";
  if (type === "source") return { inputs: [], outputs: ["records"], inputDescription: "无（数据源作为流程起点）", outputDescription: "记录流（discover 返回模式；read 返回一页记录）", previewable: true, planNode: true, requiresUpstream: false, compatibility: "可作为起点，连接到处理插件或写入目标。", fields: [] };
  if (type === "sink") return { inputs: ["records"], outputs: [], inputDescription: "1 路记录流（records）", outputDescription: "无（写入目标不产生输出流）", previewable: false, planNode: false, requiresUpstream: true, compatibility: "仅作为流程终点；预览跳过写入目标（目标端零写入）；逻辑计划发布暂不支持（T24/T29 范围）。", fields: [] };
  return { inputs: ["records"], outputs: ["records"], inputDescription: "1 路记录流（records）", outputDescription: "记录流（records）", previewable: true, planNode: true, requiresUpstream: true, compatibility: "接收 1 路上游输入，可连接到处理插件或写入目标。", fields: [] };
}

function nodeSummaryFor(node) {
  if (!node?.plugin) return null;
  return state.plugins.find((plugin) => plugin.id === node.plugin.id && plugin.version === node.plugin.version) || null;
}
function nodeMetaFor(node) {
  return nodeSummaryFor(node) || state.pluginDetails.get(`${node.plugin?.id}@${node.plugin?.version}`) || null;
}
function nodePluginType(node) {
  const meta = nodeMetaFor(node);
  if (!meta) return null;
  if (meta.type === "transform" && meta.category === "行动") return "action";
  return meta.type || null;
}
function nodeIo(node) { return pluginIo(nodeMetaFor(node)); }
function nodeDisplayName(node) {
  const meta = nodeMetaFor(node);
  return meta ? pluginPresentation(meta).displayName : (node?.plugin?.id || "未知插件");
}
function nodeTypeLabel(node) { return stages[nodePluginType(node)]?.[0] || "未安装插件"; }
function nodeLabelText(node) {
  const index = state.draft?.nodes?.indexOf(node) ?? -1;
  return `${index >= 0 ? index + 1 : "?"} · ${nodeDisplayName(node)}`;
}
function edgeKey(edge) { return `${edge?.from}->${edge?.to}`; }
function draftCore(draft) {
  return cloneJson({ name: draft?.name || "", nodes: draft?.nodes || [], edges: draft?.edges || [], scheduling: draft?.scheduling || null });
}
function draftCoreString(draft) { return JSON.stringify(draftCore(draft)); }

function nodePositionFor(node, index) {
  const x = Number.isFinite(node?.position?.x) ? node.position.x : 40 + (index % 4) * 220;
  const y = Number.isFinite(node?.position?.y) ? node.position.y : 40 + Math.floor(index / 4) * 130;
  return { x, y };
}
function canvasStageDimensions() {
  const nodes = state.draft?.nodes || [];
  let maxX = 0, maxY = 0;
  nodes.forEach((node, index) => {
    const point = nodePositionFor(node, index);
    maxX = Math.max(maxX, point.x + CANVAS_NODE_W);
    maxY = Math.max(maxY, point.y + CANVAS_NODE_H);
  });
  return { width: Math.max(1080, maxX + 200), height: Math.max(480, maxY + 160) };
}
function canvasViewport() { return document.getElementById("canvas-viewport"); }
function clampView(view) {
  return {
    zoom: clampNumber(Number(view.zoom) || 1, CANVAS_MIN_ZOOM, CANVAS_MAX_ZOOM),
    panX: Number.isFinite(Number(view.panX)) ? Number(view.panX) : 24,
    panY: Number.isFinite(Number(view.panY)) ? Number(view.panY) : 24,
    fitted: Boolean(view.fitted),
  };
}
function canvasViewStorageKey() {
  const identity = state.boot?.caller?.identity || state.boot?.target?.identity || "anonymous";
  return `flowra-studio-canvas:${identity}:${state.draft?.id || ""}`;
}
function loadCanvasView() {
  try {
    const raw = sessionStorage.getItem(canvasViewStorageKey());
    if (raw) return clampView(JSON.parse(raw));
  } catch { /* session only */ }
  return { zoom: 1, panX: 24, panY: 24, fitted: false };
}
function persistCanvasView() {
  try { sessionStorage.setItem(canvasViewStorageKey(), JSON.stringify(state.canvasView)); } catch { /* session only */ }
}
function setCanvasView(view, { persist = true } = {}) {
  state.canvasView = clampView({ ...state.canvasView, ...view });
  if (persist) persistCanvasView();
  applyCanvasTransform();
}
function applyCanvasTransform() {
  const stage = document.querySelector(".canvas-stage");
  if (!stage) return;
  const dims = canvasStageDimensions();
  stage.style.width = `${dims.width}px`;
  stage.style.height = `${dims.height}px`;
  stage.style.transform = `translate(${Math.round(state.canvasView.panX)}px, ${Math.round(state.canvasView.panY)}px) scale(${Number(state.canvasView.zoom.toFixed(4))})`;
  const label = document.getElementById("canvas-zoom");
  if (label) label.textContent = `${Math.round(state.canvasView.zoom * 100)}%`;
  const viewport = canvasViewport();
  if (viewport) {
    viewport.dataset.zoom = String(Number(state.canvasView.zoom.toFixed(3)));
    viewport.dataset.panX = String(Math.round(state.canvasView.panX));
    viewport.dataset.panY = String(Math.round(state.canvasView.panY));
  }
}
function eventToStagePoint(clientX, clientY) {
  const viewport = canvasViewport();
  if (!viewport) return { x: 0, y: 0 };
  const rect = viewport.getBoundingClientRect();
  return {
    x: (clientX - rect.left - state.canvasView.panX) / state.canvasView.zoom,
    y: (clientY - rect.top - state.canvasView.panY) / state.canvasView.zoom,
  };
}
function fitCanvas({ persist = true } = {}) {
  const viewport = canvasViewport();
  const nodes = state.draft?.nodes || [];
  if (!viewport) return;
  if (!nodes.length) {
    state.canvasView = clampView({ zoom: 1, panX: 24, panY: 24, fitted: true });
    if (persist) persistCanvasView();
    applyCanvasTransform();
    return;
  }
  const rect = viewport.getBoundingClientRect();
  const width = Math.max(320, rect.width || 900);
  const height = Math.max(240, rect.height || 420);
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  nodes.forEach((node, index) => {
    const point = nodePositionFor(node, index);
    minX = Math.min(minX, point.x);
    minY = Math.min(minY, point.y);
    maxX = Math.max(maxX, point.x + CANVAS_NODE_W);
    maxY = Math.max(maxY, point.y + CANVAS_NODE_H);
  });
  const pad = 28;
  const boxWidth = Math.max(1, maxX - minX);
  const boxHeight = Math.max(1, maxY - minY);
  const zoom = clampNumber(Math.min((width - pad * 2) / boxWidth, (height - pad * 2) / boxHeight), CANVAS_MIN_ZOOM, 1.15);
  state.canvasView = clampView({
    zoom,
    panX: (width - boxWidth * zoom) / 2 - minX * zoom,
    panY: (height - boxHeight * zoom) / 2 - minY * zoom,
    fitted: true,
  });
  if (persist) persistCanvasView();
  applyCanvasTransform();
}
function zoomCanvas(nextZoom) {
  const viewport = canvasViewport();
  const current = state.canvasView.zoom || 1;
  const zoom = clampNumber(nextZoom, CANVAS_MIN_ZOOM, CANVAS_MAX_ZOOM);
  if (!viewport || Math.abs(zoom - current) < 0.001) {
    state.canvasView = clampView({ ...state.canvasView, zoom, fitted: true });
    applyCanvasTransform();
    return;
  }
  const rect = viewport.getBoundingClientRect();
  const centerX = rect.width / 2, centerY = rect.height / 2;
  state.canvasView = clampView({
    ...state.canvasView,
    zoom,
    panX: centerX - (centerX - state.canvasView.panX) * (zoom / current),
    panY: centerY - (centerY - state.canvasView.panY) * (zoom / current),
    fitted: true,
  });
  persistCanvasView();
  applyCanvasTransform();
  updateCanvasToolbar();
}
function locateNodeOnCanvas(nodeId) {
  const viewport = canvasViewport();
  const index = state.draft?.nodes?.findIndex((node) => node.id === nodeId) ?? -1;
  if (!viewport || index < 0) return;
  const point = nodePositionFor(state.draft.nodes[index], index);
  const rect = viewport.getBoundingClientRect();
  const zoom = state.canvasView.zoom || 1;
  state.canvasView = clampView({
    ...state.canvasView,
    zoom,
    panX: rect.width / 2 - (point.x + CANVAS_NODE_W / 2) * zoom,
    panY: rect.height / 2 - (point.y + CANVAS_NODE_H / 2) * zoom,
    fitted: true,
  });
  persistCanvasView();
  applyCanvasTransform();
}

function currentDraftSnapshot() {
  return {
    name: state.draft.name,
    nodes: cloneJson(state.draft.nodes),
    edges: cloneJson(state.draft.edges || []),
    scheduling: cloneJson(state.draft.scheduling),
    selectedNodeId: state.selectedNodeId,
    selectedNodeIds: [...state.selectedNodeIds],
    selectedEdgeKey: state.selectedEdgeKey,
  };
}
function pushHistory(label, { coalesce = null } = {}) {
  if (!state.draft) return;
  const now = Date.now();
  if (coalesce && state.history.lastKey === coalesce && now - state.history.lastAt < 900) {
    state.history.lastAt = now;
    state.history.redo = [];
    updateCanvasToolbar();
    return;
  }
  state.history.undo.push({ label, snapshot: currentDraftSnapshot() });
  if (state.history.undo.length > HISTORY_LIMIT) state.history.undo.shift();
  state.history.redo = [];
  state.history.lastKey = coalesce;
  state.history.lastAt = now;
  updateCanvasToolbar();
}
function restoreDraftSnapshot(snapshot) {
  if (!state.draft || !snapshot) return;
  state.draft.name = snapshot.name;
  state.draft.nodes = cloneJson(snapshot.nodes);
  state.draft.edges = cloneJson(snapshot.edges);
  state.draft.scheduling = cloneJson(snapshot.scheduling);
  const ids = new Set(state.draft.nodes.map((node) => node.id));
  state.selectedNodeIds = new Set((snapshot.selectedNodeIds || []).filter((id) => ids.has(id)));
  state.selectedNodeId = snapshot.selectedNodeId && ids.has(snapshot.selectedNodeId)
    ? snapshot.selectedNodeId
    : ([...state.selectedNodeIds][0] || state.draft.nodes[0]?.id || null);
  if (state.selectedNodeId) state.selectedNodeIds.add(state.selectedNodeId);
  state.selectedEdgeKey = snapshot.selectedEdgeKey && (state.draft.edges || []).some((edge) => edgeKey(edge) === snapshot.selectedEdgeKey) ? snapshot.selectedEdgeKey : null;
  state.samples.clear();
  state.validations.clear();
  clearAllPreviews();
  state.pendingConnect = null;
  state.versionPrompt = null;
  state.workflowPreview = { ...state.workflowPreview, status: "idle", steps: [], token: state.workflowPreview.token + 1, error: null, cancelled: false, currentRunId: null, currentJobId: null };
  syncRouteSelection();
  markDirty({ diagnostics: false });
  render();
  runDiagnostics();
}
function undoDraft() {
  if (!state.draft || !state.history.undo.length) { setToast("没有可撤销的操作", ""); return; }
  const entry = state.history.undo.pop();
  state.history.redo.push({ label: entry.label, snapshot: currentDraftSnapshot() });
  state.history.lastKey = null;
  restoreDraftSnapshot(entry.snapshot);
  setToast(`已撤销：${entry.label}`, "ok");
}
function redoDraft() {
  if (!state.draft || !state.history.redo.length) return;
  const entry = state.history.redo.pop();
  state.history.undo.push({ label: entry.label, snapshot: currentDraftSnapshot() });
  state.history.lastKey = null;
  restoreDraftSnapshot(entry.snapshot);
  setToast(`已重做：${entry.label}`, "ok");
}
function syncRouteSelection() {
  if (!state.draft || state.route.view !== "builder") return;
  const ids = [...state.selectedNodeIds].filter((id) => state.draft.nodes.some((node) => node.id === id));
  const target = routeHash("builder", {
    draftId: state.draft.id,
    nodeId: state.selectedNodeId || undefined,
    sel: ids.length > 1 ? ids.join(",") : null,
  });
  if (location.hash !== target) history.replaceState(history.state, "", target);
  state.route = parseRoute();
  state.currentHash = location.hash || "#/";
  updateNav();
}

function nodeIssueCount(nodeId) {
  return (state.diagnostics.issues || []).filter((issue) => issue.nodeId === nodeId || (Array.isArray(issue.cycle) && issue.cycle.includes(nodeId))).length;
}
function edgeIssueReasons(index, from, to) {
  return (state.diagnostics.issues || []).filter((issue) => issue.edgeIndex === index
    || (issue.edge && issue.edge.from === from && issue.edge.to === to)
    || (Array.isArray(issue.edgeIndexes) && issue.edgeIndexes.includes(index)));
}
function canvasNodeAria(node) {
  const index = state.draft?.nodes?.indexOf(node) ?? -1;
  const selected = state.selectedNodeIds.has(node.id);
  const count = nodeIssueCount(node.id);
  return `节点 ${index + 1} ${nodeDisplayName(node)}，版本 ${node.plugin.version}，${nodeTypeLabel(node)}${selected ? "，已选中" : ""}${count ? `，有 ${count} 个诊断问题` : ""}；按 Enter 选择，方向键移动（Shift 加速），Delete 删除`;
}

function connectionCompatibility(fromId, toId) {
  const from = nodeById(fromId), to = nodeById(toId);
  if (!from || !to) return { ok: false, blocking: true, reason: "连线节点不存在" };
  if (fromId === toId) return { ok: false, blocking: true, reason: "节点不能连接到自身" };
  if ((state.draft?.edges || []).some((edge) => edge.from === fromId && edge.to === toId)) return { ok: false, blocking: true, reason: "这两个节点之间已有连线" };
  const fromType = nodePluginType(from), toType = nodePluginType(to);
  if (fromType === "sink") return { ok: false, reason: "写入目标没有输出流，不能作为连线起点（不兼容方向）" };
  if (toType === "source") return { ok: false, reason: "数据源不接受输入，不能作为连线终点（不兼容方向）" };
  if (!fromType || !toType) return { ok: false, reason: "节点插件未安装，无法判断输入输出兼容性；保存后由服务端诊断继续校验" };
  if (["transform", "action", "sink"].includes(toType)) {
    const incoming = (state.draft?.edges || []).filter((edge) => edge.to === toId).length;
    if (incoming >= 1) return { ok: false, reason: `目标节点已有 ${incoming} 路输入；处理插件与写入目标只接受 1 路输入（诊断会阻断）` };
  }
  return { ok: true, reason: "兼容：输出记录流（append）→ 输入记录流（append）" };
}
function connectNodes(fromId, toId, { announce = true } = {}) {
  if (!state.draft || !canWrite()) return false;
  const check = connectionCompatibility(fromId, toId);
  if (check.blocking) { setToast(check.reason, "error"); return false; }
  pushHistory("连线");
  state.draft.edges = [...(state.draft.edges || []), { from: fromId, to: toId }];
  state.selectedEdgeKey = edgeKey({ from: fromId, to: toId });
  state.pendingConnect = null;
  markDirty({ diagnostics: false });
  render();
  runDiagnostics();
  if (!check.ok && announce) setToast(`已添加连线，但存在不兼容：${check.reason}。请查看诊断修复。`, "error");
  else if (announce) setToast("已添加连线", "ok");
  return true;
}
function setConnectMode(nodeId) {
  if (!state.draft || !canWrite()) return;
  if (state.pendingConnect?.from === nodeId && !state.pendingConnect.pointer) {
    state.pendingConnect = null;
    render();
    setToast("已取消连线", "");
    return;
  }
  const node = nodeById(nodeId);
  if (!node) return;
  if (nodePluginType(node) === "sink") { setToast("写入目标没有输出流，不能作为连线起点", "error"); return; }
  state.pendingConnect = { from: nodeId };
  setToast(`已进入连线模式：点击目标节点完成「${nodeDisplayName(node)}」的输出连线；Esc 取消`, "");
  render();
}
function completePendingConnect(targetId) {
  const pending = state.pendingConnect;
  if (!pending) return false;
  const fromId = pending.from || targetId;
  const toId = pending.to || targetId;
  state.pendingConnect = null;
  return connectNodes(fromId, toId);
}
function cancelPendingConnect() {
  if (!state.pendingConnect) return;
  state.pendingConnect = null;
  render();
}
function applyConnectHighlights() {
  const pending = state.pendingConnect;
  const hint = document.getElementById("canvas-connect-status");
  if (hint) {
    if (!pending) hint.textContent = "";
    else if (pending.from) hint.textContent = `连线模式：起点「${nodeDisplayName(nodeById(pending.from) || { plugin: { id: "节点" } })}」→ 点击目标节点完成连线；不兼容连接会被允许添加并在诊断中阻断；按 Esc 取消。`;
    else if (pending.to) hint.textContent = `连线模式：终点「${nodeDisplayName(nodeById(pending.to) || { plugin: { id: "节点" } })}」← 点击上游节点完成连线；按 Esc 取消。`;
  }
  const connecting = Boolean(pending && !pending.pointer);
  document.querySelector(".canvas-card")?.classList.toggle("connecting", connecting);
  document.querySelectorAll("[data-canvas-node]").forEach((el) => {
    el.classList.remove("connect-ok", "connect-warn", "connect-bad", "connect-hover");
    if (!connecting) return;
    const id = el.dataset.nodeId;
    if (!id || id === (pending.from || pending.to)) return;
    const check = pending.from ? connectionCompatibility(pending.from, id) : connectionCompatibility(id, pending.to);
    el.classList.add(check.ok ? "connect-ok" : check.blocking ? "connect-bad" : "connect-warn");
  });
  const toggle = document.querySelector('[data-testid="connect-mode-button"]');
  if (toggle) {
    toggle.setAttribute("aria-pressed", String(connecting));
    toggle.classList.toggle("active", connecting);
  }
}
function highlightConnectTargets(clientX, clientY, pending) {
  const hovered = document.elementFromPoint(clientX, clientY)?.closest?.("[data-canvas-node]")?.dataset?.nodeId || null;
  document.querySelectorAll("[data-canvas-node]").forEach((el) => {
    el.classList.remove("connect-ok", "connect-warn", "connect-bad", "connect-hover");
    const id = el.dataset.nodeId;
    if (!id || id === (pending.from || pending.to)) return;
    const check = pending.from ? connectionCompatibility(pending.from, id) : connectionCompatibility(id, pending.to);
    el.classList.add(check.ok ? "connect-ok" : check.blocking ? "connect-bad" : "connect-warn");
    if (id === hovered) el.classList.add("connect-hover");
  });
}
function clearConnectHighlights() {
  document.querySelectorAll("[data-canvas-node]").forEach((el) => el.classList.remove("connect-ok", "connect-warn", "connect-bad", "connect-hover"));
}

function updateCanvasPositionsInPlace() {
  if (!state.draft) return;
  for (const node of state.draft.nodes) {
    const index = state.draft.nodes.indexOf(node);
    const point = nodePositionFor(node, index);
    const el = document.querySelector(`[data-canvas-node="${CSS.escape(node.id)}"]`);
    if (el) {
      el.style.left = `${point.x}px`;
      el.style.top = `${point.y}px`;
      el.setAttribute("aria-label", canvasNodeAria(node));
    }
  }
  applyCanvasTransform();
  renderCanvasEdges();
}
function updateSelectionInPlace() {
  if (!state.draft) return;
  document.querySelectorAll("[data-canvas-node]").forEach((el) => {
    const id = el.dataset.nodeId;
    const selected = state.selectedNodeIds.has(id);
    el.classList.toggle("selected", selected);
    el.setAttribute("aria-selected", String(selected));
    const node = nodeById(id);
    if (node) el.setAttribute("aria-label", canvasNodeAria(node));
  });
  document.querySelectorAll('[data-testid="node-strip"] .node-pill').forEach((el) => {
    const selected = state.selectedNodeIds.has(el.dataset.nodeId);
    el.classList.toggle("active", selected);
    el.setAttribute("aria-pressed", String(selected));
  });
  updateCanvasToolbar();
}
function beginNodePointer(event, node) {
  if (event.button !== 0 || event.target.closest("button")) return;
  if (state.pendingConnect) {
    event.preventDefault();
    event.stopPropagation();
    completePendingConnect(node.id);
    return;
  }
  const additive = event.shiftKey || event.metaKey || event.ctrlKey;
  if (additive) {
    event.preventDefault();
    event.stopPropagation();
    selectNode(node.id, { additive: true, focus: true });
    return;
  }
  if (!canWrite()) {
    event.preventDefault();
    selectNode(node.id, { focus: true });
    return;
  }
  event.preventDefault();
  event.stopPropagation();
  const wasSelected = state.selectedNodeIds.has(node.id);
  if (!wasSelected) {
    state.selectedNodeIds = new Set([node.id]);
    state.selectedNodeId = node.id;
    state.selectedEdgeKey = null;
    syncRouteSelection();
    updateSelectionInPlace();
  }
  const selected = state.draft.nodes.filter((item) => state.selectedNodeIds.has(item.id));
  const origins = new Map(selected.map((item) => {
    const index = state.draft.nodes.indexOf(item);
    return [item.id, nodePositionFor(item, index)];
  }));
  const startX = event.clientX, startY = event.clientY;
  const el = event.currentTarget;
  let dragging = false;
  try { el.setPointerCapture(event.pointerId); } catch { /* pointer capture optional */ }
  const onMove = (moveEvent) => {
    if (moveEvent.pointerId !== event.pointerId) return;
    const dxClient = moveEvent.clientX - startX, dyClient = moveEvent.clientY - startY;
    if (!dragging && Math.hypot(dxClient, dyClient) <= 4) return;
    if (!dragging) {
      dragging = true;
      pushHistory("移动节点", { coalesce: `move:${[...origins.keys()].sort().join(",")}` });
      el.classList.add("dragging");
    }
    const dx = dxClient / state.canvasView.zoom, dy = dyClient / state.canvasView.zoom;
    for (const item of selected) {
      const origin = origins.get(item.id);
      item.position = {
        x: clampNumber(snapToGrid(origin.x + dx), 8, 4096),
        y: clampNumber(snapToGrid(origin.y + dy), 8, 4096),
      };
    }
    updateCanvasPositionsInPlace();
    updateSelectionInPlace();
  };
  const finish = (upEvent) => {
    if (upEvent.pointerId !== event.pointerId) return;
    el.removeEventListener("pointermove", onMove);
    el.removeEventListener("pointerup", finish);
    el.removeEventListener("pointercancel", finish);
    try { el.releasePointerCapture(event.pointerId); } catch { /* already released */ }
    el.classList.remove("dragging");
    if (dragging) {
      markDirty();
      runDiagnostics();
      render();
      const nodeEl = document.querySelector(`[data-canvas-node="${CSS.escape(node.id)}"]`);
      nodeEl?.focus({ preventScroll: true });
    } else if (!wasSelected) {
      selectNode(node.id, { focus: true });
    } else {
      selectNode(node.id, { focus: true });
    }
  };
  el.addEventListener("pointermove", onMove);
  el.addEventListener("pointerup", finish);
  el.addEventListener("pointercancel", finish);
}
function beginPortInteraction(event, node, side) {
  if (event.button > 0 || !canWrite()) return;
  event.preventDefault();
  event.stopPropagation();
  const port = event.currentTarget;
  const startX = event.clientX, startY = event.clientY;
  let moved = false;
  state.pendingConnect = side === "out" ? { from: node.id } : { to: node.id };
  try { port.setPointerCapture(event.pointerId); } catch { /* pointer capture optional */ }
  const onMove = (moveEvent) => {
    if (moveEvent.pointerId !== event.pointerId) return;
    if (!moved && Math.hypot(moveEvent.clientX - startX, moveEvent.clientY - startY) <= 4) return;
    moved = true;
    state.pendingConnect = { ...(state.pendingConnect || {}), pointer: eventToStagePoint(moveEvent.clientX, moveEvent.clientY), dragging: true };
    renderCanvasEdges();
    highlightConnectTargets(moveEvent.clientX, moveEvent.clientY, state.pendingConnect);
  };
  const finish = (upEvent) => {
    if (upEvent.pointerId !== event.pointerId) return;
    port.removeEventListener("pointermove", onMove);
    port.removeEventListener("pointerup", finish);
    port.removeEventListener("pointercancel", cancel);
    try { port.releasePointerCapture(event.pointerId); } catch { /* already released */ }
    clearConnectHighlights();
    if (!moved) {
      state.pendingConnect = side === "out" ? { from: node.id } : { to: node.id };
      state.pendingFocus = `node-pill-${node.id}`;
      render();
      return;
    }
    const targetEl = document.elementFromPoint(upEvent.clientX, upEvent.clientY)?.closest?.("[data-canvas-node]");
    const targetId = targetEl?.dataset?.nodeId || null;
    state.pendingConnect = null;
    state.pendingConnectDragging = false;
    if (targetId && targetId !== node.id) {
      if (side === "out") connectNodes(node.id, targetId);
      else connectNodes(targetId, node.id);
    } else {
      render();
      if (targetId === node.id) setToast("节点不能连接到自身", "error");
    }
  };
  const cancel = () => {
    port.removeEventListener("pointermove", onMove);
    port.removeEventListener("pointerup", finish);
    port.removeEventListener("pointercancel", cancel);
    state.pendingConnect = null;
    clearConnectHighlights();
    render();
  };
  port.addEventListener("pointermove", onMove);
  port.addEventListener("pointerup", finish);
  port.addEventListener("pointercancel", cancel);
}
function handlePortKeydown(event, node, side) {
  if (event.key !== "Enter" && event.key !== " ") return;
  event.preventDefault();
  event.stopPropagation();
  if (!canWrite()) return;
  if (state.pendingConnect) { completePendingConnect(node.id); return; }
  if (side === "out" && nodePluginType(node) === "sink") { setToast("写入目标没有输出流，不能作为连线起点", "error"); return; }
  state.pendingConnect = side === "out" ? { from: node.id } : { to: node.id };
  state.pendingFocus = `node-pill-${node.id}`;
  render();
}
function moveSelectedByKeyboard(node, dx, dy) {
  if (!canWrite() || !state.draft) return;
  if (!state.selectedNodeIds.has(node.id)) {
    state.selectedNodeIds = new Set([node.id]);
    state.selectedNodeId = node.id;
    syncRouteSelection();
  }
  pushHistory("移动节点", { coalesce: `move:${[...state.selectedNodeIds].sort().join(",")}` });
  for (const id of state.selectedNodeIds) {
    const item = nodeById(id);
    if (!item) continue;
    const index = state.draft.nodes.indexOf(item);
    const point = nodePositionFor(item, index);
    item.position = { x: clampNumber(point.x + dx, 8, 4096), y: clampNumber(point.y + dy, 8, 4096) };
  }
  updateCanvasPositionsInPlace();
  updateSelectionInPlace();
  markDirty();
  runDiagnostics();
  const el = document.querySelector(`[data-canvas-node="${CSS.escape(node.id)}"]`);
  if (el) el.focus({ preventScroll: true });
}
function handleCanvasNodeKeydown(event, node) {
  if (state.pendingConnect) {
    if (event.key === "Enter" || event.key === " ") {
      event.preventDefault();
      event.stopPropagation();
      completePendingConnect(node.id);
      return;
    }
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      cancelPendingConnect();
      return;
    }
  }
  if (event.ctrlKey || event.metaKey || event.altKey) return;
  const step = event.shiftKey ? 24 : 12;
  const delta = { ArrowLeft: [-step, 0], ArrowRight: [step, 0], ArrowUp: [0, -step], ArrowDown: [0, step] }[event.key];
  if (delta) {
    event.preventDefault();
    event.stopPropagation();
    moveSelectedByKeyboard(node, delta[0], delta[1]);
    return;
  }
  if (event.key === "Enter" || event.key === " ") {
    event.preventDefault();
    event.stopPropagation();
    selectNode(node.id, { focus: true });
    return;
  }
  if (event.key === "Delete" || event.key === "Backspace") {
    event.preventDefault();
    event.stopPropagation();
    deleteSelection();
    return;
  }
  if (event.key === "Escape") {
    event.preventDefault();
    state.selectedEdgeKey = null;
    selectNode(node.id, { focus: true });
    return;
  }
  if (event.key === "c" || event.key === "C") { event.preventDefault(); setConnectMode(node.id); return; }
  if (event.key === "f" || event.key === "F") { event.preventDefault(); fitCanvas(); return; }
  if (event.key === "l" || event.key === "L") { event.preventDefault(); locateNodeOnCanvas(node.id); return; }
  if (event.key === "+" || event.key === "=") { event.preventDefault(); zoomCanvas(state.canvasView.zoom * 1.15); return; }
  if (event.key === "-") { event.preventDefault(); zoomCanvas(state.canvasView.zoom / 1.15); return; }
  if (event.key === "0") { event.preventDefault(); zoomCanvas(1); return; }
  if (event.key === "?") { event.preventDefault(); openShortcutHelp(); }
}
function bindCanvasViewportInteractions(viewport) {
  if (!viewport) return;
  let marquee = null;
  viewport.addEventListener("pointerdown", (event) => {
    if (event.target.closest("[data-canvas-node]") || event.target.closest(".canvas-edge") || event.target.closest("button")) return;
    if (event.button === 1) {
      event.preventDefault();
      const start = { x: event.clientX, y: event.clientY, panX: state.canvasView.panX, panY: state.canvasView.panY };
      const move = (moveEvent) => setCanvasView({ panX: start.panX + (moveEvent.clientX - start.x), panY: start.panY + (moveEvent.clientY - start.y), fitted: true });
      const up = () => { viewport.removeEventListener("pointermove", move); viewport.removeEventListener("pointerup", up); };
      viewport.addEventListener("pointermove", move);
      viewport.addEventListener("pointerup", up);
      return;
    }
    if (event.button !== 0) return;
    if (state.pendingConnect) { cancelPendingConnect(); return; }
    event.preventDefault();
    const additive = event.shiftKey || event.metaKey || event.ctrlKey;
    const startPoint = eventToStagePoint(event.clientX, event.clientY);
    const startClient = { x: event.clientX, y: event.clientY };
    let moved = false;
    const stage = viewport.querySelector(".canvas-stage");
    let box = null;
    const move = (moveEvent) => {
      if (moveEvent.pointerId !== event.pointerId) return;
      if (!moved && Math.hypot(moveEvent.clientX - startClient.x, moveEvent.clientY - startClient.y) <= 4) return;
      moved = true;
      if (!box) {
        box = document.createElement("div");
        box.className = "canvas-marquee";
        stage?.appendChild(box);
      }
      const point = eventToStagePoint(moveEvent.clientX, moveEvent.clientY);
      const left = Math.min(startPoint.x, point.x), top = Math.min(startPoint.y, point.y);
      box.style.left = `${left}px`;
      box.style.top = `${top}px`;
      box.style.width = `${Math.abs(point.x - startPoint.x)}px`;
      box.style.height = `${Math.abs(point.y - startPoint.y)}px`;
    };
    const finish = (upEvent) => {
      if (upEvent.pointerId !== event.pointerId) return;
      viewport.removeEventListener("pointermove", move);
      viewport.removeEventListener("pointerup", finish);
      viewport.removeEventListener("pointercancel", finish);
      box?.remove();
      if (moved) {
        const end = eventToStagePoint(upEvent.clientX, upEvent.clientY);
        const left = Math.min(startPoint.x, end.x), right = Math.max(startPoint.x, end.x);
        const top = Math.min(startPoint.y, end.y), bottom = Math.max(startPoint.y, end.y);
        const hits = new Set(additive ? state.selectedNodeIds : []);
        state.draft.nodes.forEach((node, index) => {
          const point = nodePositionFor(node, index);
          if (point.x < right && point.x + CANVAS_NODE_W > left && point.y < bottom && point.y + CANVAS_NODE_H > top) hits.add(node.id);
        });
        state.selectedNodeIds = hits;
        state.selectedNodeId = [...hits][0] || null;
        state.selectedEdgeKey = null;
        syncRouteSelection();
        render();
      } else if (state.selectedNodeIds.size || state.selectedEdgeKey) {
        state.selectedNodeIds = new Set();
        state.selectedNodeId = null;
        state.selectedEdgeKey = null;
        syncRouteSelection();
        render();
      }
    };
    viewport.addEventListener("pointermove", move);
    viewport.addEventListener("pointerup", finish);
    viewport.addEventListener("pointercancel", finish);
  });
  viewport.addEventListener("wheel", (event) => {
    event.preventDefault();
    if (event.ctrlKey || event.metaKey) {
      zoomCanvas(state.canvasView.zoom * (event.deltaY < 0 ? 1.1 : 0.9));
    } else {
      setCanvasView({ panX: state.canvasView.panX - event.deltaX, panY: state.canvasView.panY - event.deltaY, fitted: true });
    }
  }, { passive: false });
  viewport.addEventListener("keydown", (event) => {
    if (event.target !== viewport) return;
    if (event.ctrlKey || event.metaKey || event.altKey) return;
    const pan = { ArrowLeft: [24, 0], ArrowRight: [-24, 0], ArrowUp: [0, 24], ArrowDown: [0, -24] }[event.key];
    if (pan) { event.preventDefault(); setCanvasView({ panX: state.canvasView.panX + pan[0], panY: state.canvasView.panY + pan[1], fitted: true }); return; }
    if (event.key === "f" || event.key === "F") { event.preventDefault(); fitCanvas(); return; }
    if (event.key === "l" || event.key === "L") { event.preventDefault(); const node = selectedNode(); if (node) locateNodeOnCanvas(node.id); return; }
    if (event.key === "+" || event.key === "=") { event.preventDefault(); zoomCanvas(state.canvasView.zoom * 1.15); return; }
    if (event.key === "-") { event.preventDefault(); zoomCanvas(state.canvasView.zoom / 1.15); return; }
    if (event.key === "0") { event.preventDefault(); zoomCanvas(1); return; }
    if (event.key === "?") { event.preventDefault(); openShortcutHelp(); return; }
    if (event.key === "Escape" && state.pendingConnect) { event.preventDefault(); cancelPendingConnect(); }
  });
}

function updateCanvasToolbar() {
  if (!state.draft) return;
  const editable = canWrite();
  const set = (testId, disabled, title) => {
    const el = document.querySelector(`[data-testid="${testId}"]`);
    if (!el) return;
    el.disabled = Boolean(disabled);
    if (title) { el.title = title; el.setAttribute("aria-label", title); }
  };
  const hasSelection = state.selectedNodeIds.size > 0;
  const hasUndo = editable && state.history.undo.length > 0;
  const hasRedo = editable && state.history.redo.length > 0;
  set("undo-button", !hasUndo, `撤销${state.history.undo.length ? `（${state.history.undo[state.history.undo.length - 1].label}）` : "（暂无可撤销操作）"} · Ctrl+Z${editable ? "" : " · 当前身份只读"}`);
  set("redo-button", !hasRedo, `重做${state.history.redo.length ? `（${state.history.redo[state.history.redo.length - 1].label}）` : "（暂无可重做操作）"} · Ctrl+Shift+Z / Ctrl+Y${editable ? "" : " · 当前身份只读"}`);
  set("copy-nodes-button", !editable || !hasSelection, `复制所选节点（${state.selectedNodeIds.size}）· Ctrl+C${state.selectedNodeIds.size ? "" : " · 先选择节点"}`);
  set("paste-nodes-button", !editable || !state.clipboard?.nodes?.length, state.clipboard?.nodes?.length ? `粘贴 ${state.clipboard.nodes.length} 个节点 · Ctrl+V` : "粘贴（剪贴板为空）· Ctrl+V");
  set("delete-selection-button", !editable || (!hasSelection && !state.selectedEdgeKey), state.selectedEdgeKey ? "删除所选连线 · Delete" : hasSelection ? `删除所选 ${state.selectedNodeIds.size} 个节点 · Delete` : "删除（先选择节点或连线）· Delete");
  set("connect-mode-button", !editable || !hasSelection, hasSelection ? `从所选节点连线 · C；点击目标节点完成，Esc 取消` : "连线（先选择起点节点）· C");
  set("undo-button", !hasUndo, undefined);
  const zoomLabel = document.getElementById("canvas-zoom");
  if (zoomLabel) zoomLabel.textContent = `${Math.round(state.canvasView.zoom * 100)}%`;
}

function copySelection() {
  if (!state.draft) return false;
  const ids = new Set(state.selectedNodeIds);
  if (!ids.size) { setToast("请先选择要复制的节点", ""); return false; }
  const nodes = state.draft.nodes.filter((node) => ids.has(node.id)).map((node) => cloneJson(node));
  const edges = (state.draft.edges || []).filter((edge) => ids.has(edge.from) && ids.has(edge.to)).map((edge) => cloneJson(edge));
  state.clipboard = { nodes, edges };
  setToast(`已复制 ${nodes.length} 个节点${edges.length ? `与 ${edges.length} 条连线` : ""}`, "ok");
  updateCanvasToolbar();
  return true;
}
function pasteClipboard() {
  if (!state.draft || !state.clipboard?.nodes?.length || !canWrite()) return false;
  pushHistory("粘贴节点");
  const idMap = new Map();
  const created = [];
  const existing = new Set(state.draft.nodes.map((node) => node.id));
  for (const source of state.clipboard.nodes) {
    let id = nodeIdFor("node");
    while (existing.has(id)) id = nodeIdFor("node");
    existing.add(id);
    idMap.set(source.id, id);
    const index = state.draft.nodes.length;
    const position = Number.isFinite(source.position?.x)
      ? { x: source.position.x + 48, y: (source.position.y || 0) + 48 }
      : { x: 40 + (index % 4) * 220 + 48, y: 40 + Math.floor(index / 4) * 130 + 48 };
    state.draft.nodes.push({ id, plugin: { ...source.plugin }, config: cloneJson(source.config || {}), position });
    created.push(id);
  }
  for (const edge of state.clipboard.edges || []) {
    const from = idMap.get(edge.from), to = idMap.get(edge.to);
    if (from && to) state.draft.edges = [...(state.draft.edges || []), { from, to }];
  }
  state.selectedNodeIds = new Set(created);
  state.selectedNodeId = created[created.length - 1] || null;
  state.selectedEdgeKey = null;
  syncRouteSelection();
  markDirty({ diagnostics: false });
  render();
  runDiagnostics();
  setToast(`已粘贴 ${created.length} 个节点`, "ok");
  return true;
}
function deleteSelection() {
  if (!state.draft || !canWrite()) return false;
  if (state.selectedEdgeKey) {
    const edges = state.draft.edges || [];
    const index = edges.findIndex((edge) => edgeKey(edge) === state.selectedEdgeKey);
    if (index >= 0) {
      pushHistory("删除连线");
      state.draft.edges = edges.filter((_, itemIndex) => itemIndex !== index);
      state.selectedEdgeKey = null;
      markDirty({ diagnostics: false });
      render();
      runDiagnostics();
      setToast("已删除连线", "ok");
      return true;
    }
    state.selectedEdgeKey = null;
  }
  const ids = new Set(state.selectedNodeIds);
  if (!ids.size) return false;
  pushHistory("删除节点");
  state.draft.nodes = state.draft.nodes.filter((node) => !ids.has(node.id));
  state.draft.edges = (state.draft.edges || []).filter((edge) => !ids.has(edge.from) && !ids.has(edge.to));
  for (const id of ids) {
    state.samples.delete(id);
    state.validations.delete(id);
    resetPreview(id);
  }
  state.selectedNodeIds = new Set();
  state.selectedEdgeKey = null;
  state.pendingConnect = null;
  state.selectedNodeId = state.draft.nodes[0]?.id || null;
  if (state.selectedNodeId) state.selectedNodeIds.add(state.selectedNodeId);
  syncRouteSelection();
  markDirty({ diagnostics: false });
  render();
  runDiagnostics();
  setToast(`已删除 ${ids.size} 个节点及其连线`, "ok");
  return true;
}
function selectAllNodes() {
  if (!state.draft?.nodes.length) return;
  state.selectedNodeIds = new Set(state.draft.nodes.map((node) => node.id));
  state.selectedNodeId = state.selectedNodeId && state.selectedNodeIds.has(state.selectedNodeId)
    ? state.selectedNodeId
    : state.draft.nodes[state.draft.nodes.length - 1].id;
  state.selectedEdgeKey = null;
  syncRouteSelection();
  render();
}
function duplicateSelection() {
  if (!state.draft || !canWrite() || !state.selectedNodeIds.size) return;
  if (!copySelection()) return;
  const previous = state.clipboard;
  pasteClipboard();
  if (previous) state.clipboard = previous;
  setToast("已复制并粘贴所选节点", "ok");
  updateCanvasToolbar();
}

/* ---------------------- T07 autosave, conflict & recovery ---------------------- */

function backupStorageKey(id) {
  const identity = state.boot?.caller?.identity || state.boot?.target?.identity || "anonymous";
  return `flowra-studio-draft-backup:${identity}:${id}`;
}
function readLocalBackup(id) {
  if (!id) return null;
  try {
    const raw = localStorage.getItem(backupStorageKey(id));
    if (!raw) return null;
    const parsed = JSON.parse(raw);
    if (!parsed || parsed.draftId !== id || !parsed.draft || typeof parsed.draft !== "object") return null;
    return parsed;
  } catch { return null; }
}
function writeLocalBackup() {
  if (!state.draft?.id || !state.dirty) return;
  try {
    const payload = {
      draftId: state.draft.id,
      baseRevision: Number(state.draft.revision) || 0,
      savedAtMs: Date.now(),
      draft: draftCore(state.draft),
    };
    localStorage.setItem(backupStorageKey(state.draft.id), JSON.stringify(payload));
    state.autosave.localSavedAt = payload.savedAtMs;
  } catch {
    state.autosave.localSavedAt = null;
  }
  updateSaveState();
}
function clearLocalBackup(id) {
  const target = id || state.draft?.id;
  if (!target) return;
  try { localStorage.removeItem(backupStorageKey(target)); } catch { /* storage unavailable */ }
  if (!id || id === state.draft?.id) state.autosave.localSavedAt = null;
}
function scheduleLocalBackup() {
  if (state.autosave.localTimer) clearTimeout(state.autosave.localTimer);
  state.autosave.localTimer = setTimeout(() => {
    state.autosave.localTimer = null;
    if (state.draft) writeLocalBackup();
  }, LOCAL_BACKUP_DELAY_MS);
}
function formatClock(ms) {
  const date = new Date(ms);
  return [date.getHours(), date.getMinutes(), date.getSeconds()].map((part) => String(part).padStart(2, "0")).join(":");
}
function saveStateLabel() {
  if (!state.draft) return "";
  if (state.saving) return "正在保存…";
  if (state.conflict) return `保存冲突 · 本机修改未保存（服务器修订 ${state.conflict.serverRevision}）`;
  if (state.dirty) {
    const local = state.autosave.localSavedAt ? ` · 本机暂存 ${formatClock(state.autosave.localSavedAt)}` : "";
    if (state.autosave.offline) return `离线 · 修改已暂存本机${state.autosave.localSavedAt ? `（${formatClock(state.autosave.localSavedAt)}）` : ""}，等待重连`;
    if (state.autosave.pending) return `有未保存更改${local} · 等待自动保存`;
    return `有未保存更改${local}`;
  }
  return "已保存";
}
function scheduleAutosave(delay = AUTOSAVE_DELAY_MS) {
  if (!state.draft || !canWrite()) return;
  if (state.autosave.timer) clearTimeout(state.autosave.timer);
  if (state.autosave.blocked || state.conflict) return;
  state.autosave.pending = true;
  state.autosave.timer = setTimeout(async () => {
    state.autosave.timer = null;
    if (!state.draft || !state.dirty || !canWrite() || state.conflict || state.autosave.blocked) { updateSaveState(); return; }
    if (state.saving) { scheduleAutosave(700); return; }
    if (document.querySelector("dialog[open]") || state.leavingDialogOpen) { scheduleAutosave(900); return; }
    await saveDraft({ manual: false, auto: true });
  }, delay);
  updateSaveState();
}
function clearDraftTimers() {
  if (state.autosave.timer) { clearTimeout(state.autosave.timer); state.autosave.timer = null; }
  if (state.autosave.localTimer) { clearTimeout(state.autosave.localTimer); state.autosave.localTimer = null; }
  if (state.autosave.retryTimer) { clearTimeout(state.autosave.retryTimer); state.autosave.retryTimer = null; }
  if (state.diagnostics.timer) { clearTimeout(state.diagnostics.timer); state.diagnostics.timer = null; }
  if (state.builderSkeletonTimer) { clearTimeout(state.builderSkeletonTimer); state.builderSkeletonTimer = null; }
  state.autosave.pending = false;
}
function leaveBuilderContext() {
  clearDraftTimers();
  state.diagnostics.token++;
  state.workflowPreview.token++;
  if (state.workflowPreview.status === "running") {
    state.workflowPreview.cancelled = true;
    state.workflowPreview.status = "cancelled";
    const runId = state.workflowPreview.currentRunId;
    if (runId) api.cancelRun(runId, `studio-abandon-${randomHex(8)}`).catch(() => {});
    state.workflowPreview.currentRunId = null;
    state.workflowPreview.currentJobId = null;
  }
  state.pendingConnect = null;
}
function scheduleAutosaveRetry() {
  if (state.autosave.retryTimer) return;
  state.autosave.retryTimer = setTimeout(() => {
    state.autosave.retryTimer = null;
    if (state.draft && state.dirty && !state.autosave.blocked && !state.conflict) scheduleAutosave(200);
  }, 3000);
}
function draftDiff(local, server) {
  const items = [];
  if ((local.name || "") !== (server.name || "")) items.push({ kind: "name", label: "草稿名称", local: local.name || "", server: server.name || "" });
  if (JSON.stringify(local.scheduling || null) !== JSON.stringify(server.scheduling || null)) items.push({ kind: "scheduling", label: "运行设置（资源池 / 执行范围 / 单元资源 / 优先级 / 算法 / 时限）", local: "本机已修改", server: "服务器当前值" });
  const localNodes = new Map((local.nodes || []).map((node) => [node.id, node]));
  const serverNodes = new Map((server.nodes || []).map((node) => [node.id, node]));
  for (const [id, node] of localNodes) {
    if (!serverNodes.has(id)) { items.push({ kind: "node-added", label: `节点 ${id}（仅本机）`, local: `${nodeDisplayName(node)} v${node.plugin?.version || "?"}`, server: "不存在" }); continue; }
    const other = serverNodes.get(id);
    if (parsePluginRef(node.plugin) !== parsePluginRef(other.plugin)) items.push({ kind: "node-plugin", label: `节点 ${id} 的插件版本`, local: parsePluginRef(node.plugin), server: parsePluginRef(other.plugin) });
    const keys = new Set([...Object.keys(node.config || {}), ...Object.keys(other.config || {})]);
    for (const key of keys) {
      const left = node.config?.[key], right = other.config?.[key];
      if (JSON.stringify(left) !== JSON.stringify(right)) items.push({ kind: "node-config", label: `节点 ${id} 字段 ${key}（${nodeDisplayName(node)}）`, local: left === undefined ? "未设置" : shortText(left, 90), server: right === undefined ? "未设置" : shortText(right, 90) });
    }
    if (JSON.stringify(node.position || null) !== JSON.stringify(other.position || null)) items.push({ kind: "node-position", label: `节点 ${id} 位置`, local: node.position ? `(${Math.round(node.position.x)}, ${Math.round(node.position.y)})` : "默认", server: other.position ? `(${Math.round(other.position.x)}, ${Math.round(other.position.y)})` : "默认" });
  }
  for (const [id, node] of serverNodes) if (!localNodes.has(id)) items.push({ kind: "node-removed", label: `节点 ${id}（仅服务器）`, local: "不存在", server: `${nodeDisplayName(node)} v${node.plugin?.version || "?"}` });
  const localEdges = new Set((local.edges || []).map((edge) => edgeKey(edge)));
  const serverEdges = new Set((server.edges || []).map((edge) => edgeKey(edge)));
  for (const key of localEdges) if (!serverEdges.has(key)) items.push({ kind: "edge-added", label: `连线 ${key}（仅本机）`, local: "存在", server: "不存在" });
  for (const key of serverEdges) if (!localEdges.has(key)) items.push({ kind: "edge-removed", label: `连线 ${key}（仅服务器）`, local: "不存在", server: "存在" });
  return items;
}
function renderConflictBody(local, server, items, { recovery = null } = {}) {
  const list = items.length
    ? h("div", { class: "conflict-diff", "data-testid": recovery ? "recovery-diff" : "conflict-diff" },
      ...items.map((item, index) => h("div", { class: "conflict-item", "data-kind": item.kind, "data-testid": `conflict-item-${index}` },
        h("div", { class: "conflict-label", text: item.label }),
        h("div", { class: "conflict-values" },
          h("span", { class: "conflict-local" }, h("span", { class: "badge", text: "本机" }), h("code", { class: "mono", text: item.local })),
          h("span", { class: "conflict-server" }, h("span", { class: "badge", text: "服务器" }), h("code", { class: "mono", text: item.server }))))))
    : h("div", { class: "notice", text: "本机内容与服务器内容语义相同，没有字段级差异。" });
  return h("div", { class: "conflict-body" },
    h("div", { class: "conflict-versions" },
      h("div", { class: "conflict-version local" },
        h("strong", { "data-testid": "conflict-local-revision", text: `本机修改 · 基于修订 ${local.baseRevision}` }),
        h("div", { class: "small muted", text: recovery ? `本机暂存于 ${formatTime(recovery.savedAtMs)}` : "尚未保存到服务端" })),
      h("div", { class: "conflict-version server" },
        h("strong", { "data-testid": "conflict-server-revision", text: `服务器当前 · 修订 ${server.revision}` }),
        h("div", { class: "small muted", text: `最近更新 ${formatTime(server.updatedAtMs)}` }))),
    server.revision !== local.baseRevision && h("div", { class: "notice warn", text: "服务器修订已前进：直接覆盖会丢失他人编辑。本流程不会自动改写服务器草稿；请选择另存为副本或加载服务器版本。" }),
    list,
    h("p", { class: "small muted", text: "差异列中“本机”为当前页面内容，“服务器”为服务端最新修订；左侧为缺失/未设置。动作不会自动合并或覆盖服务器草稿。" }));
}
async function createDraftCopyFromLocal(localDraft, items = []) {
  const baseName = (localDraft.name || state.draft?.name || "未命名草稿").trim() || "未命名草稿";
  const suffix = "（本机副本）";
  const name = `${baseName.slice(0, Math.max(1, 120 - suffix.length))}${suffix}`;
  const payload = { name, nodes: cloneJson(localDraft.nodes || []), edges: cloneJson(localDraft.edges || []), scheduling: cloneJson(localDraft.scheduling || state.draft?.scheduling), requestId: `studio-copy-${randomHex(12)}` };
  const created = await api.createDraft(payload);
  return created.result;
}
async function handleDraftConflict() {
  if (!state.draft || state.conflictBusy) return;
  state.conflictBusy = true;
  state.autosave.blocked = true;
  const localId = state.draft.id;
  try {
    const response = await api.draft(localId);
    if (!state.draft || state.draft.id !== localId) return;
    const server = response.result.resource;
    const local = { name: state.draft.name, nodes: cloneJson(state.draft.nodes), edges: cloneJson(state.draft.edges || []), scheduling: cloneJson(state.draft.scheduling), baseRevision: state.draft.revision };
    const items = draftDiff(local, server);
    state.conflict = { local, server, serverRevision: server.revision, items, serverDraft: server };
    updateSaveState();
    updateCanvasToolbar();
    const choice = await openModal({
      title: "草稿保存冲突：比较本机与服务器版本",
      description: `本机修改基于修订 ${local.baseRevision}，服务器已有修订 ${server.revision}。服务端较新版本未被覆盖；请选择处理方式。`,
      testId: "draft-conflict-dialog",
      className: "conflict-dialog",
      body: renderConflictBody(local, server, items),
      actions: [
        { label: "稍后决定", value: "later", className: "btn ghost", testId: "conflict-later", initial: true },
        { label: "加载服务器版本", value: "load-server", className: "btn", testId: "conflict-load-server" },
        { label: "另存为副本", value: "save-copy", className: "btn primary", testId: "conflict-save-copy" },
      ],
    });
    if (!state.draft || state.draft.id !== localId) return;
    if (choice === "load-server") {
      await loadServerDraftVersion(server);
      setToast(`已加载服务器修订 ${server.revision}；本机修改已丢弃，服务器内容保持最新`, "ok");
    } else if (choice === "save-copy") {
      const copy = await createDraftCopyFromLocal(local);
      clearLocalBackup(localId);
      state.dirty = false;
      state.conflict = null;
      state.autosave.blocked = false;
      state.allowNavigation = true;
      location.hash = routeHash("builder", { draftId: copy.id, nodeId: copy.nodes?.[0]?.id });
      setToast(`已另存为副本「${copy.name}」修订 ${copy.revision}；服务器草稿保持修订 ${server.revision} 不变`, "ok");
    } else {
      setToast("已保留本机修改；自动保存暂停，可随时再次点击保存进行版本比较", "");
    }
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: `草稿 ${localId} 的版本比较`,
      impact: "未能读取服务器最新修订；本机修改仍在页面中且未覆盖服务器。",
      next: "确认登录状态与网络后再次保存，或稍后重试版本比较；如持续失败先复制本机修改。",
    }) });
  } finally {
    state.conflictBusy = false;
    updateSaveState();
    updateCanvasToolbar();
  }
}
async function loadServerDraftVersion(serverDraft) {
  const requestedId = serverDraft.id;
  clearLocalBackup(requestedId);
  openDraft(serverDraft);
  state.selectedNodeId = state.route.nodeId && serverDraft.nodes.some((node) => node.id === state.route.nodeId) ? state.route.nodeId : (serverDraft.nodes[0]?.id || null);
  state.selectedNodeIds = new Set(state.selectedNodeId ? [state.selectedNodeId] : []);
  await loadDraftDetails(state.draft);
  state.dirty = false;
  state.conflict = null;
  state.autosave.blocked = false;
  state.autosave.pending = false;
  state.savedSnapshot = draftCoreString(state.draft);
  state.versionPrompt = null;
  syncRouteSelection();
  render();
  runDiagnostics();
}
async function saveDraft({ manual = true, auto = false } = {}) {
  if (!state.draft || state.saving) return false;
  if (!state.draft.name || !state.draft.name.trim()) {
    if (manual) setBanner({ tone: "error", text: "草稿名称不能为空。对象：草稿名称字段；影响：保存未执行；下一步：填写 1 至 120 个字符的名称后再保存。" });
    return false;
  }
  if (!validPolicy()) return false;
  if (manual && state.autosave.timer) { clearTimeout(state.autosave.timer); state.autosave.timer = null; }
  const draft = state.draft;
  const revision = state.editRevision;
  state.saving = true;
  state.autosave.pending = false;
  updateSaveState();
  updateCanvasToolbar();
  try {
    const payload = { scheduling: draft.scheduling, name: draft.name, nodes: draft.nodes, edges: draft.edges || [], expectedRevision: draft.revision };
    const response = await api.updateDraft(draft.id, payload);
    if (draft !== state.draft) return false;
    draft.revision = response.result.revision;
    state.dirty = revision !== state.editRevision;
    state.savedSnapshot = draftCoreString(draft);
    state.autosave.offline = false;
    state.autosave.lastError = null;
    state.conflict = null;
    state.autosave.blocked = false;
    setBanner(null);
    await refreshDrafts();
    if (!state.dirty) {
      if (state.autosave.localTimer) { clearTimeout(state.autosave.localTimer); state.autosave.localTimer = null; }
      clearLocalBackup(draft.id);
      state.autosave.pending = false;
    } else {
      scheduleAutosave(700);
    }
    updateSaveState();
    if (manual && !state.dirty) setToast("草稿已保存", "ok");
    return true;
  } catch (error) {
    if (error.code === "draft_conflict") {
      state.autosave.pending = false;
      state.autosave.blocked = true;
      state.saving = false;
      updateSaveState();
      await handleDraftConflict();
    } else if (error.status === 0 || error.code === "studio_unreachable" || error.retryable) {
      state.autosave.pending = false;
      state.autosave.offline = true;
      state.autosave.lastError = error.code || "studio_unreachable";
      state.saving = false;
      writeLocalBackup();
      updateSaveState();
      if (manual) {
        setBanner({ tone: "error", text: errorBannerText(error, {
          object: "当前草稿",
          impact: "保存未完成；修改已写入本机暂存，不会丢失，服务器保持上一次修订。",
          next: "恢复网络后自动重试，或点击“保存草稿”重试；如本机暂存恢复失败请先复制修改内容。",
        }) });
      }
      scheduleAutosaveRetry();
      return false;
    } else {
      state.autosave.pending = false;
      const impact = "保存未完成，当前修改仍在页面中但尚未写入服务端。";
      const next = "确认登录状态、修订号与网络后再次保存。";
      if (manual) setBanner({ tone: "error", text: errorBannerText(error, { object: "当前草稿", impact, next }) });
    }
    return false;
  } finally {
    state.saving = false;
    updateSaveState();
    updateCanvasToolbar();
  }
}
async function maybeOfferRecovery() {
  if (!state.draft || !canWrite()) return;
  const draft = state.draft;
  const backup = readLocalBackup(draft.id);
  if (!backup) return;
  const key = `${draft.id}:${backup.savedAtMs}:${draft.revision}`;
  if (state.recoveryChecked === key || state.recovery) return;
  state.recoveryChecked = key;
  const serverCore = draftCoreString({ name: draft.name || "", nodes: draft.nodes || [], edges: draft.edges || [], scheduling: draft.scheduling });
  const backupCore = draftCoreString(backup.draft);
  if (serverCore === backupCore) { clearLocalBackup(draft.id); return; }
  const local = { name: backup.draft.name || "", nodes: backup.draft.nodes || [], edges: backup.draft.edges || [], scheduling: backup.draft.scheduling, baseRevision: backup.baseRevision };
  const server = { name: draft.name || "", nodes: draft.nodes || [], edges: draft.edges || [], scheduling: draft.scheduling, revision: draft.revision, updatedAtMs: draft.updatedAtMs };
  const items = draftDiff(local, server);
  const sameBase = Number(backup.baseRevision) === Number(draft.revision);
  state.recovery = { backup, sameBase, key };
  const actions = [
    { label: "稍后决定", value: "later", className: "btn ghost", testId: "recovery-later", initial: true },
    { label: "丢弃本机暂存", value: "discard", className: "btn", testId: "recovery-discard" },
  ];
  if (sameBase) actions.push({ label: "恢复本机修改", value: "restore", className: "btn primary", testId: "recovery-restore" });
  else actions.push({ label: "加载服务器版本", value: "load-server", className: "btn", testId: "recovery-load-server" }, { label: "另存为副本", value: "save-copy", className: "btn primary", testId: "recovery-save-copy" });
  const choice = await openModal({
    title: sameBase ? "发现本机未同步的修改" : "本机暂存与服务器版本不一致",
    description: sameBase
      ? `上次保存未完成时在本机暂存了修改（${formatTime(backup.savedAtMs)}，基于修订 ${backup.baseRevision}）。服务器仍是修订 ${draft.revision}；可恢复本机修改并同步。`
      : `本机暂存基于修订 ${backup.baseRevision}（${formatTime(backup.savedAtMs)}），服务器已更新到修订 ${draft.revision}。为避免覆盖他人编辑，只提供另存副本或加载服务器版本。`,
    testId: "recovery-dialog",
    className: "conflict-dialog",
    body: renderConflictBody(local, server, items, { recovery: { savedAtMs: backup.savedAtMs } }),
    actions,
  });
  state.recovery = null;
  if (!state.draft || state.draft.id !== draft.id) return;
  if (choice === "discard") {
    clearLocalBackup(draft.id);
    setToast("已丢弃本机暂存", "");
  } else if (choice === "load-server") {
    clearLocalBackup(draft.id);
    setToast(`已加载服务器修订 ${draft.revision}`, "ok");
  } else if (choice === "restore") {
    state.draft.name = backup.draft.name || state.draft.name;
    state.draft.nodes = cloneJson(backup.draft.nodes || []);
    state.draft.edges = cloneJson(backup.draft.edges || []);
    state.draft.scheduling = cloneJson(backup.draft.scheduling || state.draft.scheduling);
    state.history = { undo: [], redo: [], lastKey: null, lastAt: 0 };
    state.samples.clear();
    state.validations.clear();
    clearAllPreviews();
    state.selectedNodeId = state.draft.nodes[0]?.id || null;
    state.selectedNodeIds = new Set(state.selectedNodeId ? [state.selectedNodeId] : []);
    state.selectedEdgeKey = null;
    syncRouteSelection();
    state.dirty = true;
    state.editRevision++;
    state.autosave.blocked = false;
    state.autosave.offline = false;
    state.conflict = null;
    state.savedSnapshot = serverCore;
    markDirty({ diagnostics: false });
    render();
    runDiagnostics();
    setToast("已恢复本机修改，正在同步到服务器…", "ok");
    await saveDraft({ manual: false, auto: true });
  } else if (choice === "save-copy") {
    try {
      const copy = await createDraftCopyFromLocal(local);
      clearLocalBackup(draft.id);
      state.dirty = false;
      state.allowNavigation = true;
      location.hash = routeHash("builder", { draftId: copy.id, nodeId: copy.nodes?.[0]?.id });
      setToast(`已把本机暂存另存为副本「${copy.name}」；服务器原草稿保持修订 ${draft.revision}`, "ok");
    } catch (error) {
      setBanner({ tone: "error", text: errorBannerText(error, { object: "本机暂存副本", impact: "副本未创建；本机暂存仍保留。", next: "确认网络与写入权限后重试。" }) });
    }
  } else {
    setToast("已保留本机暂存与当前页面内容；下次打开或恢复网络后可继续处理", "");
  }
}

/* ---------------------- T07 diagnostics, preview, publish ---------------------- */

function pluginSuggestionText(code) {
  return {
    plugin_not_found: "安装并启用该插件版本后刷新目录，或把节点切换到已安装版本；草稿保留原版本与配置。",
    plugin_disabled: "由管理员启用该版本或切换到已启用版本；停用版本不会被预览、调度或发布。",
    missing_input: "从数据源或上游处理节点连一条输入到该节点的输入端口，或删除该节点。",
    too_many_inputs: "该节点只接受 1 路输入：删除多余连线或拆分为多个节点。",
    cycle_detected: "删除回路中的一条连线，使流程成为有向无环图后再预览或发布。",
    invalid_edge: "删除该连线；数据源只能作为起点，写入目标只能作为终点。",
    unknown_node: "重新连接该端口到草稿中存在的节点；旧连线不会被静默丢弃。",
    duplicate_edge: "删除重复的同一对节点连线。",
  }[code] || "按错误路径修正配置或连线后重新校验；草稿不会被自动改写。";
}
function findClientCycle(nodes, edges) {
  const adjacency = new Map(nodes.map((node) => [node.id, []]));
  for (const edge of edges) {
    if (edge.from === edge.to || !adjacency.has(edge.from) || !adjacency.has(edge.to)) continue;
    adjacency.get(edge.from).push(edge.to);
  }
  const marks = new Map();
  const stack = [];
  const onStack = new Set();
  let found = null;
  const visit = (id) => {
    marks.set(id, 1);
    stack.push(id);
    onStack.add(id);
    for (const next of adjacency.get(id) || []) {
      if (marks.get(next) === undefined) {
        if (visit(next)) return true;
      } else if (onStack.has(next)) {
        found = stack.slice(stack.indexOf(next));
        return true;
      }
    }
    stack.pop();
    onStack.delete(id);
    marks.set(id, 2);
    return false;
  };
  for (const node of nodes) if (marks.get(node.id) === undefined && visit(node.id)) break;
  return found;
}
function computeClientDiagnostics() {
  if (!state.draft) return [];
  const nodes = state.draft.nodes || [], edges = state.draft.edges || [];
  const issues = [];
  const byId = new Map(nodes.map((node, index) => [node.id, { node, index }]));
  for (const [index, node] of nodes.entries()) {
    const meta = nodeSummaryFor(node) || state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`);
    if (!meta) issues.push({ severity: "error", code: "plugin_not_found", path: `/nodes/${index}/plugin`, message: `插件 ${node.plugin.id}@${node.plugin.version} 未安装或目录尚未刷新`, suggestion: pluginSuggestionText("plugin_not_found"), nodeId: node.id, nodeIndex: index, port: "plugin" });
  }
  const incoming = new Map(nodes.map((node) => [node.id, 0]));
  const seen = new Set();
  for (const [index, edge] of edges.entries()) {
    const fromEntry = byId.get(edge.from), toEntry = byId.get(edge.to);
    if (!fromEntry || !toEntry) {
      issues.push({ severity: "error", code: "unknown_node", path: `/edges/${index}/${fromEntry ? "to" : "from"}`, message: `连线端点不在当前草稿中：${edge.from} 到 ${edge.to}`, suggestion: pluginSuggestionText("unknown_node"), edgeIndex: index, edge: { from: edge.from, to: edge.to }, port: "edge" });
      continue;
    }
    if (edge.from === edge.to) {
      issues.push({ severity: "error", code: "cycle_detected", path: `/edges/${index}`, message: `节点 ${edge.from} 不能连接到自身`, suggestion: "删除这条自环连线；节点不能既是自己的上游又是下游。", nodeId: edge.from, edgeIndex: index, edge: { from: edge.from, to: edge.to }, port: "edge", cycle: [edge.from] });
      continue;
    }
    const key = `${edge.from}->${edge.to}`;
    if (seen.has(key)) {
      issues.push({ severity: "error", code: "duplicate_edge", path: `/edges/${index}`, message: `连线 ${edge.from} 到 ${edge.to} 被重复声明`, suggestion: pluginSuggestionText("duplicate_edge"), edgeIndex: index, edge: { from: edge.from, to: edge.to }, port: "edge" });
      continue;
    }
    seen.add(key);
    incoming.set(edge.to, (incoming.get(edge.to) || 0) + 1);
    const fromType = nodePluginType(fromEntry.node), toType = nodePluginType(toEntry.node);
    if (fromType === "sink") issues.push({ severity: "error", code: "invalid_edge", path: `/edges/${index}/from`, message: `写入目标 ${edge.from} 没有输出流，不能作为连线起点`, suggestion: pluginSuggestionText("invalid_edge"), nodeId: edge.from, edgeIndex: index, edge: { from: edge.from, to: edge.to }, port: "out" });
    if (toType === "source") issues.push({ severity: "error", code: "invalid_edge", path: `/edges/${index}/to`, message: `数据源 ${edge.to} 不接受输入，不能作为连线终点`, suggestion: pluginSuggestionText("invalid_edge"), nodeId: edge.to, edgeIndex: index, edge: { from: edge.from, to: edge.to }, port: "in" });
  }
  for (const [index, node] of nodes.entries()) {
    const type = nodePluginType(node);
    if (!type || type === "source") continue;
    const count = incoming.get(node.id) || 0;
    if (count === 0) issues.push({ severity: "error", code: "missing_input", path: `/nodes/${index}`, message: `节点 ${node.id}（${nodeDisplayName(node)}）需要 1 路输入，但当前没有上游连线（悬空输入）`, suggestion: pluginSuggestionText("missing_input"), nodeId: node.id, nodeIndex: index, port: "in" });
    else if (count > 1) issues.push({ severity: "error", code: "too_many_inputs", path: `/nodes/${index}`, message: `节点 ${node.id} 只接受 1 路输入，当前有 ${count} 条上游连线`, suggestion: pluginSuggestionText("too_many_inputs"), nodeId: node.id, nodeIndex: index, port: "in" });
  }
  const cycle = findClientCycle(nodes, edges);
  if (cycle) issues.push({ severity: "error", code: "cycle_detected", path: "/edges", message: `逻辑图存在环路：${cycle.join(" → ")} → ${cycle[0]}`, suggestion: `删除回路中的一条连线（例如 ${cycle[cycle.length - 1]} → ${cycle[0]}）使流程成为有向无环图。`, nodeId: cycle[0], port: "edge", cycle });
  return issues;
}
function diagnosticsPayload() {
  return {
    taskId: state.draft.id,
    name: (state.draft.name || "").trim() || "未命名草稿",
    nodes: state.draft.nodes,
    edges: state.draft.edges || [],
    scheduling: state.draft.scheduling,
  };
}
function previewBlockingIssues() {
  return (state.diagnostics.issues || []).filter((issue) => {
    if (issue.code === "unsupported_plugin_kind") return false;
    const node = issue.nodeId ? nodeById(issue.nodeId) : null;
    if (node && nodePluginType(node) === "sink" && ["missing_input", "too_many_inputs"].includes(issue.code)) return false;
    return true;
  });
}
function scheduleDiagnostics() {
  if (!state.draft || state.route.view !== "builder") return;
  if (state.diagnostics.timer) clearTimeout(state.diagnostics.timer);
  state.diagnostics.timer = setTimeout(() => {
    state.diagnostics.timer = null;
    runDiagnostics();
  }, DIAGNOSE_DELAY_MS);
}
async function runDiagnosticsNow() {
  if (state.diagnostics.timer) { clearTimeout(state.diagnostics.timer); state.diagnostics.timer = null; }
  return runDiagnostics();
}
async function runDiagnostics() {
  if (!state.draft || state.route.view !== "builder") return state.diagnostics;
  const draftId = state.draft.id;
  const token = ++state.diagnostics.token;
  if (!canWrite()) {
    const issues = computeClientDiagnostics();
    state.diagnostics = {
      status: "readonly",
      issues,
      summary: { nodes: state.draft.nodes.length, edges: (state.draft.edges || []).length, errors: issues.length, warnings: 0 },
      plan: null,
      error: null,
      token,
      timer: null,
    };
    updateDiagnosticsDom();
    updateCanvasErrorMarks();
    return state.diagnostics;
  }
  if (!state.diagnostics.issues.length) state.diagnostics.status = "checking";
  updateDiagnosticsDom();
  try {
    const response = await api.diagnose(diagnosticsPayload());
    if (token !== state.diagnostics.token || !state.draft || state.draft.id !== draftId) return state.diagnostics;
    const result = response.result || {};
    const issues = Array.isArray(result.issues) ? result.issues : [];
    state.diagnostics = {
      status: result.valid ? "ok" : "issues",
      issues,
      summary: result.summary || { nodes: state.draft.nodes.length, edges: (state.draft.edges || []).length, errors: issues.length, warnings: 0 },
      plan: result.plan || null,
      error: null,
      token,
      timer: null,
    };
  } catch (error) {
    if (token !== state.diagnostics.token) return state.diagnostics;
    if (error.code === "permission_denied") {
      const issues = computeClientDiagnostics();
      state.diagnostics = {
        status: "readonly",
        issues,
        summary: { nodes: state.draft.nodes.length, edges: (state.draft.edges || []).length, errors: issues.length, warnings: 0 },
        plan: null,
        error: null,
        token,
        timer: null,
      };
    } else {
      state.diagnostics = {
        status: "error",
        issues: [],
        summary: null,
        plan: null,
        error: { code: error.code || "diagnose_failed", message: error.message || error.code || "诊断请求失败" },
        token,
        timer: null,
      };
    }
  }
  if (state.route.view === "builder" && state.draft?.id === draftId && token === state.diagnostics.token) {
    updateDiagnosticsDom();
    updateCanvasErrorMarks();
    updateCanvasToolbar();
  }
  return state.diagnostics;
}
function diagnosticsSummaryInfo() {
  const d = state.diagnostics;
  if (d.status === "checking") return { tone: "info", text: "正在诊断…" };
  if (d.status === "ok") return { tone: "ok", text: "未发现阻断问题，可发布" };
  if (d.status === "issues") return { tone: "danger", text: `${d.issues.length} 个阻断问题` };
  if (d.status === "readonly") return { tone: d.issues.length ? "warn" : "muted", text: d.issues.length ? `只读本地检查：${d.issues.length} 个问题` : "只读本地检查通过（未服务端校验）" };
  if (d.status === "error") return { tone: "danger", text: "诊断失败" };
  return { tone: "muted", text: "等待诊断" };
}
function diagnosticsIssueNodes() {
  const d = state.diagnostics;
  const nodes = [];
  if (d.status === "checking") nodes.push(h("div", { class: "row small muted", "data-testid": "diagnostics-checking" }, h("span", { class: "spin", "aria-hidden": "true" }), "正在检查环路、悬空输入、插件、连线方向、字段与发布前提…"));
  if (d.status === "error") {
    nodes.push(errorNotice(d.error || { code: "diagnose_failed" }, {
      title: "图诊断失败",
      testId: "diagnostics-error",
      object: `草稿 ${state.draft?.id || "—"}`,
      impact: "未获得完整诊断结果；预览与发布前会再次校验，不会静默发布或截断草稿。",
      next: "确认登录状态与 Coordinator 可用后点击重试；已保存草稿不受影响。",
      retry: () => runDiagnosticsNow(),
    }));
  }
  if (d.status === "readonly") {
    nodes.push(h("div", { class: "small muted", "data-testid": "diagnostics-readonly", text: "当前身份只读：仅执行本地结构检查，未发起服务端诊断请求，不写入草稿；完整服务端诊断、预览与发布以可写身份运行。" }));
  }
  const issues = d.issues || [];
  if (!issues.length && d.status === "ok") {
    nodes.push(h("div", { class: "notice ok", "data-testid": "diagnostics-clean" }, icon("check", 18), h("div", { class: "grow" }, h("strong", { text: "未发现阻断问题" }), h("div", { class: "small", text: "环路、悬空输入、缺插件、连线方向、字段与发布前提均已通过服务端诊断（与校验/发布同一编译器）。" }))));
  }
  if (issues.length) {
    nodes.push(h("p", { class: "small muted", text: `共 ${issues.length} 个阻断问题；预览与发布前需修复。点击“定位”会选中对应节点/字段或连线。` }));
    const portLabels = { in: "输入端口", out: "输出端口", config: "配置字段", plugin: "插件引用", operator: "算子", node: "节点", edge: "连线", scheduling: "运行设置" };
    const list = h("div", { class: "diag-list", "data-testid": "diagnostics-list" });
    issues.forEach((issue, index) => {
      const node = issue.nodeId ? nodeById(issue.nodeId) : null;
      const bits = [];
      if (node) bits.push(`节点 ${nodeLabelText(node)}（${node.id}）`);
      else if (issue.nodeId) bits.push(`节点 ${issue.nodeId}`);
      if (issue.edge) bits.push(`连线 ${issue.edge.from} 到 ${issue.edge.to}`);
      if (issue.port) bits.push(portLabels[issue.port] || issue.port);
      if (issue.field) bits.push(`字段 ${issue.field}`);
      if (Array.isArray(issue.cycle) && issue.cycle.length) bits.push(`环路 ${issue.cycle.join(" → ")} → ${issue.cycle[0]}`);
      list.append(h("article", {
        class: "diag-issue", "data-testid": `diagnostic-issue-${index}`, "data-code": issue.code,
        "data-node-id": issue.nodeId || "", "data-path": issue.path || "", "data-edge-index": issue.edgeIndex ?? "",
      },
        h("div", { class: "diag-head" },
          h("span", { class: "badge danger", text: issue.code }),
          h("code", { class: "mono", text: issue.path || "/" }),
          h("span", { class: "small muted", text: bits.join(" · ") }),
          h("button", { class: "btn small", type: "button", "data-testid": `diagnostic-locate-${index}`, onClick: () => focusDiagnosticIssue(issue) }, icon("locate", 14), "定位")),
        h("div", { class: "diag-message", text: issue.message || "" }),
        h("div", { class: "small muted", text: `修复建议：${issue.suggestion || "—"}` })));
    });
    nodes.push(list);
  }
  return nodes;
}
function fieldKeyForError(node, path) {
  if (!node || !path) return null;
  const configMatch = /^\/config\/([^/]+)/.exec(path);
  if (configMatch) return decodePointer(configMatch[1]);
  const detail = state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`);
  const recordMatch = /^\/input\/records\/\d+\/([^/]+)/.exec(path);
  if (recordMatch) {
    const column = decodePointer(recordMatch[1]);
    const field = (detail?.form?.fields || []).find((item) => item.component === "column-select" && node.config?.[item.key] === column);
    if (field) return field.key;
  }
  return null;
}
function focusDiagnosticIssue(issue) {
  if (!state.draft || !issue) return;
  let nodeId = issue.nodeId || null;
  let edge = issue.edge ? edgeKey(issue.edge) : null;
  if (!nodeId && issue.edgeIndex != null && state.draft.edges[issue.edgeIndex]) {
    const item = state.draft.edges[issue.edgeIndex];
    nodeId = item.from;
    edge = edgeKey(item);
  }
  if (issue.code === "cycle_detected" && Array.isArray(issue.cycle) && issue.cycle.length) {
    nodeId = issue.cycle[0];
    edge = edgeKey({ from: issue.cycle[issue.cycle.length - 1], to: issue.cycle[0] });
  }
  if (nodeId && nodeById(nodeId)) {
    state.selectedNodeIds = new Set([nodeId]);
    state.selectedNodeId = nodeId;
    state.selectedEdgeKey = edge && (state.draft.edges || []).some((item) => edgeKey(item) === edge) ? edge : null;
    syncRouteSelection();
    render();
    const field = issue.field || fieldKeyForError(nodeById(nodeId), issue.path);
    queueMicrotask(() => {
      locateNodeOnCanvas(nodeId);
      const nodeEl = document.querySelector(`[data-canvas-node="${CSS.escape(nodeId)}"]`);
      nodeEl?.scrollIntoView({ block: "nearest", behavior: prefersReducedMotion() ? "auto" : "smooth" });
      if (field) {
        const target = viewEl.querySelector(`.field[data-field="${CSS.escape(field)}"] :is(input, select, textarea)`);
        if (target) { target.scrollIntoView({ block: "center", behavior: prefersReducedMotion() ? "auto" : "smooth" }); target.focus({ preventScroll: true }); return; }
      }
      nodeEl?.focus({ preventScroll: true });
    });
    return;
  }
  if (issue.path?.startsWith("/scheduling") || issue.port === "scheduling") {
    const details = viewEl.querySelector(".card.settings");
    if (details) {
      details.open = true;
      details.scrollIntoView({ block: "center", behavior: prefersReducedMotion() ? "auto" : "smooth" });
      details.querySelector("input, select, button")?.focus({ preventScroll: true });
    }
    return;
  }
  setToast("该问题没有可定位的节点或字段；请查看消息与路径后修复", "");
}
function focusPathIssue(path) {
  if (!path || !state.draft) return;
  const nodeMatch = /^\/nodes\/(\d+)/.exec(path);
  const edgeMatch = /^\/edges\/(\d+)/.exec(path);
  if (nodeMatch) {
    const node = state.draft.nodes[Number(nodeMatch[1])];
    if (node) { focusDiagnosticIssue({ nodeId: node.id, field: fieldKeyForError(node, path), path, code: "validation" }); return; }
  }
  if (edgeMatch) {
    const edge = state.draft.edges[Number(edgeMatch[1])];
    if (edge) {
      state.selectedNodeIds = new Set([edge.from]);
      state.selectedNodeId = edge.from;
      state.selectedEdgeKey = edgeKey(edge);
      syncRouteSelection();
      render();
      return;
    }
  }
  if (path.startsWith("/scheduling")) focusDiagnosticIssue({ path, port: "scheduling", code: "scheduling" });
}
function updateCanvasErrorMarks() {
  if (!state.draft) return;
  document.querySelectorAll("[data-canvas-node]").forEach((el) => {
    const id = el.dataset.nodeId;
    const node = nodeById(id);
    if (!node) return;
    const count = nodeIssueCount(id);
    el.classList.toggle("has-error", count > 0);
    el.setAttribute("aria-label", canvasNodeAria(node));
    const badge = el.querySelector("[data-node-issue]");
    if (badge) { badge.hidden = count === 0; badge.textContent = `问题 ${count}`; }
  });
  document.querySelectorAll('[data-testid="node-strip"] .node-pill').forEach((el) => {
    el.classList.toggle("has-error", nodeIssueCount(el.dataset.nodeId) > 0);
  });
  renderCanvasEdges();
  applyConnectHighlights();
}
function publishFooterNodes() {
  const ps = state.publishState;
  const nodes = [];
  if (ps.status === "published" && ps.plan) {
    const plan = ps.plan;
    nodes.push(h("div", { class: "notice ok", "data-testid": "publish-result", role: "status" }, icon("check", 18),
      h("div", { class: "grow" },
        h("strong", { text: plan.created === false ? `已幂等返回 ${plan.planId}` : `已发布 ${plan.planId}` }),
        h("div", { class: "small", text: `版本 ${plan.version} · ${plan.nodes?.length ?? plan.nodeCount ?? "—"} 个节点 · 摘要 ${plan.digest || "—"} · ${plan.created === false ? "语义与最新版本一致，未创建新版本" : "新建不可变版本；未启动作业、未写入目标"}` }))));
  }
  if (ps.status === "blocked" && ps.error) {
    nodes.push(h("div", { class: "notice error", "data-testid": "publish-result", role: "alert" }, icon("warning", 18),
      h("div", { class: "grow" }, h("strong", { text: "发布已阻断，尚未创建任务版本" }), h("div", { class: "small", text: ps.error.message || "存在阻断问题，请先修复诊断问题。" }))));
  }
  if (ps.status === "error" && ps.error) {
    nodes.push(errorNotice(ps.error, {
      title: "发布未完成",
      testId: "publish-error",
      object: `草稿 ${state.draft?.id || "—"}`,
      impact: "未创建或返回任务版本；草稿保持不变，已发布版本不受影响。",
      next: "按错误码与路径修正后重新发布；发布结果未知时先刷新已发布版本核对。",
    }));
  }
  nodes.push(h("h3", { class: "section-title", text: "已发布任务版本" }));
  if (ps.planListLoading) nodes.push(h("div", { class: "small muted", text: "正在读取已发布版本…" }));
  else if (ps.planListError) {
    nodes.push(h("div", { class: "notice warn", "data-testid": "published-plans-error" }, icon("warning", 18),
      h("div", { class: "grow" }, h("strong", { text: "读取已发布版本失败" }), h("div", { class: "small", text: `${ps.planListError.code || "error"}：${ps.planListError.message || "请求失败"}` }),
        h("button", { class: "btn small", type: "button", onClick: () => refreshPublishedPlans() }, icon("refresh", 14), "重试"))));
  } else if (!(ps.planList || []).length) {
    nodes.push(h("div", { class: "small muted", "data-testid": "published-plans-empty", text: "尚未发布任务版本。发布只创建不可变版本，不启动任务；草稿后续修改不会改变已发布版本。" }));
  } else {
    nodes.push(h("div", { class: "published-plans", "data-testid": "published-plans" },
      ...ps.planList.map((plan) => h("div", { class: "published-plan", "data-testid": `published-plan-${plan.taskId}@${plan.version}` },
        h("div", { class: "row" }, h("strong", { class: "mono", text: plan.planId || `${plan.taskId}@${plan.version}` }), h("span", { class: "badge", text: `v${plan.version}` }), h("span", { class: "small muted", text: `${plan.nodeCount} 个节点 · ${formatTime(plan.publishedAtMs)}` })),
        h("div", { class: "small mono muted", text: `摘要 ${plan.digest || "—"}` })))));
  }
  return nodes;
}
function updatePublishFooterDom() {
  const host = document.getElementById("publish-footer");
  if (host) host.replaceChildren(...publishFooterNodes());
  updatePublishButtons();
}
function renderDiagnosticsCard() {
  const info = diagnosticsSummaryInfo();
  return h("section", { class: "card card-pad diagnostics-card", "data-testid": "diagnostics-card", "aria-label": "图诊断与发布前提" },
    h("div", { class: "row between" },
      h("div", { class: "row" }, h("h2", { text: "图诊断与发布前提" }), h("span", { class: `badge ${info.tone}`, "data-testid": "diagnostics-summary", role: "status", text: info.text })),
      h("button", { class: "btn small", type: "button", "data-testid": "diagnostics-refresh", disabled: state.diagnostics.status === "checking", onClick: () => runDiagnosticsNow() }, icon("refresh", 14), "重新诊断")),
    h("div", { id: "diagnostics-issues", "data-testid": "diagnostics-issues" }, ...diagnosticsIssueNodes()),
    h("div", { id: "publish-footer", "data-testid": "publish-footer" }, ...publishFooterNodes()));
}
function updateDiagnosticsDom() {
  if (state.route.view !== "builder" || !state.draft) return;
  const card = document.querySelector('[data-testid="diagnostics-card"]');
  if (!card) return;
  const focusedTestId = card.contains(document.activeElement) ? document.activeElement?.dataset?.testid || null : null;
  const summary = card.querySelector('[data-testid="diagnostics-summary"]');
  const info = diagnosticsSummaryInfo();
  if (summary) { summary.className = `badge ${info.tone}`; summary.textContent = info.text; }
  const host = card.querySelector("#diagnostics-issues");
  if (host) host.replaceChildren(...diagnosticsIssueNodes());
  const refresh = card.querySelector('[data-testid="diagnostics-refresh"]');
  if (refresh) refresh.disabled = state.diagnostics.status === "checking";
  updatePublishFooterDom();
  if (focusedTestId) card.querySelector(`[data-testid="${CSS.escape(focusedTestId)}"]`)?.focus({ preventScroll: true });
}
async function refreshPublishedPlans() {
  if (!state.draft) return;
  const draftId = state.draft.id;
  state.publishState.planListLoading = true;
  updatePublishFooterDom();
  try {
    const response = await api.plans(draftId);
    if (!state.draft || state.draft.id !== draftId) return;
    state.publishState.planList = response.result.items || [];
    state.publishState.planListError = null;
  } catch (error) {
    if (!state.draft || state.draft.id !== draftId) return;
    state.publishState.planList = [];
    state.publishState.planListError = { code: error.code || "request_failed", message: error.message || "请求失败" };
  } finally {
    if (state.draft?.id === draftId) {
      state.publishState.planListLoading = false;
      updatePublishFooterDom();
    }
  }
}
function updatePublishButtons() {
  const button = document.querySelector('[data-testid="publish-plan-button"]');
  if (!button) return;
  const ps = state.publishState;
  const busy = ps.status === "checking" || ps.status === "publishing";
  let disabled = false;
  let title = "校验草稿并发布不可变任务版本；不启动作业、不写目标";
  if (!state.draft) disabled = true;
  else if (!canWrite()) { disabled = true; title = "当前身份只读，不能发布"; }
  else if (!permitted("plans.publish")) { disabled = true; title = "发布计划需要管理员（plans.publish）；设计者可保存、诊断与预览"; }
  else if (ps.status === "publishing") { disabled = true; title = "正在发布…"; }
  else if (ps.status === "checking") { title = "正在校验可发布性…"; }
  button.disabled = disabled;
  const label = document.getElementById("publish-plan-label");
  if (label) label.textContent = ps.status === "publishing" ? "发布中…" : ps.status === "checking" ? "校验中…" : "发布计划";
  button.title = title;
  button.setAttribute("aria-label", title);
  button.setAttribute("aria-busy", String(busy));
}
function buildPublishConfirmBody(plan) {
  const nodes = Array.isArray(plan.nodes) ? plan.nodes : [];
  const kv = (key, value) => [h("dt", { text: key }), h("dd", { text: value })];
  return h("div", { class: "publish-preflight", "data-testid": "publish-preflight" },
    h("dl", { class: "kv" },
      ...kv("任务 ID", plan.taskId || "—"),
      ...kv("名称", plan.name || "—"),
      ...kv("节点 / 连线", `${nodes.length} / ${(plan.edges || []).length}`),
      ...kv("规范化摘要", plan.digest || "—"),
      ...kv("状态身份", plan.stateIdentity || "—")),
    h("div", { class: "small muted", text: "固定插件版本与产物摘要（发布后不随草稿或插件目录升级改变）：" }),
    h("ul", { class: "publish-pins" }, ...nodes.map((node) => h("li", {},
      h("strong", { text: node.id }), " · ",
      node.plugin ? `${node.plugin.id}@${node.plugin.version} · ${shortId(node.plugin.digest, 16)}` : `内置算子 ${node.operator?.id}@${node.operator?.version}`,
      " · ", h("span", { class: "muted", text: `${node.kind} · 接受 ${(node.accepts || []).join("/") || "无"} → 产出 ${node.produces || "无"}` })))),
    h("div", { class: "notice warn", "data-testid": "publish-impact" }, icon("warning", 18),
      h("div", { class: "grow" },
        h("strong", { text: "发布影响与前提" }),
        h("div", { class: "small", text: "发布只创建不可变任务版本：不启动任何任务或作业，不执行插件，不写目标。后续修改或保存草稿不会改变已发布版本；语义未变化时再次发布幂等返回最新版本。若与最新版本语义不同，将创建下一个版本。" }))));
}
async function handlePublishClick() {
  if (!state.draft || ["checking", "publishing"].includes(state.publishState.status)) return;
  if (!permitted("plans.publish")) { setToast("发布计划需要管理员权限（plans.publish）", "error"); return; }
  if (state.conflict) { await handleDraftConflict(); return; }
  if (state.dirty) {
    const saved = await saveDraft({ manual: true });
    if (!saved) return;
  }
  state.publishState = { ...state.publishState, status: "checking", error: null, plan: null };
  updatePublishButtons();
  updatePublishFooterDom();
  try {
    const diag = await runDiagnosticsNow();
    if (diag.status === "error") throw new ApiError(diag.error || { code: "diagnose_failed", message: "图诊断失败" });
    const blocking = diag.issues || [];
    if (blocking.length) {
      state.publishState.status = "blocked";
      state.publishState.error = { code: "diagnostics_blocked", message: `存在 ${blocking.length} 个阻断问题，未发布：${blocking[0].code}（${blocking[0].message || "见诊断"}）` };
      updatePublishButtons();
      updatePublishFooterDom();
      focusDiagnosticIssue(blocking[0]);
      setToast(`存在 ${blocking.length} 个阻断问题，尚未发布`, "error");
      return;
    }
    const validation = await api.validatePlan({ draftId: state.draft.id });
    const plan = validation.result || {};
    const confirmed = await openModal({
      title: "发布任务版本？",
      description: "校验通过。发布将创建不可变任务版本（与最新版本语义一致时幂等返回）；不启动作业、不写目标，也不会改变当前草稿。",
      testId: "publish-confirm-dialog",
      className: "publish-dialog",
      body: buildPublishConfirmBody(plan),
      actions: [
        { label: "取消", value: false, className: "btn ghost", testId: "publish-cancel", initial: true },
        { label: "确认发布", value: true, className: "btn primary", testId: "publish-confirm" },
      ],
    });
    if (confirmed !== true) {
      state.publishState.status = "idle";
      updatePublishButtons();
      updatePublishFooterDom();
      return;
    }
    state.publishState.status = "publishing";
    updatePublishButtons();
    updatePublishFooterDom();
    const response = await api.publishPlan({ draftId: state.draft.id, requestId: `studio-publish-${randomHex(12)}` });
    const published = response.result || {};
    state.publishState.status = "published";
    state.publishState.plan = published;
    state.publishState.error = null;
    setToast(published.created === false ? `已幂等返回 ${published.planId}（语义未变化）` : `已发布 ${published.planId}`, "ok");
    updatePublishButtons();
    updatePublishFooterDom();
    await refreshPublishedPlans();
  } catch (error) {
    if (error.code === "draft_conflict") {
      state.publishState.status = "idle";
      state.publishState.error = null;
      await handleDraftConflict();
    } else {
      state.publishState.status = "error";
      state.publishState.error = { code: error.code || "publish_failed", message: error.message || "发布失败", path: error.path, status: error.status, kind: error.kind, retryable: error.retryable };
      setToast(errorBannerText(error, { object: `草稿 ${state.draft?.id || "—"} 的发布`, impact: "未发布新版本，草稿保持不变。", next: "按错误路径修正阻断项后重新发布。" }), "error");
      if (error.path) focusPathIssue(error.path);
    }
    updatePublishButtons();
    updatePublishFooterDom();
  }
}

function topologicalOrder(nodes, edges) {
  const ids = new Set(nodes.map((node) => node.id));
  const indegree = new Map(nodes.map((node) => [node.id, 0]));
  const adjacency = new Map(nodes.map((node) => [node.id, []]));
  for (const edge of edges) {
    if (edge.from === edge.to || !ids.has(edge.from) || !ids.has(edge.to)) continue;
    adjacency.get(edge.from).push(edge.to);
    indegree.set(edge.to, (indegree.get(edge.to) || 0) + 1);
  }
  const queue = nodes.filter((node) => (indegree.get(node.id) || 0) === 0).map((node) => node.id);
  const order = [];
  while (queue.length) {
    const id = queue.shift();
    const node = nodes.find((item) => item.id === id);
    if (node) order.push(node);
    for (const next of adjacency.get(id) || []) {
      const value = (indegree.get(next) || 0) - 1;
      indegree.set(next, value);
      if (value === 0) queue.push(next);
    }
  }
  return order.length === nodes.length ? order : null;
}
function workflowStepFor(nodeId) {
  return (state.workflowPreview.steps || []).find((step) => step.nodeId === nodeId) || null;
}
function workflowRecordsTable(records, nodeId, limit = 10) {
  const shown = records.slice(0, limit);
  if (!shown.length) return h("div", { class: "empty-result", text: "本步骤返回 0 条记录。" });
  const columns = [];
  for (const record of shown) {
    if (record && typeof record === "object" && !Array.isArray(record)) {
      for (const key of Object.keys(record)) if (!columns.includes(key)) columns.push(key);
    }
  }
  if (!columns.length) return h("pre", { text: JSON.stringify(shown, null, 2) });
  const tbody = h("tbody");
  for (const record of shown) {
    tbody.append(h("tr", {}, ...columns.map((column) => {
      const value = record?.[column];
      return h("td", { class: value !== null && typeof value === "object" ? "mono" : "", text: displayText(value) });
    })));
  }
  return h("div", { class: "result-table-wrap" },
    h("table", { "data-testid": `workflow-step-table-${nodeId}` },
      h("thead", {}, h("tr", {}, ...columns.map((column) => h("th", { class: "mono", text: column })))),
      tbody),
    h("div", { class: "small muted", text: `显示 ${shown.length} 条${records.length > shown.length ? `，共 ${records.length} 条` : ""}。` }));
}
function workflowIoSummary(value) {
  if (value == null) return "—";
  if (Array.isArray(value.records)) return `${value.records.length} 条记录`;
  if (Array.isArray(value.schema)) return `${value.schema.length} 个字段（discover 模式，无记录）`;
  return shortText(value, 120);
}
function renderWorkflowStep(step, node) {
  const name = node ? nodeDisplayName(node) : step.nodeId;
  const statusLabels = { pending: "待执行", running: "执行中", completed: "已完成", skipped: "已跳过（目标零写入）", error: "失败", blocked: "已阻断", cancelled: "已取消" };
  const tones = { pending: "muted", running: "warn", completed: "ok", skipped: "muted", error: "danger", blocked: "danger", cancelled: "muted" };
  const article = h("article", { class: `workflow-step status-${step.status}`, "data-testid": `workflow-step-${step.nodeId}`, "data-status": step.status });
  article.append(h("div", { class: "workflow-step-head" },
    h("div", { class: "row" },
      h("span", { class: `badge ${tones[step.status] || "muted"}`, "data-testid": `workflow-step-status-${step.nodeId}`, text: statusLabels[step.status] || step.status }),
      h("strong", { text: `${step.index + 1} · ${name}` }),
      h("span", { class: "small muted", text: `${nodeTypeLabel(node || { plugin: { id: step.plugin } })} · ${step.plugin}` })),
    node ? h("button", { class: "btn small", type: "button", "data-testid": `workflow-step-edit-${step.nodeId}`, onClick: () => { selectNode(step.nodeId, { focus: true }); document.querySelector('[data-testid="node-panel"]')?.scrollIntoView({ block: "start", behavior: prefersReducedMotion() ? "auto" : "smooth" }); } }, icon("tune", 14), "编辑节点") : null));
  if (step.worker || step.jobId) {
    article.append(h("div", { class: "small muted", "data-testid": `workflow-step-worker-${step.nodeId}`, text: `${step.worker ? `Worker ${step.worker}` : "Worker 待分配"}${step.jobId ? ` · 预览作业 ${step.jobId}` : ""}${step.runId ? ` · 运行 ${step.runId}` : ""}` }));
  }
  if (step.input != null) {
    article.append(h("div", { class: "workflow-io", "data-testid": `workflow-step-input-${step.nodeId}` },
      h("h4", { text: "输入" }),
      h("div", { class: "small", text: workflowIoSummary(step.input) }),
      Array.isArray(step.input.records) && step.input.records.length
        ? h("details", {}, disclosureSummary({ text: `输入记录（${step.input.records.length} 条）` }), h("pre", { text: shortText(step.input.records, 4000) }))
        : h("details", {}, disclosureSummary({ text: "查看输入 JSON" }), h("pre", { text: shortText(step.input, 4000) }))));
  } else if (step.status === "pending") {
    article.append(h("div", { class: "small muted", "data-testid": `workflow-step-input-${step.nodeId}`, text: "输入：等待上游步骤完成" }));
  }
  if (step.status === "skipped") {
    article.append(h("div", { class: "notice", "data-testid": `workflow-step-output-${step.nodeId}` }, icon("shield", 18),
      h("div", { class: "grow" }, h("strong", { text: "写入目标未执行：目标端零写入" }), h("div", { class: "small", text: step.note || "预览不会实例化写入目标，也不会提交 apply/snapshot 作业；上游将写入的记录仅在本面板展示。" }))));
  } else if (step.status === "completed") {
    const output = step.output || {};
    article.append(h("div", { class: "workflow-io", "data-testid": `workflow-step-output-${step.nodeId}` },
      h("h4", { text: "输出" }),
      h("div", { class: "small", text: workflowIoSummary(output) }),
      Array.isArray(output.records) ? workflowRecordsTable(output.records, step.nodeId) : null,
      Array.isArray(output.schema) ? h("div", { class: "small muted", text: `字段：${output.schema.map((column) => `${column.name}:${column.type}`).join("、")}` }) : null,
      h("details", {}, disclosureSummary({ text: "查看输出 JSON" }), h("pre", { text: shortText(output, 4000) }))));
  } else if (step.status === "error" && step.error) {
    const error = step.error;
    article.append(h("div", { class: "workflow-step-error", "data-testid": `workflow-step-error-${step.nodeId}` },
      errorNotice(error, {
        title: "步骤预览失败",
        testId: `workflow-step-error-notice-${step.nodeId}`,
        object: `节点 ${name}（${step.nodeId}）· 预览作业 ${step.jobId || "—"}`,
        impact: "该步骤未产生输出，依赖它的下游步骤不会执行；预览不写入目标，已发布版本不受影响。",
        next: ERROR_GUIDANCE[error.code]?.fieldNext || ERROR_GUIDANCE[error.code]?.next || (error.path ? `按路径 ${error.path} 修正字段后重新预览。` : "修正配置或输入后重新预览。"),
      }),
      node ? h("button", { class: "btn small", type: "button", "data-testid": `workflow-step-locate-${step.nodeId}`, onClick: () => { selectNode(step.nodeId); const field = fieldKeyForError(node, error.path); queueMicrotask(() => { const target = field ? viewEl.querySelector(`.field[data-field="${CSS.escape(field)}"] :is(input, select, textarea)`) : null; if (target) { target.scrollIntoView({ block: "center" }); target.focus({ preventScroll: true }); } else { document.querySelector(`[data-canvas-node="${CSS.escape(step.nodeId)}"]`)?.scrollIntoView({ block: "nearest" }); } }); } }, icon("locate", 14), "定位字段") : null));
  } else if (step.status === "blocked" && step.error) {
    article.append(h("div", { class: "notice warn", "data-testid": `workflow-step-error-${step.nodeId}` }, icon("warning", 18),
      h("div", { class: "grow" }, h("strong", { text: step.error.code || "blocked" }), h("div", { class: "small", text: step.error.message || "上游步骤未成功完成，本步骤未执行。" }))));
  } else if (step.status === "running") {
    article.append(h("div", { class: "row small muted" }, h("span", { class: "spin", "aria-hidden": "true" }), "正在独立 Worker 上执行受限预览…"));
  } else if (step.status === "cancelled") {
    article.append(h("div", { class: "notice", text: step.note || "预览已取消，资源已释放。" }));
  }
  return article;
}
function renderWorkflowPreviewCard() {
  const wf = state.workflowPreview;
  const meta = {
    idle: ["", "尚未运行"], running: ["warn", "预览中"], completed: ["ok", "已完成"],
    failed: ["danger", "有步骤失败"], blocked: ["danger", "已阻断"], cancelled: ["muted", "已取消"],
  }[wf.status] || ["", wf.status];
  const running = wf.status === "running";
  const buttons = [];
  buttons.push(h("button", { class: "btn primary", type: "button", "data-testid": "workflow-preview-run", disabled: !canWrite() || running || !permitted("jobs.preview"), title: !canWrite() ? "当前身份只读" : !permitted("jobs.preview") ? "预览需要设计者或管理员权限（jobs.preview）" : "在独立 Worker 上逐个执行数据源与处理节点；写入目标跳过", onClick: startWorkflowPreview }, icon("play"), running ? "预览中…" : (wf.steps.length ? "重新预览流程" : "预览流程")));
  if (running) buttons.push(h("button", { class: "btn small danger", type: "button", "data-testid": "workflow-preview-cancel", onClick: cancelWorkflowPreview }, "取消预览"));
  const card = h("section", { class: "card card-pad workflow-preview", "data-testid": "workflow-preview-card", "aria-label": "流程预览" },
    h("div", { class: "row between" },
      h("div", { class: "row" }, h("h2", { text: "流程预览（逐步输入 / 输出）" }), meta[0] ? h("span", { class: `badge ${meta[0]}`, "data-testid": "workflow-preview-status", role: "status", text: meta[1] }) : h("span", { class: "badge muted", "data-testid": "workflow-preview-status", role: "status", text: meta[1] })),
      h("div", { class: "row" }, ...buttons)),
    h("p", { class: "small muted", text: "逐个节点提交受限预览作业到独立 Worker（jobs.preview）：数据源 read 返回的记录作为下游 transform 的输入；写入目标不实例化、不提交 apply/snapshot，目标端零写入。预览不改动草稿与已发布版本。" }));
  const discoverSources = (state.draft?.nodes || []).filter((node) => nodePluginType(node) === "source" && (state.samples.get(node.id)?.operation || "discover") !== "read");
  if (discoverSources.length && wf.status === "idle") {
    card.append(h("div", { class: "notice", "data-testid": "workflow-preview-discover-hint" }, icon("info", 18), h("div", { class: "grow" }, h("strong", { text: "数据源当前为 discover 模式" }), h("div", { class: "small", text: `链式预览需要记录：${discoverSources.map((node) => nodeDisplayName(node)).join("、")} 可在右侧“数据源操作”切换为 read。discover 只返回字段模式，下游会如实标为阻断。` }))));
  }
  if (wf.status === "blocked" && wf.error) {
    card.append(h("div", { class: "notice error", "data-testid": "workflow-preview-error", role: "alert" }, icon("warning", 18),
      h("div", { class: "grow" }, h("strong", { text: wf.error.message || "流程预览已阻断" }), h("div", { class: "small", text: `阻断问题：${(wf.error.issues || []).map((issue) => issue.code).join("、") || wf.error.code}` }))));
  } else if (wf.status === "failed" && wf.error) {
    card.append(h("div", { class: "notice error", "data-testid": "workflow-preview-error", role: "alert" }, icon("warning", 18), h("div", { class: "grow" }, h("strong", { text: wf.error.message || "流程预览未完成" }), h("div", { class: "small", text: wf.error.code || "" }))));
  }
  if (!wf.steps.length) {
    card.append(h("div", { class: "empty-result", "data-testid": "workflow-preview-empty" }, icon("play", 20), h("div", {}, h("strong", { text: wf.status === "blocked" ? "没有执行任何步骤" : "尚未运行流程预览" }), h("div", { class: "small muted", text: "运行后在此逐步查看每个节点的输入、输出、真实 Worker 与字段错误；写入目标会被明确跳过。" }))));
  } else {
    card.append(h("div", { class: "workflow-steps", "data-testid": "workflow-steps" }, ...wf.steps.map((step) => renderWorkflowStep(step, nodeById(step.nodeId)))));
  }
  return card;
}
function updateWorkflowPreviewDom() {
  const existing = document.querySelector('[data-testid="workflow-preview-card"]');
  if (!existing || !state.draft) return;
  existing.replaceWith(renderWorkflowPreviewCard());
}
function refreshCanvasWorkflowMarks() {
  if (!state.draft) return;
  const labels = { pending: "待预览", running: "预览中", completed: "已预览", skipped: "跳过", error: "失败", blocked: "阻断", cancelled: "取消" };
  const tones = { pending: "", running: "warn", completed: "ok", skipped: "muted", error: "danger", blocked: "danger", cancelled: "muted" };
  document.querySelectorAll("[data-canvas-node]").forEach((el) => {
    const id = el.dataset.nodeId;
    const step = workflowStepFor(id);
    const badge = el.querySelector("[data-step-badge]");
    if (badge) {
      if (step) { badge.hidden = false; badge.textContent = labels[step.status] || step.status; badge.className = `canvas-node-step badge ${tones[step.status] || ""}`; }
      else { badge.hidden = true; badge.textContent = ""; }
    }
    const dot = el.querySelector(".state-dot");
    if (dot) {
      const failed = step && ["error", "blocked"].includes(step.status);
      const validationError = state.validations.get(id)?.status === "error" || state.previews.get(id)?.status === "Failed";
      const running = step && step.status === "running";
      dot.classList.toggle("danger", Boolean(failed || validationError));
      dot.classList.toggle("warn", Boolean(running && !failed && !validationError));
    }
    el.dataset.workflowStatus = step?.status || "";
  });
}
function setWorkflowStepError(token, step, error) {
  if (token !== state.workflowPreview.token) return;
  step.status = "error";
  step.error = { code: error.code || "preview_failed", path: error.path || null, message: error.message || "预览失败" };
  step.output = null;
  step.records = null;
  state.validations.set(step.nodeId, { status: "error", error: { code: step.error.code, path: step.error.path, message: step.error.message } });
  if (selectedNode()?.id === step.nodeId) { updateValidationDom(step.nodeId); updateEditorButtons(step.nodeId); }
  updateWorkflowPreviewDom();
  refreshCanvasWorkflowMarks();
}
function failWorkflowPreview(token, error) {
  if (token !== state.workflowPreview.token) return;
  state.workflowPreview.status = "failed";
  state.workflowPreview.error = { code: error?.code || "diagnose_failed", message: error?.message || "预览前诊断失败" };
  updateWorkflowPreviewDom();
  refreshCanvasWorkflowMarks();
}
async function cancelWorkflowPreview() {
  if (!state.draft || state.workflowPreview.status !== "running") return;
  state.workflowPreview.cancelled = true;
  const runId = state.workflowPreview.currentRunId;
  if (runId) {
    try { await api.cancelRun(runId, `studio-flow-cancel-${randomHex(10)}`); }
    catch (error) { setToast(errorBannerText(error, { object: "流程预览作业", impact: "取消请求未完成，预览可能仍在等待或运行；未写目标。", next: "稍后重试取消或等待其结束。" }), "error"); }
  } else {
    state.workflowPreview.status = "cancelled";
    state.workflowPreview.steps = state.workflowPreview.steps.map((step) => ["running", "pending"].includes(step.status) ? { ...step, status: "cancelled", note: "预览已取消，资源已释放。" } : step);
    updateWorkflowPreviewDom();
    refreshCanvasWorkflowMarks();
  }
}
async function startWorkflowPreview() {
  if (!state.draft || !canWrite() || !permitted("jobs.preview")) return;
  if (state.workflowPreview.status === "running") return;
  if (state.conflict) { await handleDraftConflict(); return; }
  const token = ++state.workflowPreview.token;
  state.workflowPreview = { status: "running", steps: [], token, error: null, cancelled: false, currentRunId: null, currentJobId: null };
  state.validations.clear();
  updateWorkflowPreviewDom();
  refreshCanvasWorkflowMarks();
  const diag = await runDiagnosticsNow();
  if (token !== state.workflowPreview.token) return;
  if (diag.status === "error") { failWorkflowPreview(token, diag.error || { code: "diagnose_failed" }); return; }
  const blocking = previewBlockingIssues();
  if (blocking.length) {
    state.workflowPreview.status = "blocked";
    state.workflowPreview.error = { code: "diagnostics_blocked", message: `存在 ${blocking.length} 个阻断问题，未执行流程预览`, issues: blocking };
    updateWorkflowPreviewDom();
    refreshCanvasWorkflowMarks();
    focusDiagnosticIssue(blocking[0]);
    setToast(`存在 ${blocking.length} 个阻断问题，未执行预览`, "error");
    return;
  }
  const order = topologicalOrder(state.draft.nodes, state.draft.edges || []);
  if (!order) {
    state.workflowPreview.status = "blocked";
    state.workflowPreview.error = { code: "cycle_detected", message: "图中存在环路，无法按步骤执行预览", issues: [] };
    updateWorkflowPreviewDom();
    return;
  }
  state.workflowPreview.steps = order.map((node, index) => ({
    nodeId: node.id, index, status: "pending", input: null, output: null, records: null, error: null,
    worker: null, jobId: null, runId: null, plugin: parsePluginRef(node.plugin), type: nodePluginType(node), note: null,
  }));
  const stepsById = new Map(state.workflowPreview.steps.map((step) => [step.nodeId, step]));
  updateWorkflowPreviewDom();
  refreshCanvasWorkflowMarks();
  for (const node of order) {
    if (token !== state.workflowPreview.token || state.workflowPreview.cancelled) break;
    const step = stepsById.get(node.id);
    const incoming = (state.draft.edges || []).filter((edge) => edge.to === node.id);
    let detail = null;
    try { detail = await getPluginDetail(node.plugin); } catch { detail = null; }
    if (token !== state.workflowPreview.token) break;
    if (!detail) { setWorkflowStepError(token, step, { code: "plugin_not_found", path: "/plugin", message: `目录中没有 ${parsePluginRef(node.plugin)}，请安装并启用后刷新目录。` }); continue; }
    const type = detail.type === "transform" && detail.category === "行动" ? "action" : detail.type;
    step.type = type;
    if (type === "sink") {
      const upstream = incoming.map((edge) => stepsById.get(edge.from)).filter(Boolean);
      const upstreamWithRecords = upstream.find((item) => Array.isArray(item.output?.records));
      step.status = "skipped";
      step.input = upstreamWithRecords ? { records: cloneJson(upstreamWithRecords.output.records) } : null;
      step.note = "写入目标不在预览中实例化；未提交任何 apply/snapshot 作业，目标端零写入。上游将写入的记录仅在本面板展示。";
      updateWorkflowPreviewDom();
      refreshCanvasWorkflowMarks();
      continue;
    }
    let input = null;
    if (incoming.length > 0) {
      const upstream = stepsById.get(incoming[0].from);
      if (!upstream || upstream.status !== "completed") {
        step.status = "blocked";
        step.error = { code: "upstream_unavailable", path: null, message: `上游节点未成功完成预览（状态：${upstream?.status || "不存在"}），本步骤未执行。` };
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
        continue;
      }
      if (!Array.isArray(upstream.output?.records)) {
        step.status = "blocked";
        step.error = { code: "upstream_no_records", path: null, message: "上游仅返回字段模式（discover）或空结果，没有可传递的记录。请在右侧把数据源操作切换为 read 后重新运行流程预览。" };
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
        continue;
      }
      if (upstream.output.records.length > 100) {
        step.status = "blocked";
        step.error = { code: "preview_limit_exceeded", path: "/input/records", message: `上游输出 ${upstream.output.records.length} 条记录，超过链式预览 100 条上限；请缩小数据源样本或分步预览。` };
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
        continue;
      }
      input = { records: cloneJson(upstream.output.records) };
    } else {
      const sample = ensureSample(node, detail);
      try { input = sampleValue(sample); }
      catch {
        setWorkflowStepError(token, step, { code: "invalid_input", path: "/input", message: "示例输入不是合法 JSON；请修正右侧“示例输入”。" });
        continue;
      }
      if (type === "source" && !(sample.operation || "discover")) input = {};
    }
    step.input = cloneJson(input);
    const operation = type === "source" ? (state.samples.get(node.id)?.operation || "discover") : "transform";
    const spec = { ...cloneJson(state.draft.scheduling), plugin: { id: node.plugin.id, version: node.plugin.version }, config: cloneJson(node.config || {}), input, operation };
    try {
      await api.validate({ ...spec, jobId: `validate-${randomHex(12)}` });
      if (token !== state.workflowPreview.token) break;
    } catch (error) {
      if (token !== state.workflowPreview.token) break;
      setWorkflowStepError(token, step, { code: error.code || "validation_failed", path: error.path, message: error.message || "校验失败" });
      continue;
    }
    step.status = "running";
    updateWorkflowPreviewDom();
    refreshCanvasWorkflowMarks();
    try {
      const response = await api.preview({ ...spec, requestId: `studio-flow-${randomHex(12)}` });
      if (token !== state.workflowPreview.token || state.workflowPreview.cancelled) {
        if (response.result?.run_id) api.cancelRun(response.result.run_id, `studio-flow-cancel-${randomHex(10)}`).catch(() => {});
        break;
      }
      let job = response.result;
      step.jobId = job.job_id || null;
      step.runId = job.run_id || null;
      step.worker = job.assignments?.[0]?.worker || null;
      state.workflowPreview.currentRunId = job.run_id || null;
      state.workflowPreview.currentJobId = job.job_id || null;
      const deadline = Date.now() + 45000;
      while (!isTerminal(job.state)) {
        if (token !== state.workflowPreview.token || state.workflowPreview.cancelled) break;
        if (Date.now() > deadline) {
          await api.cancelRun(job.run_id, `studio-flow-cancel-${randomHex(10)}`).catch(() => {});
          throw new ApiError({ code: "preview_timeout", message: "预览作业 45 秒内未完成，已请求取消；可稍后在调度队列/作业记录核对后重试。" });
        }
        await new Promise((resolve) => setTimeout(resolve, 380));
        if (token !== state.workflowPreview.token) break;
        try {
          const latest = await api.job(job.job_id);
          job = latest.result.resource;
          step.worker = job.assignments?.[0]?.worker || step.worker;
        } catch (error) {
          if (token !== state.workflowPreview.token) break;
          throw error;
        }
      }
      if (token !== state.workflowPreview.token || state.workflowPreview.cancelled) {
        if (job?.run_id && job.state && !isTerminal(job.state)) api.cancelRun(job.run_id, `studio-flow-cancel-${randomHex(10)}`).catch(() => {});
        step.status = "cancelled";
        step.note = "预览已取消，资源已释放。";
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
        break;
      }
      if (job.state === "Completed") {
        step.status = "completed";
        step.output = job.result || null;
        step.records = Array.isArray(job.result?.records) ? job.result.records.length : null;
        state.workflowPreview.currentRunId = null;
        state.workflowPreview.currentJobId = null;
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
      } else if (job.state === "Failed") {
        state.workflowPreview.currentRunId = null;
        state.workflowPreview.currentJobId = null;
        setWorkflowStepError(token, step, job.error || { code: "plugin_failed", message: "预览作业失败" });
      } else {
        step.status = "cancelled";
        step.note = "预览作业已取消，资源已释放。";
        state.workflowPreview.currentRunId = null;
        state.workflowPreview.currentJobId = null;
        updateWorkflowPreviewDom();
        refreshCanvasWorkflowMarks();
      }
    } catch (error) {
      if (token !== state.workflowPreview.token) break;
      state.workflowPreview.currentRunId = null;
      state.workflowPreview.currentJobId = null;
      setWorkflowStepError(token, step, { code: error.code || "preview_failed", path: error.path, message: error.message || "预览作业失败" });
    }
  }
  if (token !== state.workflowPreview.token) return;
  if (state.workflowPreview.status === "running") {
    state.workflowPreview.currentRunId = null;
    state.workflowPreview.currentJobId = null;
    if (state.workflowPreview.cancelled) state.workflowPreview.status = "cancelled";
    else if (state.workflowPreview.steps.some((step) => ["error", "blocked"].includes(step.status))) state.workflowPreview.status = "failed";
    else state.workflowPreview.status = "completed";
    updateWorkflowPreviewDom();
    refreshCanvasWorkflowMarks();
  }
}

function shortcutHelpRows() {
  const editable = canWrite();
  const hasSelection = state.selectedNodeIds.size > 0;
  const hasUndo = state.history.undo.length > 0;
  const hasRedo = state.history.redo.length > 0;
  const hasEdge = Boolean(state.selectedEdgeKey);
  const node = selectedNode();
  return [
    ["Ctrl+Z", "撤销上一次画布/配置修改", editable && hasUndo, !editable ? "当前身份只读" : hasUndo ? `可用：撤销“${state.history.undo[state.history.undo.length - 1].label}”` : "当前没有可撤销操作"],
    ["Ctrl+Shift+Z / Ctrl+Y", "重做", editable && hasRedo, !editable ? "当前身份只读" : hasRedo ? `可用：重做“${state.history.redo[state.history.redo.length - 1].label}”` : "当前没有可重做操作"],
    ["Ctrl+C", "复制所选节点（含它们之间的连线）", editable && hasSelection, !editable ? "当前身份只读" : hasSelection ? `可用：已选 ${state.selectedNodeIds.size} 个节点` : "先选择节点"],
    ["Ctrl+V", "粘贴剪贴板节点（偏移 48px）", editable && state.clipboard?.nodes?.length > 0, !editable ? "当前身份只读" : state.clipboard?.nodes?.length ? `可用：剪贴板 ${state.clipboard.nodes.length} 个节点` : "剪贴板为空，先复制节点"],
    ["Ctrl+D", "复制并粘贴所选节点", editable && hasSelection, !editable ? "当前身份只读" : hasSelection ? "可用" : "先选择节点"],
    ["Ctrl+A", "全选节点", Boolean(state.draft?.nodes?.length), state.draft?.nodes?.length ? `可用：${state.draft.nodes.length} 个节点` : "画布为空"],
    ["Delete / Backspace", "删除所选节点或连线", editable && (hasSelection || hasEdge), !editable ? "当前身份只读" : hasSelection || hasEdge ? (hasEdge ? "可用：删除所选连线" : `可用：删除 ${state.selectedNodeIds.size} 个节点`) : "先选择节点或连线"],
    ["方向键", "移动所选节点 12px；Shift 加速 24px", editable && hasSelection, !editable ? "当前身份只读" : hasSelection ? "可用（焦点在画布节点上）" : "先选择节点"],
    ["Enter / Space", "选中节点；连线模式下完成连线", hasSelection || Boolean(state.pendingConnect), "可用（焦点在节点或端口上）"],
    ["C / 连线按钮", "从所选节点开始连线；点击/Esc 取消", editable && hasSelection, !editable ? "当前身份只读" : hasSelection ? "可用" : "先选择起点节点"],
    ["Esc", "取消连线模式或清除连线选择", Boolean(state.pendingConnect) || hasEdge, state.pendingConnect ? "可用：取消当前连线模式" : hasEdge ? "可用：清除连线选择" : "当前没有待取消的连线操作"],
    ["+ / - / 0", "放大 / 缩小 / 重置 100%", true, "可用：也可用工具栏按钮或 Ctrl+滚轮"],
    ["F / 适配视图按钮", "缩放并平移以显示全部节点", Boolean(state.draft?.nodes?.length), state.draft?.nodes?.length ? "可用" : "画布为空"],
    ["L / 定位按钮", "把所选节点移到画布中央", Boolean(node), node ? `可用：定位「${nodeDisplayName(node)}」` : "先选择节点"],
    ["? / 快捷键按钮", "打开本帮助", true, "可用"],
  ];
}
function openShortcutHelp() {
  const rows = shortcutHelpRows();
  const body = h("div", { class: "shortcut-help", "data-testid": "shortcut-help-body" },
    h("p", { class: "small muted", text: "仅在焦点不位于输入框/下拉框时生效；Mac 上 Ctrl 可替换为 ⌘。每行标注当前可用性与原因，工具栏按钮的 title/aria-label 同步标注。" }),
    h("div", { class: "shortcut-table" }, ...rows.map(([keys, action, available, note]) => h("div", { class: "shortcut-row", "data-testid": `shortcut-row-${keys}`, "data-available": String(Boolean(available)) },
      h("kbd", { class: "shortcut-keys", text: keys }),
      h("div", { class: "shortcut-action" }, h("strong", { text: action }), h("div", { class: "small muted", text: note || (available ? "可用" : "当前不可用") }))))));
  openModal({
    title: "画布快捷键与可用性",
    description: "键盘可完成选择、移动、连线、复制删除、缩放定位与帮助；不可用项说明原因。",
    testId: "shortcut-help-dialog",
    className: "shortcut-dialog",
    body,
    actions: [{ label: "关闭", value: true, className: "btn primary", testId: "shortcut-help-close", initial: true }],
  });
}

function isEditableShortcutTarget(target) {
  if (!(target instanceof HTMLElement)) return false;
  if (target.isContentEditable) return true;
  return ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName);
}
function handleGlobalBuilderShortcuts(event) {
  if (state.route.view !== "builder" || !state.draft) return;
  if (event.defaultPrevented) return;
  if (document.querySelector("dialog[open]")) return;
  if (isEditableShortcutTarget(event.target)) return;
  const active = document.activeElement;
  const inCanvas = !active || active === document.body || active === viewEl
    || Boolean(active.closest?.(".canvas-card"));
  const mod = event.ctrlKey || event.metaKey;
  const key = event.key.toLowerCase();
  if (mod && key === "z") { event.preventDefault(); if (event.shiftKey) redoDraft(); else undoDraft(); return; }
  if (mod && key === "y") { event.preventDefault(); redoDraft(); return; }
  if (mod && key === "c") {
    if (window.getSelection()?.toString()) return;
    if (!state.selectedNodeIds.size) return;
    event.preventDefault();
    copySelection();
    return;
  }
  if (mod && key === "v") { if (!state.clipboard?.nodes?.length) return; event.preventDefault(); pasteClipboard(); return; }
  if (mod && key === "a") { event.preventDefault(); selectAllNodes(); return; }
  if (mod && key === "d") { if (!state.selectedNodeIds.size) return; event.preventDefault(); duplicateSelection(); return; }
  if (!inCanvas) return;
  if (key === "delete" || key === "backspace") {
    if (state.selectedNodeIds.size || state.selectedEdgeKey) { event.preventDefault(); deleteSelection(); }
    return;
  }
  if (key === "escape") {
    if (state.pendingConnect) { event.preventDefault(); cancelPendingConnect(); }
    return;
  }
  if (key === "?") { event.preventDefault(); openShortcutHelp(); return; }
  if (key === "c") { const node = selectedNode(); if (node && canWrite()) { event.preventDefault(); setConnectMode(node.id); } return; }
  if (key === "f") { event.preventDefault(); fitCanvas(); return; }
  if (key === "l") { const node = selectedNode(); if (node) { event.preventDefault(); locateNodeOnCanvas(node.id); } return; }
  if (key === "+" || key === "=") { event.preventDefault(); zoomCanvas(state.canvasView.zoom * 1.15); return; }
  if (key === "-") { event.preventDefault(); zoomCanvas(state.canvasView.zoom / 1.15); return; }
  if (key === "0") { event.preventDefault(); zoomCanvas(1); }
}

function renderBuilderSkeleton() {
  return h("div", { class: "builder-skeleton", "data-testid": "builder-skeleton", "aria-busy": "true", role: "status" },
    h("span", { class: "sr-only", text: "正在加载草稿、节点库与画布" }),
    h("div", { class: "skeleton-block skeleton-builder-bar", "aria-hidden": "true" }),
    h("div", { class: "skeleton-builder-grid", "aria-hidden": "true" },
      h("div", { class: "skeleton-block skeleton-builder-catalog", "aria-hidden": "true" }),
      h("div", { class: "skeleton-builder-editor" },
        h("div", { class: "skeleton-block skeleton-builder-canvas", "aria-hidden": "true" }),
        h("div", { class: "skeleton-block skeleton-builder-panel", "aria-hidden": "true" }))));
}
function retryDraftLoad() {
  state.builderLoadError = null;
  state.draft = null;
  state.loadingDraft = false;
  onRoute();
}

const compact = matchMedia("(max-width: 1240px)");
compact.addEventListener("change", () => {
  const picker = document.querySelector(".picker");
  if (picker) picker.open = !compact.matches || !state.draft?.nodes.length;
});

function catalogCategoryBar() {
  const counts = {};
  let total = 0;
  for (const plugin of state.plugins) {
    if (!state.includeDisabled && !plugin.enabled) continue;
    const key = stageOf(plugin);
    counts[key] = (counts[key] || 0) + 1;
    total += 1;
  }
  return h("div", { class: "catalog-cats", role: "group", "aria-label": "按节点类型筛选节点库" },
    h("button", { type: "button", class: "catalog-cat", "aria-pressed": String(!state.stage), "data-testid": "catalog-stage-all", onClick: () => { state.stage = null; renderCatalogList(); syncCatalogStageButtons(); } }, "全部", h("span", { text: String(total) })),
    ...Object.entries(stages).map(([key, [title]]) => h("button", { type: "button", class: "catalog-cat", "aria-pressed": String(state.stage === key), "data-testid": `catalog-stage-${key}`, onClick: () => { state.stage = state.stage === key ? null : key; renderCatalogList(); syncCatalogStageButtons(); } }, title, h("span", { text: String(counts[key] || 0) }))));
}
function syncCatalogStageButtons() {
  document.querySelectorAll(".stage-shortcuts .stage-choice").forEach((button) => {
    button.setAttribute("aria-pressed", String(Boolean(state.stage) && button.classList.contains(state.stage)));
  });
  document.querySelectorAll('[data-testid^="catalog-stage-"]').forEach((button) => {
    const key = (button.dataset.testid || "").replace("catalog-stage-", "");
    button.setAttribute("aria-pressed", String(key === "all" ? !state.stage : state.stage === key));
  });
}

function renderBuilder() {
  if (state.loadingDraft) {
    if (state.builderSkeletonVisible) viewEl.append(renderBuilderSkeleton());
    else viewEl.append(h("section", { class: "card card-pad", "data-testid": "builder-loading" }, h("p", { class: "muted", text: "正在打开草稿…" })));
    return;
  }
  const search = h("label", { class: "search-field" }, icon("search"),
    h("input", { class: "search-input", type: "search", placeholder: "搜索节点名称、能力、流向或字段", "aria-label": "搜索插件目录", "data-testid": "catalog-search", value: state.search,
      onInput: (event) => { state.search = event.target.value; renderCatalogList(); } }));
  const refresh = h("button", { class: "icon-button", onClick: refreshCatalogAndRender, title: "刷新目录", "aria-label": "刷新目录", "data-testid": "refresh-catalog" }, icon("refresh"));
  const catalog = h("aside", { class: "catalog-panel", "aria-label": "插件目录" },
    h("div", { class: "catalog-head" }, h("h2", { text: "节点库" }), search, refresh),
    state.draft ? catalogCategoryBar() : null,
    h("div", { class: "catalog-tools" }, intentSearchBar(), namingHelpDetails()),
    state.plugins.some(p=>!p.enabled) && h("label", {class:"row small muted catalog-disabled"},
      h("input",{type:"checkbox",checked:!!state.includeDisabled,onChange:e=>{state.includeDisabled=e.target.checked;renderCatalogList();}}),"显示停用版本"),
    h("div", { class: "catalog-scroll", id: "catalog-scroll" }));
  if (!state.draft) {
    if (state.builderLoadError) {
      viewEl.append(h("section", { class: "card card-pad stack", "data-testid": "builder-error" },
        errorNotice(state.builderLoadError.error || { code: "draft_load_failed", message: "无法读取草稿" }, {
          title: "无法打开草稿",
          testId: "builder-error-notice",
          object: `草稿 ${state.builderLoadError.draftId || "—"}`,
          impact: "草稿未打开，未编辑或覆盖任何内容；本机暂存（如有）仍保留。",
          next: "确认草稿仍然存在、当前身份可读且 Coordinator 可用后点击“重试打开草稿”。",
          retry: retryDraftLoad,
        }),
        h("div", { class: "row" }, h("a", { class: "btn", href: "#/drafts", text: "返回草稿列表" }), h("button", { class: "btn primary", type: "button", "data-testid": "builder-retry", onClick: retryDraftLoad }, icon("refresh"), "重试打开草稿"))));
      renderCatalogList();
      return;
    }
    const start = h("section", { class: "start", "data-testid": "no-draft" },
      h("div", { class: "page-head" }, h("div", {},
        h("h1", { text: "创建工作流" }),
        h("p", { class: "page-subtitle", text: "草稿是尚未发布的工作流编辑版本；插件已安装到目录不等于 Worker 运行时已加载。" })),
        h("button", { class: "btn primary", onClick: newDraft, "data-testid": "new-draft" }, icon("add"), "新建草稿")));
    const shortcuts = h("div", { class: "stage-shortcuts", "aria-label": "按节点类型筛选" });
    for (const [key, [title, subtitle, symbol]] of Object.entries(stages)) {
      shortcuts.append(h("button", { class: "stage-choice " + key, type: "button",
        "aria-pressed": String(state.stage === key), onClick: () => {
          state.stage = state.stage === key ? null : key;
          syncCatalogStageButtons();
          renderCatalogList();
        } }, icon(symbol, 20), h("span", {}, h("strong", { text: title }), h("small", { text: subtitle })),
        h("span", { class: "badge", text: String(state.plugins.filter(p => p.enabled && stageOf(p) === key).length) })));
    }
    start.append(shortcuts);
    if (state.drafts.length) {
      start.append(h("div", { class: "row between" }, h("h2", { text: "最近编辑" }),
        h("a", { class: "btn ghost", href: "#/drafts" }, "全部草稿")),
        h("div", { class: "recent" }, state.drafts.slice(0, 3).map((draft) =>
          h("a", { href: routeHash("builder", { draftId: draft.id }) }, icon("article"),
            h("div", {}, h("h3", { text: draft.name }), h("span", { class: "small muted", text: formatTime(draft.updatedAtMs) }))))));
    }
    // The SQL plan entry is deferred for this candidate; keep the code for a later release.
    if (canWrite() && SQL_ENTRY_ENABLED) start.append(renderSqlEditor());
    start.append(catalog);
    viewEl.append(start);
  } else {
    const editor = h("section", { class: "editor-column", "aria-label": "草稿编辑" },
      renderGraph(),
      renderDiagnosticsCard(),
      renderWorkflowPreviewCard(),
      renderNodePanel());
    const picker = h("details", { class: "picker", open: !compact.matches || !state.draft.nodes.length },
      h("summary", {}, icon("add"), "添加节点", disclosureIcon()), catalog);
    viewEl.append(renderDraftBar(), h("div", { class: "builder-grid" }, picker, editor));
  }
  renderCatalogList();
  updateCanvasToolbar();
  updatePublishButtons();
  if (state.draft) {
    queueMicrotask(() => {
      if (state.route.view !== "builder" || !state.draft) return;
      bindCanvasViewportInteractions(canvasViewport());
      applyCanvasTransform();
      applyConnectHighlights();
      refreshCanvasWorkflowMarks();
      updateCanvasErrorMarks();
      if (!state.canvasView.fitted && state.draft.nodes.length) fitCanvas();
      if (state.pendingFocus) {
        const target = viewEl.querySelector(`[data-testid="${CSS.escape(state.pendingFocus)}"]`);
        state.pendingFocus = null;
        if (target && typeof target.focus === "function") target.focus({ preventScroll: true });
      }
    });
  }
}

function pluginSymbol(type) {
  return h("span", { class: "symbol " + type, "aria-hidden": "true" },
    icon(stages[type]?.[2] || "transform"));
}

function renderCatalogList() {
  const scroll = document.getElementById("catalog-scroll");
  if (!scroll) return;
  scroll.replaceChildren();
  const query = state.search.trim().toLowerCase();
  const groups = new Map(Object.keys(stages).map(key => [key, []]));
  for (const plugin of state.plugins) {
    if (!state.includeDisabled && !plugin.enabled) continue;
    const key = stageOf(plugin);
    if (query && !pluginSearchText(plugin).includes(query)) continue;
    if (!groups.has(key)) groups.set(key, []);
    groups.get(key).push(plugin);
  }
  const guidance = intentGuidanceNode();
  if (guidance) scroll.append(guidance);
  const emptyGroups = [];
  for (const [key, plugins] of groups) {
    if (state.stage && state.stage !== key) continue;
    if (!plugins.length && query) continue;
    if (!plugins.length && !state.stage) {
      emptyGroups.push(stages[key]?.[0] || key);
      continue;
    }
    const label = (stages[key]?.slice(0,2).join(" · ") || key) + "  (" + plugins.length + ")";
    const list = h("div", { class: "plugin-list" });
    scroll.append(h("h3", { class: "catalog-category", text: label }), list);
    if (!plugins.length) list.append(h("div", { class: "catalog-empty compact", text: "该类型暂无已安装插件。" }));
    for (const plugin of plugins) {
      const ref = `${plugin.id}@${plugin.version}`;
      const pres = pluginPresentation(plugin);
      const io = pluginIo(plugin);
      const registered = plugin.enabled && state.nodes.some(n => n.resources?.plugins?.some(p => p.id === plugin.id && p.version === plugin.version && p.digest === plugin.digest));
      const compatHints = [];
      if (plugin.enabled && !registered) compatHints.push("Worker 尚未注册该版本：注册后才可调度/预览（注册不代表运行时已加载）");
      if (plugin.permissions?.length > 0) compatHints.push(`需要 Worker 权限 ${plugin.permissions.join("、")}`);
      compatHints.push(io.previewable ? "可预览（独立 Worker 受限作业，dry-run）" : "不预览（写入目标只在同步任务/原生作业执行，目标端零写入）");
      compatHints.push(io.planNode ? "可作为逻辑计划节点发布" : "发布限制：逻辑计划暂不支持写入目标（T24/T29 范围），可先保存草稿");
      list.append(h("article", { class: "plugin-card", "data-testid": `plugin-card-${ref}` },
        h("div", { class: "plugin-card-head" },
          pluginSymbol(key),
          h("div", { class: "plugin-card-heading" }, h("h3", { text: pres.displayName }), h("span", { class: "small muted", text: `v${plugin.version}` })),
          h("button", { class: "icon-button add-node", disabled: !plugin.enabled || !canWrite(), "data-testid": `add-node-${ref}`,
            "aria-label": `添加节点 ${pres.displayName} v${plugin.version}`, title: "添加节点", onClick: () => addPluginNode(plugin) }, icon("add"))),
        (plugin.enabled && !state.nodes.some(n => n.resources?.plugins?.some(p => p.id === plugin.id && p.version === plugin.version && p.digest === plugin.digest))
          || !plugin.enabled || plugin.permissions?.length > 0) && h("div", { class: "plugin-card-badges" },
          plugin.enabled && !state.nodes.some(n => n.resources?.plugins?.some(p => p.id === plugin.id && p.version === plugin.version && p.digest === plugin.digest))
            && h("span", { class: "badge warn", title: "已安装到目录，但还没有可调度 Worker 注册该版本；注册也不代表运行时已加载。", text: "Worker 尚未注册" }),
          !plugin.enabled && h("span", { class: "badge warn", text: "已停用" }),
          plugin.permissions?.length > 0 && h("span", { class: "badge warn", text: `需要权限 ${plugin.permissions.join("、")}` })),
        h("p", { class: "plugin-description", text: pres.description }),
        h("dl", { class: "plugin-io", "data-testid": `plugin-io-${ref}` },
          h("dt", { text: "输入" }), h("dd", { "data-testid": `plugin-input-${ref}`, text: io.inputDescription || (io.inputs.length ? io.inputs.join(" / ") : "无") }),
          h("dt", { text: "输出" }), h("dd", { "data-testid": `plugin-output-${ref}`, text: io.outputDescription || (io.outputs.length ? io.outputs.join(" / ") : "无") })),
        h("div", { class: "plugin-compat small", "data-testid": `plugin-compat-${ref}` },
          ...compatHints.map((hint) => h("div", { text: hint }))),
        (pres.direction || pres.limits) && h("dl", { class: "plugin-guidance" },
          pres.direction ? [h("dt", { text: "流向" }), h("dd", { "data-testid": `plugin-direction-${ref}`, text: pres.direction })] : null,
          pres.limits ? [h("dt", { text: "限制" }), h("dd", { "data-testid": `plugin-limits-${ref}`, text: pres.limits })] : null),
        h("details", { class: "plugin-meta", "data-testid": `plugin-meta-${ref}` },
          disclosureSummary({ text: "查看格式、协议与引用" }),
          h("div", { class: "plugin-meta-body" },
            pres.formats ? h("div", {}, h("span", { class: "muted", text: "格式：" }), pres.formats) : null,
            pres.protocol ? h("div", {}, h("span", { class: "muted", text: "协议/运行时：" }), pres.protocol) : null,
            pres.notes ? h("div", {}, h("span", { class: "muted", text: "说明：" }), pres.notes) : null,
            io.compatibility ? h("div", {}, h("span", { class: "muted", text: "兼容提示：" }), io.compatibility) : null,
            io.fields?.length ? h("div", {}, h("span", { class: "muted", text: "配置字段：" }), io.fields.map((field) => `${field.label}（${field.key}，${field.component}${field.required ? "，必填" : ""}）`).join("；")) : null,
            h("div", { class: "mono" }, ref), h("div", { class: "mono" }, plugin.digest),
            plugin.name && plugin.name !== pres.displayName
              ? h("div", { class: "small muted", text: `原清单名称（兼容检索）：${plugin.name}` })
              : null))));
    }
  }
  if (emptyGroups.length) {
    scroll.append(h("p", { class: "catalog-empty catalog-empty-summary", text: `尚未安装 ${emptyGroups.join("、")} 插件。请由管理员安装并确认 Worker 已注册版本；注册不代表运行时已加载。` }));
  }
  if (!scroll.querySelector(".plugin-card") && !scroll.querySelector(".catalog-category")) {
    scroll.append(h("p", { class: "catalog-empty", text: "没有匹配的插件，请更换关键词、清空搜索或取消分类筛选。" }));
  }
}

async function refreshCatalogAndRender() {
  try {
    await Promise.all([refreshPlugins(), refreshDrafts(), refreshNodes()]);
    await loadDraftDetails(state.draft);
    setToast(`目录已刷新：${state.plugins.length} 个版本`, "ok");
    render();
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "插件目录、草稿与 Worker 快照",
      impact: "目录未刷新，页面继续显示上一次目录内容。",
      next: "确认登录状态与 Coordinator 可用后再次点击刷新目录。",
    }) });
  }
}

async function newDraft() {
  if (state.dirty) {
    const leave = await confirmDialog({
      title: "放弃未保存的修改？",
      description: "当前草稿有未保存的修改。新建草稿会放弃这些修改。",
      confirmLabel: "放弃并新建",
      cancelLabel: "继续编辑",
      testId: "new-draft-dialog",
    });
    if (!leave) return;
    if (state.draft) {
      leaveBuilderContext();
      clearLocalBackup(state.draft.id);
      state.autosave.blocked = false;
      state.conflict = null;
      state.recovery = null;
    }
  }
  try {
    const response = await api.createDraft({ name: "未命名草稿", nodes: [], edges: [] });
    openDraft(response.result);
    state.selectedNodeId = null;
    state.dirty = false;
    state.versionPrompt = null;
    clearAllPreviews();
    state.validations.clear();
    setBanner(null);
    history.replaceState(null, "", routeHash("builder", { draftId: state.draft.id }));
    state.route = parseRoute();
    state.currentHash = location.hash || "#/";
    await refreshDrafts();
    render();
    runDiagnostics();
    refreshPublishedPlans();
    setToast("已创建草稿", "ok");
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "新草稿",
      impact: "未创建草稿，当前页面内容未改变。",
      next: "确认登录状态与写入权限后重试新建草稿。",
    }) });
  }
}

function renderDraftBar() {
  const nameInput = h("input", { class: "draft-name-input", type: "text", maxlength: "120", value: state.draft.name, placeholder: "草稿名称", "aria-label": "草稿名称", "data-testid": "draft-name", onInput: (event) => { pushHistory("重命名草稿", { coalesce: "draft-name" }); state.draft.name = event.target.value; markDirty(); } });
  const saveState = h("span", { class: "save-state", id: "save-state", "data-testid": "save-state", "aria-live": "polite" });
  const saveButton = h("button", { class: "btn", type: "button", id: "save-draft", "data-testid": "save-draft", onClick: () => saveDraft({ manual: true }) }, icon("save", 18), h("span", { id: "save-draft-label", text: "保存草稿" }));
  const publishButton = h("button", { class: "btn primary", type: "button", "data-testid": "publish-plan-button", onClick: handlePublishClick }, icon("upload", 16), h("span", { id: "publish-plan-label", text: "发布计划" }));
  const shortcutButton = h("button", { class: "btn ghost small", type: "button", "data-testid": "shortcut-help-button", onClick: openShortcutHelp, title: "快捷键与可用性（?）", "aria-label": "快捷键与可用性" }, icon("keyboard", 16), "快捷键");
  const bar = h("div", { class: "card draft-bar", "data-testid": "draft-bar" },
    h("div", { class: "draft-bar-main" }, nameInput,
      h("span", { class: "badge", id: "draft-revision", text: `修订 ${state.draft.revision}` }),
      h("button", { class: "icon-button", title: "新建草稿", "aria-label": "新建草稿", "data-testid": "new-draft", onClick: newDraft }, icon("add"))),
    h("div", { class: "draft-bar-actions" },
      h("a", { class: "btn ghost small", href: "#/drafts", "data-testid": "builder-back", title: "返回草稿列表" }, icon("arrow-left", 14), "草稿列表"),
      saveState, shortcutButton, saveButton, publishButton));
  queueMicrotask(() => { updateSaveState(); updatePublishButtons(); updateCanvasToolbar(); });
  return bar;
}

function updateSaveState() {
  const el = document.getElementById("save-state");
  const button = document.getElementById("save-draft");
  if (el) {
    el.textContent = saveStateLabel();
    el.className = `save-state${state.saving ? "" : state.dirty ? " dirty" : ""}${state.autosave.offline ? " offline" : ""}${state.conflict ? " conflict" : ""}`;
    el.dataset.state = state.saving ? "saving" : state.conflict ? "conflict" : state.dirty ? (state.autosave.offline ? "offline" : "dirty") : "saved";
  }
  if (button) {
    button.disabled = state.saving || !canWrite();
    button.setAttribute("aria-busy", state.saving ? "true" : "false");
    const label = document.getElementById("save-draft-label");
    if (label) label.textContent = state.saving ? "保存中…" : "保存草稿";
  }
  const rev = document.getElementById("draft-revision");
  if (rev && state.draft) rev.textContent = `修订 ${state.draft.revision}`;
  updatePublishButtons();
}

function markDirty({ diagnostics = true } = {}) {
  if (!state.draft) return;
  state.editRevision++;
  state.dirty = true;
  updateSaveState();
  scheduleLocalBackup();
  scheduleAutosave();
  if (diagnostics) scheduleDiagnostics();
  updateCanvasToolbar();
}

function renderSqlEditor() {
  const task = h("input", { class: "input", "aria-label": "SQL 任务 ID", value: "orders_by_region", maxlength: 64 });
  const key = h("input", { class: "input", "aria-label": "撤回流主键", placeholder: "留空为追加流", maxlength: 64 });
  const sql = h("textarea", { class: "input mono", "aria-label": "聚合 SQL", rows: 3, maxlength: 4096, spellcheck: "false" });
  sql.value = "SELECT region, SUM(amount)\nFROM orders\nGROUP BY region";
  const result = h("div", { role: "status", "data-testid": "plan-result" });
  const check = h("button", { class: "btn", text: "校验 SQL", onClick: () => submit("validate") });
  const publish = h("button", { class: "btn primary", text: "发布计划版本", disabled: true, onClick: () => submit("publish") });
  let requestId;
  for (const field of [task, key, sql]) field.oninput = () => {
    publish.disabled = true;
    result.replaceChildren();
  };
  async function submit(action) {
    for (const el of [task, key, sql, check, publish]) el.disabled = true;
    try {
      const body = { taskId: task.value.trim(), sql: sql.value };
      if (key.value.trim()) body.sqlKey = key.value.trim();
      if (action === "publish") body.requestId = requestId;
      const { result: plan } = await apiRequest("POST", "/api/v1/plans/" + action, body);
      result.replaceChildren(h("strong", { text: plan.planId ? "已发布 " + plan.planId : "校验通过" }),
        h("p", { class: "mono", text: plan.nodes.map(n => n.id + " · " + n.operator.id).join("  /  ") }),
        h("details", {}, disclosureSummary({ text: "查看计划与摘要" }), h("pre", { text: JSON.stringify(plan, null, 2) })));
      if (action === "validate") {
        requestId = "studio-" + randomHex(12);
        publish.disabled = !permitted("plans.publish");
      }
    } catch (error) {
      result.replaceChildren(errorNotice(error, {
        title: "计划校验或发布未完成",
        object: "当前 SQL 计划草稿",
        impact: "计划未发布，没有创建任务版本或启动作业。",
        next: "按错误路径修正 SQL 或任务 ID 后重新校验。",
      }));
      publish.disabled = !permitted("plans.publish") || action !== "publish";
    } finally {
      for (const el of [task, key, sql, check]) el.disabled = false;
    }
  }
  return h("details", { class: "card card-pad" }, disclosureSummary({ text: "用 SQL 创建聚合计划" }),
    h("p", { class: "muted", text: "支持按单列分组求和。追加流可在 GROUP BY 后添加 , TUMBLE(ts, 60000)。发布仅保存版本，不启动任务。" }),
    h("div", { class: "form-grid" }, h("label", { class: "field" }, "任务 ID", task),
      h("label", { class: "field" }, "撤回流主键", key), h("label", { class: "field wide" }, "聚合 SQL", sql)),
    h("div", { class: "actions-row" }, check, publish), result);
}

function renderCanvasNodeElement(node, index) {
  const kind = nodePluginType(node);
  const io = nodeIo(node);
  const selected = state.selectedNodeIds.has(node.id);
  const position = nodePositionFor(node, index);
  const issueCount = nodeIssueCount(node.id);
  const missing = !nodeSummaryFor(node);
  const step = workflowStepFor(node.id);
  const el = h("div", {
    class: `canvas-node node-pill kind-${kind || "unknown"}${selected ? " selected active" : ""}${issueCount ? " has-error" : ""}${missing ? " missing-plugin" : ""}`,
    role: "option", tabindex: canWrite() ? "0" : "-1",
    "aria-label": canvasNodeAria(node), "aria-selected": String(selected),
    "data-canvas-node": node.id, "data-node-id": node.id, "data-testid": `node-pill-${node.id}`,
    "data-selected": String(selected), "data-workflow-status": step?.status || "",
  },
    h("div", { class: "canvas-node-head" },
      pluginSymbol(kind || "transform"),
      h("div", { class: "canvas-node-heading" },
        h("strong", { text: nodeDisplayName(node) }),
        h("small", { class: "muted", text: `v${node.plugin.version} · ${nodeTypeLabel(node)}` })),
      h("span", { class: "state-dot", "aria-hidden": "true" })),
    h("div", { class: "canvas-node-io" },
      h("span", { text: io.inputs.length ? `输入 ${io.inputs.join(" / ")}` : "输入 无" }),
      h("span", { text: io.outputs.length ? `输出 ${io.outputs.join(" / ")}` : "输出 无" })),
    h("div", { class: "canvas-node-meta" },
      missing ? h("span", { class: "badge warn", text: "缺少插件" }) : null,
      h("span", { class: "canvas-node-issue badge danger", "data-node-issue": "", hidden: issueCount === 0, text: `问题 ${issueCount}` }),
      h("span", { class: "canvas-node-step badge", "data-step-badge": "", hidden: !step, text: "" })));
  el.style.left = `${position.x}px`;
  el.style.top = `${position.y}px`;
  if (kind !== "source") {
    el.append(h("button", {
      type: "button", class: "canvas-port port-in", "data-testid": `port-in-${node.id}`,
      "aria-label": `节点 ${nodeDisplayName(node)} 的输入端口：点击或拖拽以连接上游输出`,
      title: "输入端口：点击后选择上游节点，或从上游输出端口拖到此处",
      disabled: !canWrite(),
      onPointerdown: (event) => beginPortInteraction(event, node, "in"),
      onKeydown: (event) => handlePortKeydown(event, node, "in"),
    }, icon("arrow-left", 12)));
  }
  if (kind !== "sink") {
    el.append(h("button", {
      type: "button", class: "canvas-port port-out", "data-testid": `port-out-${node.id}`,
      "aria-label": `节点 ${nodeDisplayName(node)} 的输出端口：点击或拖拽以连接下游节点`,
      title: "输出端口：点击后选择下游节点，或拖到目标节点输入端口",
      disabled: !canWrite(),
      onPointerdown: (event) => beginPortInteraction(event, node, "out"),
      onKeydown: (event) => handlePortKeydown(event, node, "out"),
    }, icon("arrow-right", 12)));
  }
  el.addEventListener("pointerdown", (event) => beginNodePointer(event, node));
  el.addEventListener("keydown", (event) => handleCanvasNodeKeydown(event, node));
  return el;
}

function renderCanvasEdges() {
  const svg = document.querySelector(".canvas-edges");
  if (!svg || !state.draft) return;
  const NS = "http://www.w3.org/2000/svg";
  const dims = canvasStageDimensions();
  svg.setAttribute("viewBox", `0 0 ${dims.width} ${dims.height}`);
  svg.setAttribute("width", String(dims.width));
  svg.setAttribute("height", String(dims.height));
  svg.replaceChildren();
  const make = (tag, attrs) => {
    const el = document.createElementNS(NS, tag);
    for (const [key, value] of Object.entries(attrs || {})) el.setAttribute(key, String(value));
    return el;
  };
  const positions = new Map();
  state.draft.nodes.forEach((node, index) => positions.set(node.id, nodePositionFor(node, index)));
  for (const [index, edge] of (state.draft.edges || []).entries()) {
    const from = positions.get(edge.from), to = positions.get(edge.to);
    if (!from || !to) continue;
    const x1 = from.x + CANVAS_NODE_W, y1 = from.y + CANVAS_NODE_H / 2;
    const x2 = to.x, y2 = to.y + CANVAS_NODE_H / 2;
    const bend = Math.max(44, Math.abs(x2 - x1) * 0.45);
    const c1 = x1 + bend, c2 = x2 - bend;
    const path = `M ${x1} ${y1} C ${c1} ${y1}, ${c2} ${y2}, ${x2} ${y2}`;
    const key = edgeKey(edge);
    const reasons = edgeIssueReasons(index, edge.from, edge.to);
    const selected = state.selectedEdgeKey === key;
    const arrowAngle = Math.atan2(0, x2 - c2);
    const arrow = 10;
    const ax1 = x2 - arrow * Math.cos(arrowAngle - 0.55), ay1 = y2 - arrow * Math.sin(arrowAngle - 0.55);
    const ax2 = x2 - arrow * Math.cos(arrowAngle + 0.55), ay2 = y2 - arrow * Math.sin(arrowAngle + 0.55);
    const group = make("g", {
      class: `canvas-edge${selected ? " selected" : ""}${reasons.length ? " invalid" : ""}`,
      "data-testid": `edge-${edge.from}-${edge.to}`, "data-edge-index": index, "data-edge-key": key,
    });
    const hit = make("path", { class: "edge-hit", d: path, "data-testid": `edge-hit-${edge.from}-${edge.to}` });
    hit.addEventListener("pointerdown", (event) => event.stopPropagation());
    hit.addEventListener("click", (event) => {
      event.stopPropagation();
      state.selectedEdgeKey = key;
      syncRouteSelection();
      render();
    });
    group.append(hit, make("path", { class: "edge-line", d: path }), make("path", { class: "edge-arrow", d: `M ${x2} ${y2} L ${ax1} ${ay1} L ${ax2} ${ay2} Z` }));
    svg.append(group);
  }
  const pending = state.pendingConnect;
  if (pending?.pointer) {
    let start = null, end = pending.pointer;
    if (pending.from && positions.get(pending.from)) {
      const from = positions.get(pending.from);
      start = { x: from.x + CANVAS_NODE_W, y: from.y + CANVAS_NODE_H / 2 };
    } else if (pending.to && positions.get(pending.to)) {
      const to = positions.get(pending.to);
      start = pending.pointer;
      end = { x: to.x, y: to.y + CANVAS_NODE_H / 2 };
    }
    if (start && end) {
      const bend = Math.max(30, Math.abs(end.x - start.x) * 0.4);
      svg.append(make("path", { class: "edge-temp", d: `M ${start.x} ${start.y} C ${start.x + bend} ${start.y}, ${end.x - bend} ${end.y}, ${end.x} ${end.y}` }));
    }
  }
}

function renderGraph() {
  const nodes = state.draft.nodes || [];
  const edges = state.draft.edges || [];
  const selected = selectedNode();
  const toolbar = h("div", { class: "canvas-toolbar", role: "toolbar", "aria-label": "画布编辑与视图" },
    h("button", { class: "icon-button", type: "button", "data-testid": "undo-button", title: "撤销 (Ctrl+Z)", "aria-label": "撤销", disabled: !canWrite() || !state.history.undo.length, onClick: undoDraft }, icon("undo-2")),
    h("button", { class: "icon-button", type: "button", "data-testid": "redo-button", title: "重做 (Ctrl+Shift+Z)", "aria-label": "重做", disabled: !canWrite() || !state.history.redo.length, onClick: redoDraft }, icon("redo-2")),
    h("span", { class: "toolbar-sep", "aria-hidden": "true" }),
    h("button", { class: "icon-button", type: "button", "data-testid": "copy-nodes-button", title: "复制所选节点 (Ctrl+C)", "aria-label": "复制所选节点", disabled: !canWrite() || !state.selectedNodeIds.size, onClick: copySelection }, icon("copy")),
    h("button", { class: "icon-button", type: "button", "data-testid": "paste-nodes-button", title: "粘贴节点 (Ctrl+V)", "aria-label": "粘贴节点", disabled: !canWrite() || !state.clipboard?.nodes?.length, onClick: pasteClipboard }, icon("clipboard")),
    h("button", { class: "icon-button", type: "button", "data-testid": "delete-selection-button", title: "删除所选节点或连线 (Delete)", "aria-label": "删除所选节点或连线", disabled: !canWrite() || (!state.selectedNodeIds.size && !state.selectedEdgeKey), onClick: deleteSelection }, icon("delete")),
    h("button", { class: "btn small", type: "button", "data-testid": "connect-mode-button", "aria-pressed": String(Boolean(state.pendingConnect && !state.pendingConnect.pointer)), disabled: !canWrite() || !state.selectedNodeIds.size, onClick: () => { const node = selectedNode(); if (state.pendingConnect?.from && !state.pendingConnect.pointer) { state.pendingConnect = null; render(); } else if (node) setConnectMode(node.id); } }, icon("link", 14), "连线"),
    h("span", { class: "toolbar-sep", "aria-hidden": "true" }),
    h("button", { class: "icon-button", type: "button", "data-testid": "canvas-zoom-out", title: "缩小 (-)", "aria-label": "缩小画布", onClick: () => zoomCanvas(state.canvasView.zoom / 1.15) }, icon("zoom-out")),
    h("span", { class: "canvas-zoom", id: "canvas-zoom", "data-testid": "canvas-zoom", "aria-live": "polite", text: `${Math.round(state.canvasView.zoom * 100)}%` }),
    h("button", { class: "icon-button", type: "button", "data-testid": "canvas-zoom-in", title: "放大 (+)", "aria-label": "放大画布", onClick: () => zoomCanvas(state.canvasView.zoom * 1.15) }, icon("zoom-in")),
    h("button", { class: "icon-button", type: "button", "data-testid": "canvas-fit-button", title: "适配视图 (F)", "aria-label": "适配视图", onClick: () => fitCanvas() }, icon("maximize")),
    h("button", { class: "icon-button", type: "button", "data-testid": "canvas-locate-button", title: "定位所选节点 (L)", "aria-label": "定位所选节点", disabled: !selected, onClick: () => { const node = selectedNode(); if (node) locateNodeOnCanvas(node.id); } }, icon("locate")));
  const edgesSvg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  edgesSvg.setAttribute("class", "canvas-edges");
  edgesSvg.setAttribute("aria-hidden", "true");
  const stage = h("div", { class: "canvas-stage nodes-strip" },
    edgesSvg,
    h("div", { class: "canvas-nodes", "data-testid": "node-strip", role: "listbox", "aria-multiselectable": "true", "aria-label": "画布节点：方向键移动、Enter 选择、C 连线、Delete 删除" },
      ...nodes.map((node, index) => renderCanvasNodeElement(node, index))));
  const empty = !nodes.length
    ? h("div", { class: "canvas-empty", "data-testid": "canvas-empty" }, icon("workflow", 28), h("div", {}, h("strong", { text: "画布为空" }), h("div", { class: "small muted", text: "从左侧节点库搜索或按分类添加数据源/处理插件；添加后拖拽端口连线，或用“连线”按钮与键盘完成。" })))
    : null;
  const viewport = h("div", { class: "canvas-viewport graph-scroll", id: "canvas-viewport", "data-testid": "canvas-viewport", tabindex: "0", role: "application", "aria-label": "工作流画布：方向键平移，F 适配视图，L 定位，+/- 缩放，? 快捷键" }, stage, empty);
  const tools = [];
  if (selected) {
    const upstream = h("select", { class: "input", "aria-label": "选择上游", "data-testid": "upstream-select", disabled: !canWrite() },
      h("option", { value: "", text: "无上游" }));
    const descendants = new Set([selected.id]);
    for (let i = 0; i < nodes.length; i += 1) {
      for (const edge of edges) if (descendants.has(edge.from)) descendants.add(edge.to);
    }
    const incoming = edges.filter((edge) => edge.to === selected.id);
    for (const node of nodes.filter((item) => item !== selected)) {
      const kind = nodePluginType(node);
      upstream.append(h("option", {
        value: node.id, text: `${state.draft.nodes.indexOf(node) + 1} · ${nodeDisplayName(node)}`,
        selected: incoming.some((edge) => edge.from === node.id),
        disabled: descendants.has(node.id) || kind === "sink",
      }));
    }
    const kind = nodePluginType(selected);
    if (incoming.length > 1 || (kind === "source" && !incoming.length)) upstream.disabled = true;
    upstream.onchange = () => {
      pushHistory("修改上游");
      state.draft.edges = (state.draft.edges || []).filter((edge) => edge.to !== selected.id);
      if (upstream.value) state.draft.edges.push({ from: upstream.value, to: selected.id });
      state.selectedEdgeKey = null;
      markDirty({ diagnostics: false });
      render();
      runDiagnostics();
    };
    const upstreamResult = state.previews.get(upstream.value);
    const records = upstreamResult?.job?.result?.records;
    const copy = h("button", { class: "btn small", type: "button", text: "使用上游预览", disabled: !canWrite() || kind !== "transform" ||
      !Array.isArray(records) || records.length > 100 || upstreamResult?.stale || incoming.length !== 1,
      onClick: () => {
        state.samples.set(selected.id, { operation: "transform", text: JSON.stringify({ records }, null, 2) });
        invalidateForEdit(selected.id);
        render();
      } });
    tools.push(h("label", { class: "row" }, "上游", upstream), copy,
      h("span", { class: "small muted", "data-testid": "upstream-hint", text: incoming.length > 1 ? "多输入连线只读；请移除多余连线" : kind === "source" ? "数据源不需要上游" : "选择上游会替换当前输入连线" }));
  } else {
    tools.push(h("span", { class: "small muted", text: "选择节点后可配置上游；也可以直接拖拽端口连线。" }));
  }
  const edgeList = h("details", { class: "edge-list", "data-testid": "edge-list" },
    disclosureSummary({ text: `连线列表（${edges.length}）` }),
    edges.length
      ? h("div", { class: "edge-rows" }, ...edges.map((edge, index) => {
        const from = nodeById(edge.from), to = nodeById(edge.to);
        const key = edgeKey(edge);
        const reasons = edgeIssueReasons(index, edge.from, edge.to);
        return h("div", { class: `edge-row${state.selectedEdgeKey === key ? " selected" : ""}${reasons.length ? " has-error" : ""}`, "data-testid": `edge-row-${edge.from}-${edge.to}` },
          h("span", { class: "mono", text: `${from ? nodeDisplayName(from) : edge.from} → ${to ? nodeDisplayName(to) : edge.to}` }),
          reasons.length ? h("span", { class: "badge danger", text: reasons[0].code }) : h("span", { class: "badge ok", text: "兼容" }),
          h("button", { class: "btn small ghost", type: "button", "data-testid": `edge-select-${edge.from}-${edge.to}`, onClick: () => { state.selectedEdgeKey = key; state.selectedNodeIds = new Set(); state.selectedNodeId = null; syncRouteSelection(); render(); } }, "选择"),
          h("button", { class: "btn small danger", type: "button", "data-testid": `edge-remove-${edge.from}-${edge.to}`, disabled: !canWrite(), onClick: () => removeEdgeAt(index) }, "移除"));
      }))
      : h("div", { class: "small muted", text: "暂无连线；从节点输出端口拖到目标节点，或选择节点后点击“连线”。" }));
  tools.push(edgeList);
  return h("section", { class: `card graph canvas-card${state.pendingConnect && !state.pendingConnect.pointer ? " connecting" : ""}`, "aria-label": "任务画布", "data-testid": "workflow-canvas" },
    h("div", { class: "canvas-head row between" },
      h("div", { class: "row" },
        h("h2", { text: "工作流画布" }),
        h("span", { class: "muted small", "data-testid": "canvas-count", text: `${nodes.length} 个节点 · ${edges.length} 条连线` }),
        h("span", { class: "muted small canvas-shortcut-hint", text: "拖拽端口连线 · 方向键移动 · 滚轮平移 · Ctrl+滚轮缩放" })),
      toolbar),
    h("div", { class: "canvas-wrap" },
      viewport,
      h("div", { class: "canvas-legend small muted", "aria-hidden": "true" },
        h("span", {}, icon("arrow-right", 12), "拖拽端口连线"),
        h("span", {}, icon("keyboard", 12), "Tab 聚焦节点 · 方向键移动 · ? 快捷键"))),
    h("div", { class: "canvas-connect-status", id: "canvas-connect-status", role: "status", "aria-live": "polite" }),
    h("div", { class: "graph-tools" }, ...tools));
}

function removeEdgeAt(index) {
  if (!state.draft || !canWrite()) return;
  const edges = state.draft.edges || [];
  if (index < 0 || index >= edges.length) return;
  const removed = edges[index];
  pushHistory("删除连线");
  state.draft.edges = edges.filter((_, itemIndex) => itemIndex !== index);
  if (state.selectedEdgeKey === edgeKey(removed)) state.selectedEdgeKey = null;
  markDirty({ diagnostics: false });
  render();
  runDiagnostics();
  setToast("已删除连线", "ok");
}

function selectNode(id, { additive = false, focus = false, edge = null } = {}) {
  if (!state.draft) return;
  state.versionPrompt = null;
  state.selectedEdgeKey = edge || null;
  if (!id) {
    state.selectedNodeId = null;
    state.selectedNodeIds = new Set();
  } else if (additive) {
    if (state.selectedNodeIds.has(id)) {
      state.selectedNodeIds.delete(id);
      if (state.selectedNodeId === id) state.selectedNodeId = [...state.selectedNodeIds][0] || null;
    } else {
      state.selectedNodeIds.add(id);
      state.selectedNodeId = id;
    }
  } else {
    state.selectedNodeIds = new Set([id]);
    state.selectedNodeId = id;
  }
  if (state.selectedNodeId && !state.selectedNodeIds.has(state.selectedNodeId)) state.selectedNodeId = [...state.selectedNodeIds][0] || null;
  syncRouteSelection();
  if (focus && state.selectedNodeId) state.pendingFocus = `node-pill-${state.selectedNodeId}`;
  render();
}

function renderNodeConnections(node) {
  const edges = state.draft.edges || [];
  const incoming = edges.map((edge, index) => ({ edge, index })).filter(({ edge }) => edge.to === node.id);
  const outgoing = edges.map((edge, index) => ({ edge, index })).filter(({ edge }) => edge.from === node.id);
  const kind = nodePluginType(node);
  return h("section", { class: "node-connections", "data-testid": "node-connections" },
    h("div", { class: "section-title" }, h("h3", { text: "节点连线与兼容性" })),
    h("div", { class: "small muted", "data-testid": "node-connection-hint", text: kind === "source" ? "数据源：只输出记录流，不能接收上游。" : kind === "sink" ? "写入目标：只接收 1 路输入，无输出流；预览跳过（目标端零写入），逻辑计划发布暂不支持（T24/T29 范围）。" : kind === null ? "插件未安装，无法判断输入输出兼容性；连线和草稿会原样保留，由诊断提示安装插件。" : "处理插件：接收 1 路输入，输出记录流；可连接处理插件或写入目标。" }),
    h("div", { class: "connection-group", "data-testid": "node-incoming" },
      h("strong", { text: `上游输入（${incoming.length}）` }),
      incoming.length
        ? h("div", { class: "connection-rows" }, ...incoming.map(({ edge, index }) => {
          const from = nodeById(edge.from);
          return h("div", { class: "connection-row" },
            h("span", { class: "mono", text: from ? `${nodeDisplayName(from)}（${edge.from}）` : edge.from }),
            h("button", { class: "btn small danger", type: "button", "data-testid": `panel-edge-remove-${edge.from}-${edge.to}`, disabled: !canWrite(), onClick: () => removeEdgeAt(index) }, "移除连线"));
        }))
        : h("div", { class: "small muted", text: kind === "source" ? "数据源不需要上游。" : "暂无上游（悬空输入）：请从数据源或上游处理节点连接 1 路输入；处理插件也可先使用自带示例输入单独预览。" })),
    h("div", { class: "connection-group", "data-testid": "node-outgoing" },
      h("strong", { text: `下游输出（${outgoing.length}）` }),
      outgoing.length
        ? h("div", { class: "connection-rows" }, ...outgoing.map(({ edge }) => {
          const to = nodeById(edge.to);
          return h("div", { class: "connection-row" }, h("span", { class: "mono", text: to ? `${nodeDisplayName(to)}（${edge.to}）` : edge.to }), h("span", { class: "small muted", text: "目标输入 1 路" }));
        }))
        : h("div", { class: "small muted", text: kind === "sink" ? "写入目标作为流程终点，无下游输出。" : "暂无下游连线；可从此节点输出端口连接下游，或由下游节点选择本节点为上游。" })));
}

function renderNodePanel() {
  const node = selectedNode();
  if (!node) {
    return h("div", { class: "card empty-state", "data-testid": "no-node-selected" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("add", 32)),
      h("h2", { text: "选择插件，添加第一个节点" }),h("p",{class:"muted",text:"从数据源开始，再添加处理插件或行动插件。选中节点后可配置上游和预览数据。"}));
  }
  const detail = state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`) || null;
  const panel = h("article", { class: "card card-pad node-panel", "data-testid": "node-panel" });
  const summary = state.plugins.find((p) => p.id === node.plugin.id && p.version === node.plugin.version);
  const title = summary?.name || node.plugin.id;
  const versions = state.plugins.filter((p) => p.id === node.plugin.id && (p.enabled || p.version === node.plugin.version)).map((p) => p.version);
  if (!versions.includes(node.plugin.version)) versions.unshift(node.plugin.version);
  const versionSelect = h("select", { class: "input", "aria-label": "插件版本", "data-testid": "version-select", onChange: (event) => requestVersionSwitch(node, event.target.value) },
    ...versions.map((version) => h("option", { value: version, selected: version === node.plugin.version, text: state.plugins.some((p) => p.id === node.plugin.id && p.version === version) ? `v${version}` : `v${version}（未安装）` })));
  const head = h("div", { class: "panel-head" },
    h("div", { class: "row" }, pluginSymbol(detail?.type), h("h2", { text: title })),
    h("div", { class: "row" }, versionSelect,
      h("button", { class: "icon-button remove", title: "移除节点", "aria-label": "移除节点", "data-testid": "remove-node", onClick: () => removeNode(node.id) }, icon("delete"))));
  panel.appendChild(head);
  const io = nodeIo(node);
  panel.appendChild(h("dl", { class: "node-io", "data-testid": "node-io" },
    h("dt", { text: "输入" }), h("dd", { "data-testid": "node-io-input", text: detail ? (io.inputDescription || (io.inputs.length ? io.inputs.join(" / ") : "无")) : "插件未安装，输入说明不可用（原配置保留）" }),
    h("dt", { text: "输出" }), h("dd", { "data-testid": "node-io-output", text: detail ? (io.outputDescription || (io.outputs.length ? io.outputs.join(" / ") : "无")) : "插件未安装，输出说明不可用（原配置保留）" }),
    detail && io.compatibility ? [h("dt", { text: "兼容" }), h("dd", { "data-testid": "node-io-compat", text: io.compatibility })] : null));

  if (state.versionPrompt && state.versionPrompt.nodeId === node.id) panel.appendChild(renderVersionPrompt());

  if (!detail) {
    panel.appendChild(h("div", { class: "notice warn", "data-testid": "missing-plugin" },
      h("div", {}, h("strong", { text: "插件版本未安装。 " }), "表单描述不可用，配置保持原样且不会重置。请安装对应 id@version 后点击“刷新目录”，或在上方切换到已安装版本。" )));
    panel.appendChild(renderRawConfig(node));
    panel.appendChild(renderNodeConnections(node));
    return panel;
  }

  const sample = ensureSample(node, detail);
  const fields = detail.form?.fields || [];
  const form = h("div", { class: "form-grid", "data-testid": "plugin-form" });
  for (const field of fields) form.appendChild(renderField(node, field, sample));
  panel.appendChild(form);

  const unknownKeys = Object.keys(node.config || {}).filter((key) => !fields.some((field) => field.key === key));
  if (unknownKeys.length) {
    panel.appendChild(h("div", { class: "section-title" }, h("h3", { text: "草稿保留的未声明字段" })));
    panel.appendChild(h("div", { class: "unknown-box", "data-testid": "unknown-config" },
      h("div", { text: "这些字段不在当前表单描述中。草稿会原样保留；校验或预览时若插件不接受它们，会返回可定位的错误。" }),
      ...unknownKeys.map((key) => h("div", { class: "mono", text: `${key}: ${JSON.stringify(node.config[key])}` }))));
  }
  panel.appendChild(renderNodeConnections(node));

  panel.append(h("details", { class: "metadata" }, disclosureSummary({ text: "节点详情" }),
    h("div", { class: "mono" }, state.draft.id, " / ", node.id),
    h("div", { class: "mono" }, `${node.plugin.id}@${node.plugin.version}`),
    fields.map((field) => h("div", { class: "small" }, `${field.label} · ${field.key} · ${field.component}`))));
  const preview = h("section", { class: "card card-pad preview-column" },
    h("div", { class: "row between" }, h("h2", { text: "数据预览" }),
      h("button", { class: "btn primary", type: "button", id: "btn-preview", "data-testid": "preview-button", onClick: () => startPreview(node.id) }, icon("play"), h("span", { id: "preview-label", text: "运行预览" }))),
    renderSampleInput(node, detail, sample),
    h("div", { class: "preview-panel", id: "preview-container", "data-testid": "preview-panel" }));
  const setup = h("div", { class: "setup" }, panel, renderSettings(), nativeJobPanel(node, detail, summary),
    h("div", { class: "validation-block", id: "validation-summary", role: "status", "data-testid": "validation-summary" }),
    h("div", { class: "row" },
      h("button", { class: "btn ghost", id: "btn-validate", "data-testid": "validate-button", onClick: () => validateAndUpdate(node.id) }, icon("check"), h("span", { id: "validate-label", text: "校验配置" })),
      h("button", { class: "btn", id: "btn-place", "data-testid": "placement-button", onClick: () => validateAndUpdate(node.id, true) }, icon("dns"), "预览分配")));
  queueMicrotask(() => {
    updateValidationDom(node.id);
    updatePreviewDom(node.id);
    updateEditorButtons(node.id);
  });
  return h("div", { class: "workspace" }, setup, preview);
}

const priorities = { low: "低", normal: "普通", high: "高", critical: "紧急" };
const modes = { auto: "自动选择", required: "仅限指定节点", preferred: "优先指定节点" };

function algorithmName(ref) {
  return state.boot.algorithms.find((a) => a.id === ref.id && a.version === ref.version)?.name || ref.id;
}

function amount(unit) {
  return `${unit.slots} 槽 · ${unit.cpuMillis} mCPU · ${unit.memoryMiB} MiB`;
}

function policyText(policy) {
  const { placement, priority, algorithm, pool } = policy;
  const names = placement.workerIds?.join("、") || "";
  const tags = Object.entries(placement.labels || {}).map(([k,v]) => `${k}=${v}`).join(", ");
  return `${pool} · ${modes[placement.mode]} ${names}${tags ? " · " + tags : ""} · ${priorities[priority]}优先级 · ${algorithmName(algorithm)} v${algorithm.version}`;
}

// Real native executions use jobs.submit and never share the preview action,
// preview result store or preview validation. The server enforces role and pin.
function nativeJobPanel(node, detail, summary) {
  const source = detail.type === "source";
  if (!permitted("jobs.submit") || ![detail, summary].some(p => p?.permissions?.includes(source ? "rust-source-v1" : "rust-sink-v1"))) return null;
  const key = h("input", { class: "input mono", required: true, maxlength: 64, "data-testid": "native-input" });
  const timeout = h("input", { class: "input", type: "number", min: 1000, max: 86400000, required: true, value: 60000 });
  const approve = h("input", { type: "checkbox", required: true });
  const output = h("div", { class: "field wide", role: "status", "data-testid": "native-status" });
  const submit = h("button", { class: "btn primary", type: "submit", text: "提交作业", "data-testid": "native-submit" });
  const history = h("div", { class: "field wide" });
  function track(id, job) {
    const box = h("div", { class: "notice" });
    history.prepend(box);
    const refresh = async () => {
      if (!box.isConnected) return;
      try { show((await api.job(id)).result.resource); }
      catch (e) { box.replaceChildren(id, e.message, h("button", { class: "btn small", text: "刷新状态", onClick: refresh })); }
    };
    function show(record) {
      box.replaceChildren(h("div", { class: "mono", text: id }), h("strong", { text: previewStateLabel(record.state) }));
      if (record.reason) box.append(waitReasonText(record.reason));
      if (record.error) box.append(h("pre", { text: JSON.stringify(record.error, null, 2) }));
      if (record.result) renderResult(box, record.result);
      if (!isTerminal(record.state)) {
        if (record.run_id) box.append(h("button", { type: "button", class: "btn small danger", text: "取消作业", onClick: async () => {
          try { await api.cancelRun(record.run_id, "cancel-" + randomHex(12)); }
          catch (e) { output.textContent = e.message; }
        }}));
        setTimeout(refresh, 1500);
      }
    }
    if (job) show(job); else refresh();
  }
  const form = h("form", { class: "form-grid", onSubmit: async event => {
    event.preventDefault();
    if (!canWrite() || !validPolicy() || submit.disabled) return;
    const policy = structuredClone(state.draft.scheduling);
    if (policy.placement.mode !== "required" || policy.placement.workerIds?.length !== 1) {
      output.textContent = "请在调度设置中选择「仅限指定节点」，并指定一个 Worker。";
      return;
    }
    const jobId = "native-" + randomHex(12);
    const spec = { ...policy, jobId, timeoutMs: timeout.valueAsNumber,
      plugin: { id: node.plugin.id, version: node.plugin.version }, config: structuredClone(node.config || {}),
      operation: source ? "snapshot" : "apply", input: source ? { snapshotId: key.value.trim() } : { batch: key.value.trim() } };
    submit.disabled = true;
    approve.checked = false;
    output.textContent = "校验作业中…";
    let sent = false;
    try {
      await api.validate(spec);
      if (!form.isConnected) return;
      sent = true;
      const answer = await api.submit({ ...spec, requestId: jobId });
      output.textContent = "作业已提交";
      track(jobId, answer.result);
    } catch (e) {
      output.textContent = [e.code, e.path, e.message, sent ? "请核对作业状态后再操作。" : ""].filter(Boolean).join(" ");
      if (sent) track(jobId);
    } finally { submit.disabled = false; }
  }},
    h("label", { class: "field" }, source ? "快照标识" : "共享批次句柄", key),
    h("label", { class: "field" }, "作业时限（毫秒）", timeout),
    h("label", { class: "row" }, approve, source ? "确认执行并写入共享状态" : "确认写入目标"),
    submit, output);
  return h("details", { class: "card card-pad", "data-testid": "native-job" },
    disclosureSummary({ text: source ? "运行原生快照作业" : "执行原生写入作业" }),
    h("p", { class: "small muted", text: detail.description || summary?.description || "使用上方配置和调度策略执行作业。" }),
    form, history);
}

function validPolicy() {
  const form = document.getElementById("policy-form");
  if (!form || form.checkValidity()) return true;
  form.closest("details").open = true;
  form.reportValidity();
  return false;
}

function renderSettings(groupForm = null) {
  const policy = groupForm ? groupForm.scheduling : state.draft.scheduling;
  const owner = groupForm || state;
  const { placement, perUnit } = policy;
  const summary = h("span", { class: "small muted", "data-testid": "policy-summary" });
  const resources = h("span", { class: "small muted" });
  const form = h("form", { id: "policy-form", class: "form-grid", onSubmit: (e) => e.preventDefault() });
  const field = (key, title, control, wide = false) => {
    control.id = `policy-${key}`;
    control.dataset.testid = control.id;
    form.append(h("div", { class: wide ? "field wide" : "field" }, h("label", { for: control.id, text: title }), control));
    return control;
  };
  const input = (value, attrs = {}) => h("input", { class: "input", value, ...attrs });
  const select = (items, value) => h("select", {}, Object.entries(items).map(([id, name]) => h("option", { value: id, selected: value === id, text: name })));
  const pool = field("pool", "资源池", input(policy.pool, { required: true, list: "pools", maxlength: 64 }));
  form.append(h("datalist", { id: "pools" }, [...new Set(state.nodes.map((n) => n.resources?.pool).filter(Boolean))].map((value) => h("option", { value }))));
  const mode = field("mode", "执行范围", select(modes, placement.mode));
  const ids = field("workers", "Worker（逗号分隔）", input(placement.workerIds?.join(", ") || "", { placeholder: "输入节点 ID 或在下方选择" }), true);
  const choices = h("div", { class: "row" });
  const hint = h("span", { class: "small muted" });
  ids.parentElement.append(choices, hint);
  const labels = field("labels", "匹配标签", input(owner.policyLabels ?? Object.entries(placement.labels || {}).map(([k,v]) => k + "=" + v).join(", "), { placeholder: "如 zone=east, tier=dev" }), true);
  const sizing = h("div", { class: "row between wide" }, h("h3", { text: groupForm ? "每个分片和插件作业的资源" : "每单元资源 · 1 个单元" }),
    h("button", { type: "button", class: "btn ghost small", text: "恢复推荐值", onClick: () => {
      for (const [key, control] of Object.entries(numbers)) control.value = state.boot.schedulingDefaults.perUnit[key];
      sync(true);
    } }));
  form.append(sizing);
  const numbers = {};
  const specs = h("div", { class: "specs wide" });
  for (const [key, title, max] of [["slots", "槽位", 8], ["cpuMillis", "CPU (m)", 1000000], ["memoryMiB", "内存 (MiB)", 1048576]]) {
    numbers[key] = field(key, title, input(perUnit[key], { type: "number", required: true, min: 1, max, step: 1 }));
    specs.append(numbers[key].parentElement);
  }
  form.append(specs);
  const priority = field("priority", "排队优先级", select(Object.fromEntries(state.boot.priorities.map(({id}) => [id, priorities[id]])), policy.priority));
  const algorithms = state.boot.algorithms;
  const keyOf = (a) => a.id + "@" + a.version;
  const algorithm = field("algorithm", "分配算法", select(Object.fromEntries(algorithms.map((a) => [keyOf(a), `${a.name} v${a.version}`])), keyOf(policy.algorithm)));
  const rule = h("div", { class: "small muted wide" });
  form.append(rule);
  const timeout = groupForm && field("timeout", "单次插件时限 (ms)", input(policy.timeoutMs ?? 60000,
    { type: "number", required: true, min: 1000, max: 86400000, step: 1 }));
  const identifier = /^[A-Za-z0-9._-]{1,64}$/;
  const split = (value) => value.trim() ? value.split(/[,，]/).map((s) => s.trim()) : [];
  function sync(changed) {
    const auto = mode.value === "auto";
    ids.parentElement.hidden = auto;
    ids.disabled = auto;
    const workers = auto ? [] : split(ids.value);
    ids.setCustomValidity(auto || (workers.length && workers.length <= 64 && workers.every((v) => identifier.test(v)) && new Set(workers).size === workers.length) ? "" : "请指定 1 到 64 个不重复的节点 ID");
    pool.setCustomValidity(identifier.test(pool.value) ? "" : "请输入有效的资源池名称");
    const pairs = split(labels.value).map((entry) => entry.split("=").map((s) => s.trim()));
    const tags = Object.fromEntries(pairs);
    const valid = pairs.length <= 8 && Object.keys(tags).length === pairs.length && pairs.every((pair) => pair.length === 2 && pair.every((v) => identifier.test(v)));
    labels.setCustomValidity(valid ? "" : "请填写最多 8 个不同的 标签=值，用逗号分隔");
    hint.textContent = mode.value === "required" ? "指定节点不可用时等待" : "指定节点不可用时可用同池备选";
    const eligible = state.nodes.filter((n) => n.resources?.pool === pool.value && Object.entries(tags).every(([key,value]) => n.resources.labels?.[key] === value));
    choices.replaceChildren(...eligible.map((n) => h("button", { class: "node-pill", type: "button", "aria-pressed": String(workers.includes(n.id)), text: n.id,
      onClick: () => {
        ids.value = (workers.includes(n.id) ? workers.filter((id) => id !== n.id) : [...workers, n.id]).join(", ");
        sync(true);
        [...choices.children].find((b) => b.textContent === n.id)?.focus();
      } })));
    const selected = algorithms.find((a) => keyOf(a) === algorithm.value);
    rule.textContent = selected?.description || "算法版本不可用";
    if (changed) {
      if (!groupForm) pushHistory("修改运行设置", { coalesce: "scheduling" });
      policy.pool = pool.value;
      placement.mode = mode.value;
      placement.workerIds = workers;
      owner.policyLabels = labels.value;
      if (valid) placement.labels = tags;
      for (const [key, control] of Object.entries(numbers)) perUnit[key] = control.valueAsNumber;
      policy.priority = priority.value;
      if (selected) policy.algorithm = { id: selected.id, version: selected.version };
      if (groupForm) {
        policy.timeoutMs = timeout.valueAsNumber;
        state.syncFormDirty = true;
      } else {
        markDirty();
        state.validations.clear();
        for (const item of state.draft.nodes) invalidateForEdit(item.id);
      }
    }
    summary.textContent = policyText(policy);
    resources.textContent = form.querySelector(":invalid") ? "请检查运行设置" : amount(perUnit);
  }
  form.addEventListener("input", () => sync(true));
  sync(false);
  return h("details", { class: "card settings", open: owner.settingsOpen, onToggle: (e) => { if (e.target.isConnected) owner.settingsOpen = e.target.open; } },
    h("summary", { "data-testid": "settings-toggle" }, icon("tune"), h("span", {}, h("h3", { text: "运行设置" }), summary, resources), disclosureIcon()),
    form);
}

function shortage(free, unit) {
  if (!free) return "";
  return [["slots","槽"],["cpuMillis","mCPU"],["memoryMiB","MiB"]]
    .filter(([key]) => free[key] < unit[key])
    .map(([key, label]) => `缺 ${unit[key] - free[key]} ${label}`).join("、");
}

function candidatesView(result, expanded) {
  const rows = (result.candidates || []).map((c) => {
    const reason = c.reason === "insufficient_resources" ? shortage(c.free, result.normalized.perUnit)
      : c.reason ? waitReasonText(c.reason) : "可用";
    return h("div", { class: "candidate" }, h("strong", { text: c.worker }), " · ", reason,
      c.free && h("div", { class: "small muted", text: "剩余 " + amount(c.free) }));
  });
  return h("details", { open: expanded, "data-testid": "candidates" },
    disclosureSummary({ text: `候选节点 ${rows.length} · ${formatTime(result.snapshotAtMs)}` }), rows);
}

function blockedView(job) {
  return job.blocked?.nodes?.map((n) => h("div", { class: "small", text: n.worker + " " + shortage(n.free, job.perUnit) }));
}

const QUEUE_PAGE_SIZE = 25;
function saveQueueCursors() {
  try { sessionStorage.setItem("flowra-studio-queue-cursors", JSON.stringify(state.queueCursors)); } catch { /* session only */ }
}
function loadQueueCursors() {
  try {
    const raw = sessionStorage.getItem("flowra-studio-queue-cursors");
    if (!raw) return;
    const parsed = JSON.parse(raw);
    for (const [key, value] of Object.entries(parsed || {})) {
      if (/^[1-9][0-9]*$/.test(key) && Number.isFinite(value)) state.queueCursors[key] = value;
    }
  } catch { /* session only */ }
}
function queueNavigate(page, cursor) {
  state.queueCursors[page] = cursor;
  saveQueueCursors();
  const target = routeHash("queue", { cursor: page > 1 ? cursor : null, page });
  if (location.hash !== target) replaceHash(target);
  state.currentHash = location.hash || "#/";
  state.route = parseRoute();
  updateNav();
  renderQueue();
}
async function renderQueue() {
  const page = Math.max(1, state.route.page || 1);
  const cursor = state.route.cursor && /^[0-9]+$/.test(state.route.cursor)
    ? Number(state.route.cursor)
    : (state.queueCursors[page] ?? 0);
  state.queueCursors[page] = cursor;
  saveQueueCursors();
  const body = h("div", { class: "stack", role: "status", text: "正在读取队列…" });
  const refresh = h("button", { class: "btn", type: "button", "data-testid": "queue-refresh", onClick: () => renderQueue() }, icon("refresh"), "刷新");
  viewEl.replaceChildren(h("div", { class: "page-head" },
    h("div", {}, h("h1", { text: "调度队列" }), h("p", { class: "page-subtitle", text: "按实际尝试顺序查看等待调度的运行任务（作业）；分页位置保存在地址中。" })),
    h("div", { class: "head-actions" }, refresh)), body);
  try {
    const { result } = await api.queue(cursor);
    if (!body.isConnected) return;
    body.replaceChildren(h("p", { class: "muted", text: `${result.total} 个等待作业 · ${formatTime(result.snapshotAtMs)}` }));
    if (!result.total) {
      body.append(h("div", { class: "card empty-state", "data-testid": "queue-empty" }, h("div", { class: "empty-icon" }, icon("check")), h("h2", { text: "暂无等待作业" })));
      return;
    }
    const tbody = h("tbody");
    for (const job of result.items) {
      tbody.appendChild(h("tr", { "data-testid": "queue-job" },
        h("td", { class: "mono", text: "#" + job.position }),
        h("td", { class: "mono", text: job.job_id }),
        h("td", {}, h("span", { class: "badge warn", text: `已等待 ${Math.floor(job.waitedMs / 1000)} 秒` })),
        h("td", {}, h("div", { text: waitReasonText(job.reason) }), blockedView(job)),
        h("td", {},
          h("div", { class: "muted" }, policyText(job), ` · 当前优先级 ${priorities[job.effectivePriority]} · ${job.units} × ${amount(job.perUnit)}`),
          h("details", { class: "queue-detail" },
            disclosureSummary({ text: "运行详情" }),
            h("pre", { text: JSON.stringify(job, null, 2) })))));
    }
    body.append(h("div", { class: "data-table-wrap" },
      h("table", { class: "data-table" },
        h("caption", { class: "sr-only", text: "等待调度的作业列表" }),
        h("thead", {}, h("tr", {}, h("th", { text: "位置" }), h("th", { text: "作业" }), h("th", { text: "等待" }), h("th", { text: "等待原因" }), h("th", { text: "策略、优先级与资源" }))),
        tbody)));
    const nextCursor = result.nextCursor;
    const hasNext = Boolean(nextCursor);
    const navRow = h("nav", { class: "pager", "aria-label": "调度队列分页" },
      h("span", { class: "pager-info", "data-testid": "pager-info", text: `第 ${page} 页 · 每页最多 ${QUEUE_PAGE_SIZE} 项 · 查看位置 ${cursor}` }),
      h("div", { class: "pager-controls" },
        h("button", { type: "button", class: "btn small", "data-testid": "pager-prev", disabled: page <= 1,
          onClick: () => queueNavigate(page - 1, state.queueCursors[page - 1] ?? 0), text: "上一页" }),
        h("button", { type: "button", class: "btn small", "data-testid": "pager-next", disabled: !hasNext,
          onClick: () => queueNavigate(page + 1, Number(nextCursor)), text: "下一页" })));
    body.append(navRow);
  } catch (error) {
    if (!body.isConnected) return;
    body.replaceChildren(errorNotice(error, {
      title: "读取调度队列失败",
      testId: "queue-error",
      object: "等待调度的作业队列",
      impact: "无法查看等待作业顺序与等待原因；已运行作业不受影响。",
      next: "确认 Coordinator 与当前会话可用后点击“重试”。",
      retry: () => renderQueue(),
    }));
  }
}

function renderVersionPrompt() {
  const prompt = state.versionPrompt;
  const lines = [];
  if (prompt.diff.added.length) lines.push(h("div", {}, h("strong", { text: "新增字段：" }), prompt.diff.added.join("、")));
  if (prompt.diff.removed.length) lines.push(h("div", {}, h("strong", { text: "移除字段（草稿仍保留原值）：" }), prompt.diff.removed.join("、")));
  if (prompt.diff.changed.length) lines.push(h("div", {}, h("strong", { text: "类型或默认值变化：" }), prompt.diff.changed.join("、")));
  if (!lines.length) lines.push(h("div", { text: "两个版本的表单字段描述相同。" }));
  return h("div", { class: "notice warn", "data-testid": "version-prompt" },
    h("div", { class: "grow" },
      h("strong", { text: `切换到 v${prompt.to}？` }),
      h("div", { class: "small", text: "请先确认配置影响；切换后草稿保留原始配置与未识别字段，不会静默重置。" }),
      ...lines),
    h("div", { class: "row" },
      h("button", { class: "btn small primary", type: "button", "data-testid": "confirm-version-switch", onClick: confirmVersionSwitch, text: "确认切换" }),
      h("button", { class: "btn small", type: "button", onClick: cancelVersionSwitch, text: "取消" })));
}

async function requestVersionSwitch(node, version) {
  if (version === node.plugin.version) return;
  try {
    const detail = await getPluginDetail({ id: node.plugin.id, version });
    const current = await getPluginDetail(node.plugin);
    if (!detail) {
      setToast("插件版本未安装：对象：目标插件版本；影响：无法切换版本；下一步：由管理员安装并启用版本、确认 Worker 已注册后刷新目录。", "error");
      render();
      return;
    }
    const oldFields = new Map(((current && current.form && current.form.fields) || []).map((field) => [field.key, field]));
    const newFields = new Map(((detail.form && detail.form.fields) || []).map((field) => [field.key, field]));
    const diff = { added: [], removed: [], changed: [] };
    for (const key of newFields.keys()) if (!oldFields.has(key)) diff.added.push(key);
    for (const [key, field] of oldFields) {
      if (!newFields.has(key)) diff.removed.push(key);
      else if (JSON.stringify(field) !== JSON.stringify(newFields.get(key))) diff.changed.push(key);
    }
    state.versionPrompt = { nodeId: node.id, from: node.plugin.version, to: version, diff };
    render();
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "目标插件版本",
      impact: "未切换到新版本，草稿保留当前插件版本与配置。",
      next: "核对插件版本是否已安装并启用，刷新目录后重试。",
    }) });
  }
}

function confirmVersionSwitch() {
  const prompt = state.versionPrompt;
  const node = state.draft?.nodes.find((item) => item.id === prompt?.nodeId);
  if (!prompt || !node) return;
  pushHistory("切换插件版本");
  node.plugin.version = prompt.to;
  state.versionPrompt = null;
  state.validations.delete(node.id);
  resetPreview(node.id);
  markDirty();
  render();
  setToast(`已切换到 v${prompt.to}；保存草稿后保留该版本选择。`, "ok");
}

function cancelVersionSwitch() {
  state.versionPrompt = null;
  render();
}

function fieldValue(field, config) {
  if (Object.prototype.hasOwnProperty.call(config, field.key)) return config[field.key];
  if (Object.prototype.hasOwnProperty.call(field, "default") && field.default !== null && field.default !== undefined) return field.default;
  return "";
}

function displayText(value) {
  if (value === null || value === undefined) return "";
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function sampleFromState(node) {
  return state.samples.get(node.id);
}

function sampleValue(sample) {
  const text = sample?.text?.trim() || "{}";
  return JSON.parse(text);
}

function columnOptions(node, sample) {
  try {
    const value = sampleValue(sample);
    const records = Array.isArray(value) ? value : Array.isArray(value?.records) ? value.records : [];
    const first = records.find((record) => record && typeof record === "object" && !Array.isArray(record));
    return first ? Object.keys(first) : [];
  } catch {
    return [];
  }
}

function ensureSample(node, detail) {
  if (!state.samples.has(node.id)) {
    const operation = detail.kind === "source" || detail.type === "source" ? "discover" : "transform";
    let input = {};
    if (detail.type === "transform") {
      const record = { id: 1, name: "  Ada  ", text: "  sample text  " };
      for (const field of detail.form?.fields || []) {
        if (field.component === "column-select") {
          const selected = node.config?.[field.key];
          if (typeof selected === "string" && selected && !(selected in record)) record[selected] = "  sample  ";
        }
      }
      input = { records: [record] };
    }
    state.samples.set(node.id, { text: JSON.stringify(input, null, 2), operation });
  }
  return state.samples.get(node.id);
}

function fieldPathMatches(errorPath, key) {
  return errorPath === `/config/${key}` || errorPath.startsWith(`/config/${key}/`);
}

function fieldErrorFor(nodeId, key) {
  const validation = state.validations.get(nodeId);
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  if (!validation || validation.status !== "error" || !node) return null;
  const errorPath = validation.error.path || "";
  if (fieldPathMatches(errorPath, key)) return validation.error;
  // Host form validation points at /input/records/<i>/<selected-column>. Map
  // that back to the column-select field that selected the missing column.
  if (errorPath.startsWith("/input/records/")) {
    const parts = errorPath.split("/");
    const column = decodePointer(parts[4] || "");
    const detail = state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`);
    const field = (detail?.form?.fields || []).find((item) => item.key === key);
    if (field?.component === "column-select" && node.config?.[key] === column) return validation.error;
  }
  return null;
}

function decodePointer(text) {
  return text.replace(/~1/g, "/").replace(/~0/g, "~");
}

function renderField(node, field, sample) {
  const value = fieldValue(field, node.config || {});
  const wrapper = h("div", { class: "field", "data-field": field.key });
  const label = h("label", { for: `field-${node.id}-${field.key}` },
    field.label || field.key,
    field.required ? h("span", { class: "req", title: "必填", text: "*" }) : null);
  const hint = h("div", { class: "hint" });
  const errorSlot = h("div", { class: "field-error", "data-error-for": field.key, role: "alert" });
  let control;
  const id = `field-${node.id}-${field.key}`;
  const commit = (valueToStore, { remove = false } = {}) => {
    pushHistory("修改配置", { coalesce: `config:${node.id}:${field.key}` });
    if (remove) delete node.config[field.key];
    else node.config[field.key] = valueToStore;
    markDirty();
    invalidateForEdit(node.id);
  };
  if (field.component === "select") {
    control = choiceField(field, id, `field-${field.key}`, value ?? field.default, commit);
  } else if (field.component === "text") {
    control = h("input", { class: "input", id, type: "text", value: displayText(value), "data-testid": `field-${field.key}`, onInput: (event) => commit(event.target.value) });
  } else if (field.component === "number") {
    control = h("input", { class: "input", id, type: "number", step: "any", value: value === "" || value === null || value === undefined ? "" : String(value), "data-testid": `field-${field.key}`, onInput: (event) => {
      const raw = event.target.value;
      if (raw === "") commit(null, { remove: true });
      else { const number = Number(raw); commit(Number.isFinite(number) ? number : raw); }
    } });
  } else if (field.component === "column-select") {
    const options = columnOptions(node, sample);
    const current = typeof value === "string" ? value : "";
    control = h("select", { id, "data-testid": `field-${field.key}`, "data-field-key": field.key, onChange: (event) => commit(event.target.value) },
      h("option", { value: "", selected: !current, text: "请选择上游字段…" }),
      ...options.map((option) => h("option", { value: option, selected: current === option, text: option })),
      current && !options.includes(current) ? h("option", { value: current, selected: true, text: `${current}（上游不存在）` }) : null);
  } else if (field.component === "secret-ref") {
    control = h("input", { class: "input", id, type: "text", value: displayText(value), disabled: true, placeholder: "凭证库尚未启用", "data-testid": `field-${field.key}` });
    hint.textContent = "凭证库尚未启用。";
  } else {
    control = h("input", { class: "input", id, type: "text", value: displayText(value), "data-testid": `field-${field.key}`, onInput: (event) => commit(event.target.value) });
  }
  errorSlot.id = id + "-error";
  control.setAttribute("aria-describedby", errorSlot.id);
  control.setAttribute("aria-required", String(Boolean(field.required)));
  wrapper.appendChild(label);
  wrapper.appendChild(control);
  wrapper.appendChild(hint);
  wrapper.appendChild(errorSlot);
  return wrapper;
}

function refreshColumnSelects(nodeId) {
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  const detail = state.pluginDetails.get(`${node?.plugin.id}@${node?.plugin.version}`);
  if (!node || !detail) return;
  const sample = sampleFromState(node);
  const columns = columnOptions(node, sample);
  const selects = viewEl.querySelectorAll("select[data-field-key]");
  for (const select of selects) {
    const key = select.dataset.fieldKey;
    const field = (detail.form?.fields || []).find((item) => item.key === key);
    if (!field) continue;
    const current = node.config?.[key] ?? field.default ?? "";
    const options = [...columns];
    if (current && !options.includes(current)) options.push(current);
    select.replaceChildren(
      h("option", { value: "", selected: !current, text: "请选择上游字段…" }),
      ...options.map((option) => h("option", { value: option, selected: String(current) === option, text: option }))
    );
  }
}

function renderSampleInput(node, detail, sample) {
  const operationId = `operation-${node.id}`;
  const operation = sample.operation || "discover";
  const operationRow = detail.type === "source"
    ? h("div", { class: "row", style: null },
        h("label", { for: operationId, class: "small muted", text: "数据源操作" }),
        h("select", { id: operationId, "data-testid": "source-operation", onChange: (event) => { sample.operation = event.target.value; invalidateForEdit(node.id); } },
          h("option", { value: "discover", selected: operation === "discover", text: "discover · 发现模式" }),
          h("option", { value: "read", selected: operation === "read", text: "read · 读取一页" })))
    : null;
  const textarea = h("textarea", { id: "sample-input", "aria-label": "示例输入 JSON", "data-testid": "sample-input", spellcheck: "false", onInput: (event) => {
    sample.text = event.target.value;
    refreshColumnSelects(node.id);
    invalidateForEdit(node.id);
  } });
  textarea.value = sample.text;
  return h("div", { class: "field wide" },
    operationRow,
    h("label", { for: "sample-input" }, "示例输入", h("span", { class: "small muted", text: "仅本次使用" })), textarea);
}

function renderRawConfig(node) {
  const pre = h("pre", { "data-testid": "raw-config", text: JSON.stringify(node.config || {}, null, 2) });
  return h("div", {}, h("div", { class: "section-title" }, h("h3", { text: "已保留的原始配置" })), pre);
}

function currentSampleFor(node, detail) {
  return ensureSample(node, detail);
}

function buildJobSpec(node, detail, sample, { forPreview = false } = {}) {
  const input = sampleValue(sample);
  const plugin = { id: node.plugin.id, version: node.plugin.version };
  const spec = { ...structuredClone(state.draft.scheduling), plugin, config: node.config || {}, input };
  spec.operation = detail.type === "source" ? (sample.operation || "discover") : "transform";
  if (!forPreview) spec.jobId = `validate-${randomHex(12)}`;
  return spec;
}

function invalidateForEdit(nodeId) {
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  if (!node) return;
  state.validations.delete(nodeId);
  const previous = state.previews.get(nodeId);
  if (previous && (isTerminal(previous.status) || previous.status === "error")) resetPreview(nodeId);
  else if (previous) previous.stale = true;
  updateValidationDom(nodeId);
  updatePreviewDom(nodeId);
  updateEditorButtons(nodeId);
}

function resetPreview(nodeId) {
  const current = state.previews.get(nodeId);
  if (current) clearPreviewTimer(current);
  state.previews.delete(nodeId);
}

function clearPreviewTimer(preview) {
  if (preview && preview.timer) clearTimeout(preview.timer);
}

function clearAllPreviews() {
  for (const preview of state.previews.values()) clearPreviewTimer(preview);
  state.previews.clear();
}

function setValidationError(nodeId, error) {
  state.validations.set(nodeId, { status: "error", error: { code: error.code || "error", path: error.path, message: error.message } });
  updateValidationDom(nodeId);
  updateEditorButtons(nodeId);
}

async function validateAndUpdate(nodeId, expanded = false) {
  if (!validPolicy()) return false;
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  if (!node) return false;
  let detail;
  try { detail = await getPluginDetail(node.plugin); } catch (error) { setValidationError(nodeId, error); return false; }
  if (!detail) { setValidationError(nodeId, { code: "plugin_not_found", message: `目录中没有 ${node.plugin.id}@${node.plugin.version}，请安装并刷新目录。` }); return false; }
  const sample = currentSampleFor(node, detail);
  let spec;
  try { spec = buildJobSpec(node, detail, sample); } catch (error) { setValidationError(nodeId, { code: "invalid_input", path: "/input", message: "示例输入不是合法 JSON。" }); return false; }
  const check = { status: "checking" };
  state.validations.set(nodeId, check);
  updateValidationDom(nodeId);
  updateEditorButtons(nodeId);
  try {
    const response = await (expanded ? api.placement : api.validate)(spec);
    if (state.validations.get(nodeId) !== check) return false;
    state.validations.set(nodeId, { status: "ok", result: response.result, expanded });
    updateValidationDom(nodeId);
    updateEditorButtons(nodeId);
    return true;
  } catch (error) {
    if (state.validations.get(nodeId) !== check) return false;
    state.validations.set(nodeId, { status: "error", error: { code: error.code, path: error.path, message: error.message } });
    updateValidationDom(nodeId);
    updateEditorButtons(nodeId);
    return false;
  }
}

function waitReasonText(reason) {
  return {
    offline: "节点离线",
    outside_selection: "不在指定范围内",
    queue_full: "队列已满，请释放资源后重试",
    plugin_unavailable: "没有在线 Worker 注册这个插件版本。请在 Worker 执行 reload。",
    placement_unavailable: "指定节点离线，等待重新连接。",
    insufficient_resources: "单个节点资源不足，等待释放。",
    pool_unavailable: "所选资源池没有在线 Worker。",
    capability_unavailable: "缺少所需能力。",
    labels_unavailable: "没有满足标签约束的在线 Worker。",
    exchange_peer_unavailable: "缺少互信且满足约束的对端 Worker。",
    no_available_worker: "当前没有在线 Worker。",
    preferred_unavailable: "首选节点不可用，已选用同池备选。",
    preferred_insufficient_resources: "首选节点资源不足，已选用同池备选。",
  }[reason] || `当前等待原因：${reason || "未知"}。`;
}

function previewStateLabel(status) {
  return {
    submitting: "提交中",
    Pending: "等待调度",
    Reserving: "预留资源",
    Starting: "启动中",
    Running: "运行中",
    Completed: "已完成",
    Failed: "失败",
    Cancelled: "已取消",
    error: "提交失败",
    query_error: "查询失败",
  }[status] || status || "未知";
}

function statusBadgeTone(stateName) {
  if (stateName === "Completed") return "ok";
  if (stateName === "Failed") return "danger";
  if (stateName === "Cancelled") return "muted";
  if (stateName === "Pending" || stateName === "Reserving" || stateName === "Starting" || stateName === "Running") return "warn";
  if (stateName === "error" || stateName === "query_error") return "danger";
  return "info";
}

function updateValidationDom(nodeId) {
  if (selectedNode()?.id !== nodeId) return;
  const summary = document.getElementById("validation-summary");
  const validation = state.validations.get(nodeId);
  if (summary) {
    summary.hidden = false;
    summary.className = "validation-block";
    summary.replaceChildren();
    if (!validation || (validation.status === "ok" && state.previews.has(nodeId) && !validation.expanded)) {
      summary.hidden = true;
    } else if (validation.status === "checking") {
      summary.appendChild(h("span", {}, h("span", { class: "spin" }), " 正在校验配置与当前调度约束…"));
    } else if (validation.status === "ok") {
      const result = validation.result || {};
      const expected = result.assignments?.[0];
      summary.classList.add(result.wouldStart ? "ok" : "waiting");
      summary.append(h("div", { class: "row" }, h("strong", { text: "校验通过" }),
        expected ? `预计分配给 ${expected.worker}` : waitReasonText(result.waitReason)),
        expected?.fallback ? waitReasonText(expected.fallback) : "",
        candidatesView(result, validation.expanded));
    } else {
      const error = validation.error || {};
      const node = state.draft?.nodes.find((item) => item.id === nodeId);
      const pluginRef = node?.plugin ? `${node.plugin.id}@${node.plugin.version}` : nodeId;
      const known = ERROR_GUIDANCE[error.code] || {};
      const g = errorGuidance(error, {
        object: `节点 ${pluginRef}`,
        impact: known.impact || "当前节点配置未通过校验，无法运行预览；尚未写入目标。",
        next: known.next || "按标出的字段修正配置后重新校验；字段错误会标在对应输入框。",
      });
      summary.classList.add("error");
      summary.appendChild(h("div", { class: "code-line" }, h("span", { class: "badge danger", text: g.code }), error.path ? h("code", { text: error.path }) : null,
        copyCodeButton(g.code)));
      summary.appendChild(h("div", { class: "small", text: g.message || g.next }));
      summary.appendChild(errorFacts(g, { compact: true }));
    }
  }
  const wrappers = viewEl.querySelectorAll(".field[data-field]");
  for (const wrapper of wrappers) {
    const key = wrapper.dataset.field;
    const error = fieldErrorFor(nodeId, key);
    wrapper.querySelector("input,select")?.setAttribute("aria-invalid", String(Boolean(error)));
    wrapper.classList.toggle("invalid", Boolean(error));
    const slot = wrapper.querySelector(`[data-error-for="${CSS.escape(key)}"]`);
    if (slot) {
      const fg = error ? errorGuidance(error, {
        object: `字段 ${key}`,
        impact: "此字段未通过校验；尚未写入目标。",
        next: ERROR_GUIDANCE[error.code]?.fieldNext || ERROR_GUIDANCE[error.code]?.next || "修正后重新校验。",
      }) : null;
      slot.textContent = fg
        ? `${fg.code}${fg.path ? ` · ${fg.path}` : ""}${fg.message ? ` — ${fg.message}` : ""} · 对象：${fg.object}；影响：${fg.impact}；下一步：${fg.next}`
        : "";
      if (error) slot.setAttribute("role", "alert"); else slot.removeAttribute("role");
    }
  }
}

function updateEditorButtons(nodeId) {
  if (selectedNode()?.id !== nodeId) return;
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  const detail = node ? state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`) : null;
  const validateButton = document.getElementById("btn-validate");
  const previewButton = document.getElementById("btn-preview");
  const validation = state.validations.get(nodeId);
  const preview = state.previews.get(nodeId);
  const placementButton = document.getElementById("btn-place");
  if (placementButton) placementButton.disabled = !detail || validation?.status === "checking";
  if (validateButton) {
    validateButton.disabled = !detail || validation?.status === "checking";
    validateButton.setAttribute("aria-busy", validation?.status === "checking" ? "true" : "false");
    const label = document.getElementById("validate-label");
    if (label) label.textContent = validation?.status === "checking" ? "校验中…" : "校验配置";
  }
  if (previewButton) {
    const active = preview && !isTerminal(preview.status) && preview.status !== "error";
    previewButton.disabled = detail?.type === "sink" || !canWrite() || validation?.status === "checking" || !detail || validation?.status === "error" || preview?.status === "submitting" || Boolean(active);
    previewButton.setAttribute("aria-busy", active ? "true" : "false");
    const label = document.getElementById("preview-label");
    if (label) label.textContent = active ? "预览进行中…" : "运行预览";
    previewButton.title = detail?.type === "sink" ? "写入目标不支持预览" : validation?.status === "error"
      ? "当前配置未通过校验；请修正标出的字段后重新校验。"
      : active
        ? "已有预览作业正在执行或等待；可等待 Worker 恢复、刷新状态或取消。"
        : "";
  }
}

function updatePreviewDom(nodeId) {
  if (selectedNode()?.id !== nodeId) return;
  const container = document.getElementById("preview-container");
  if (!container) return;
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  if (!node) { container.replaceChildren(); return; }
  const preview = state.previews.get(nodeId);
  const head = h("div", { class: "preview-head" }, h("h3", { text: "输出" }), h("span", { class: "badge info", text: "只读 · 无目标写入" }));
  const body = h("div", { class: "preview-body" });
  if (!preview) {
    body.append(h("div", { class: "empty-result" }, icon("table"), "暂无结果"));
  } else if (preview.status === "submitting") {
    body.appendChild(h("div", { class: "notice", text: "正在提交预览作业…" }));
  } else if (preview.status === "error") {
    body.appendChild(errorNotice(preview.error || { code: "preview_failed" }, {
      title: "预览作业未提交",
      testId: "preview-error",
      object: `节点 ${node.plugin.id}@${node.plugin.version}`,
      impact: "没有返回预览结果，目标未被写入。",
      next: "按错误提示修正配置或示例输入后重试预览。",
    }));
    body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "重试预览" })));
  } else if (preview.status === "query_error") {
    body.appendChild(errorNotice({ code: preview.error?.code || "preview_query_failed", message: preview.error?.message || "未知错误" }, {
      title: "查询预览状态失败",
      testId: "preview-query-error",
      object: `预览作业 ${preview.jobId || "—"}`,
      impact: "页面无法确认预览是否完成，未改写目标。",
      next: "稍后点击“刷新状态”重新查询；如持续失败再重试预览或核对 Worker。",
    }));
    body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small", type: "button", onClick: () => { refreshPreview(nodeId); }, text: "刷新状态" })));
  } else {
    const job = preview.job || {};
    const stateName = job.state || preview.status;
    const tone = statusBadgeTone(stateName);
    const meta = h("div", { class: "preview-meta" },
      h("span", { class: `badge ${tone}`, "data-testid": "preview-status", text: previewStateLabel(stateName) }),
      job.assignments?.map((a) => h("strong", { text: a.worker })),
      preview.stale && h("span", { class: "badge warn", text: "修改前的预览" }));
    body.append(meta);
    if (job.perUnit) {
      const assigned = job.assignments?.[0];
      const expected = preview.estimate?.assignments?.[0];
      if (assigned && expected && assigned.worker !== expected.worker) {
        body.append(h("div", { class: "notice warn", text: `试算时为 ${expected.worker}，执行时按最新资源重新分配给 ${assigned.worker}。` }));
      }
      body.append(h("span", { class: "small muted", text: amount(job.perUnit) }),
        assigned?.fallback ? h("div", { class: "small", text: waitReasonText(assigned.fallback) }) : "",
        h("details", { class: "job-details" }, disclosureSummary({ text: "运行详情" }),
          preview.estimate && candidatesView(preview.estimate, false),
          h("p", {}, policyText(job)),
          h("div", { class: "mono" }, job.job_id, " / ", job.run_id, " · 代次 ", job.generation)));
    }
    if (!isTerminal(stateName)) {
      body.appendChild(h("div", { class: "notice warn preview-wait", "data-testid": "preview-wait" },
        stateName === "Pending" ? waitReasonText(job.reason) : previewStateLabel(stateName),
        blockedView(job), stateName === "Pending" && h("a", { href: "#/queue", text: "查看队列" })));
      body.appendChild(h("div", { class: "actions-row" },
        h("button", { class: "btn small", type: "button", "data-testid": "refresh-preview", onClick: () => refreshPreview(nodeId), text: "刷新状态" }),
        job.run_id && permitted("jobs.cancel") ? h("button", { class: "btn small danger", type: "button", onClick: () => cancelPreview(nodeId), text: "取消预览" }) : null));
    } else if (stateName === "Completed") {
      renderResult(body, job.result);
    } else if (stateName === "Failed") {
      const error = job.error || {};
      body.appendChild(errorNotice({ ...error, code: error.code || "plugin_failed" }, {
        title: "预览作业失败",
        testId: "preview-error",
        object: `预览作业 ${job.job_id || job.run_id || "—"} · 节点 ${node.plugin.id}@${node.plugin.version}`,
        impact: "未返回预览结果，目标未被写入；预览作业已结束。",
        next: "核对插件配置、Worker 授权与日志后调整配置并重试预览。",
      }));
      body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "重试预览" })));
    } else if (stateName === "Cancelled") {
      body.appendChild(h("div", { class: "notice", text: "预览已取消，资源已释放。" }));
      body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "再次预览" })));
    }
    if (job.result && stateName === "Completed") {
      body.appendChild(h("details", {}, disclosureSummary({ text: "查看原始结果 JSON" }), h("pre", { text: JSON.stringify(job.result, null, 2) })));
    }
  }
  const wasOpen = container.querySelector(".job-details")?.open;
  container.replaceChildren(head, body);
  const info = container.querySelector(".job-details");
  if (info && wasOpen) info.open = true;
}

function renderResult(container, result) {
  if (!result || typeof result !== "object") {
    container.appendChild(h("div", { class: "notice", text: "插件返回了空结果。" }));
    return;
  }
  if (Array.isArray(result.schema)) {
    container.appendChild(h("h4", { text: "发现的模式" }));
    const wrap = h("div", { class: "result-table-wrap" });
    const table = h("table", { "data-testid": "preview-schema-table" }, h("thead", {}, h("tr", {}, h("th", { text: "列名" }), h("th", { text: "类型" }), h("th", { text: "可空" }))));
    const tbody = h("tbody");
    for (const column of result.schema) {
      tbody.appendChild(h("tr", {}, h("td", { class: "mono", text: displayText(column.name) }), h("td", { text: displayText(column.type) }), h("td", { text: column.nullable === true ? "是" : column.nullable === false ? "否" : "—" })));
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    container.appendChild(wrap);
    if (Array.isArray(result.records)) renderRecords(container, result.records);
    return;
  }
  if (Array.isArray(result.records)) {
    renderRecords(container, result.records);
    const extras = [];
    if ("next" in result) extras.push(`next = ${displayText(result.next)}`);
    if ("done" in result) extras.push(`done = ${String(result.done)}`);
    if (extras.length) container.appendChild(h("div", { class: "small muted", text: extras.join(" · ") }));
    return;
  }
  container.appendChild(h("pre", { text: JSON.stringify(result, null, 2) }));
}

function renderRecords(container, records) {
  const limit = 100;
  const shown = records.slice(0, limit);
  if (records.length > limit) container.appendChild(h("div", { class: "notice warn", text: `结果共 ${records.length} 条，页面仅显示前 ${limit} 条；完整响应仍受 Worker 32 KiB 上限约束。` }));
  if (shown.length === 0) {
    container.appendChild(h("div", { class: "empty-state small", text: "本次预览没有返回记录。" }));
    return;
  }
  const columns = [];
  for (const record of shown) {
    if (record && typeof record === "object" && !Array.isArray(record)) {
      for (const key of Object.keys(record)) if (!columns.includes(key)) columns.push(key);
    }
  }
  if (!columns.length) {
    container.appendChild(h("pre", { text: JSON.stringify(shown, null, 2) }));
    return;
  }
  const table = h("table", { "data-testid": "preview-result-table" }, h("thead", {}, h("tr", {}, ...columns.map((column) => h("th", { class: "mono", text: column })))));
  const tbody = h("tbody");
  for (const record of shown) {
    tbody.appendChild(h("tr", {}, ...columns.map((column) => {
      const value = record && typeof record === "object" ? record[column] : undefined;
      return h("td", { class: value !== null && typeof value === "object" ? "mono" : "", text: displayText(value) });
    })));
  }
  table.appendChild(tbody);
  container.appendChild(h("div", { class: "result-table-wrap" }, table));
  container.appendChild(h("div", { class: "small muted", text: `显示 ${shown.length} 条${records.length > shown.length ? `，共 ${records.length} 条` : ""}。` }));
}

async function startPreview(nodeId) {
  const node = state.draft?.nodes.find((item) => item.id === nodeId);
  if (!node) return;
  const current = state.previews.get(nodeId);
  if (current && ["submitting", "Pending", "Reserving", "Starting", "Running"].includes(current.status)) return;
  let detail;
  try { detail = await getPluginDetail(node.plugin); } catch (error) { setPreviewError(nodeId, error); return; }
  if (!detail) { setPreviewError(nodeId, { code: "plugin_not_found", path: "/plugin", message: `目录中没有 ${node.plugin.id}@${node.plugin.version}，请安装并刷新目录。` }); return; }
  const sample = currentSampleFor(node, detail);
  let spec;
  try { spec = buildJobSpec(node, detail, sample, { forPreview: true }); } catch (error) {
    state.validations.set(nodeId, { status: "error", error: { code: "invalid_input", path: "/input", message: "示例输入不是合法 JSON。" } });
    updateValidationDom(nodeId);
    return;
  }
  const estimate = state.validations.get(nodeId)?.result;
  const validationOk = await validateAndUpdate(nodeId);
  if (!validationOk || !canWrite()) return;
  const requestId = `studio-${randomHex(12)}`;
  setPreview(nodeId, { status: "submitting", requestId });
  updateValidationDom(nodeId);
  try {
    const response = await api.preview({ ...spec, requestId });
    const pending = state.previews.get(nodeId);
    if (pending?.requestId !== requestId) return;
    const job = response.result;
    const preview = { estimate, stale: pending.stale, status: job.state, job, jobId: job.job_id, runId: job.run_id, requestId, error: null, timer: null };
    state.previews.set(nodeId, preview);
    updatePreviewDom(nodeId);
    updateEditorButtons(nodeId);
    if (!isTerminal(job.state)) schedulePreviewPoll(nodeId, job.job_id);
    else if (job.state === "Failed") markPreviewFailure(nodeId, job);
  } catch (error) {
    if (state.previews.get(nodeId)?.requestId === requestId) setPreviewError(nodeId, error);
  }
}

function setPreviewError(nodeId, error) {
  resetPreview(nodeId);
  state.previews.set(nodeId, { status: "error", error: { code: error.code, path: error.path, message: error.message }, timer: null });
  if (error.kind === "invalid" && error.path) {
    state.validations.set(nodeId, { status: "error", error: { code: error.code, path: error.path, message: error.message } });
    updateValidationDom(nodeId);
  }
  updatePreviewDom(nodeId);
  updateEditorButtons(nodeId);
}

function setPreview(nodeId, preview) {
  const old = state.previews.get(nodeId);
  if (old) clearPreviewTimer(old);
  state.previews.set(nodeId, { ...preview, timer: null });
  updatePreviewDom(nodeId);
  updateEditorButtons(nodeId);
}

function schedulePreviewPoll(nodeId, jobId) {
  const preview = state.previews.get(nodeId);
  if (!preview || preview.jobId !== jobId) return;
  clearPreviewTimer(preview);
  preview.timer = setTimeout(() => pollPreview(nodeId, jobId), 500);
}

async function pollPreview(nodeId, jobId) {
  const preview = state.previews.get(nodeId);
  if (!preview || preview.jobId !== jobId) return;
  try {
    const response = await api.job(jobId);
    const job = response.result.resource;
    const current = state.previews.get(nodeId);
    if (!current || current.jobId !== jobId) return;
    if (current.status === job.state && current.job?.reason === job.reason && !isTerminal(job.state)
        && JSON.stringify(current.job?.blocked) === JSON.stringify(job.blocked)) {
      schedulePreviewPoll(nodeId, jobId);
      return;
    }
    current.job = job;
    current.status = job.state;
    current.error = null;
    if (isTerminal(job.state)) {
      current.timer = null;
      if (job.state === "Failed") markPreviewFailure(nodeId, job);
      updatePreviewDom(nodeId);
      updateEditorButtons(nodeId);
      renderNodeStripRefresh();
    } else {
      updatePreviewDom(nodeId);
      updateEditorButtons(nodeId);
      schedulePreviewPoll(nodeId, jobId);
    }
  } catch (error) {
    const current = state.previews.get(nodeId);
    if (!current || current.jobId !== jobId) return;
    current.status = "query_error";
    current.error = { code: error.code, message: error.message || error.code };
    updatePreviewDom(nodeId);
    updateEditorButtons(nodeId);
  }
}

async function refreshPreview(nodeId) {
  const preview = state.previews.get(nodeId);
  if (!preview?.jobId) return;
  clearPreviewTimer(preview);
  preview.status = preview.job?.state || preview.status;
  await pollPreview(nodeId, preview.jobId);
}

function markPreviewFailure(nodeId, job) {
  const error = job.error || {};
  if (error && error.path) {
    state.validations.set(nodeId, { status: "error", error: { code: error.code || "plugin_error", path: error.path, message: error.message } });
    updateValidationDom(nodeId);
  }
}

async function cancelPreview(nodeId) {
  const preview = state.previews.get(nodeId);
  if (!preview?.runId) return;
  try {
    await api.cancelRun(preview.runId, `studio-cancel-${randomHex(12)}`);
    clearPreviewTimer(preview);
    preview.status = preview.job?.state || preview.status;
    await pollPreview(nodeId, preview.jobId);
    setToast("已请求取消预览作业", "ok");
  } catch (error) {
    setToast(errorBannerText(error, {
      object: "当前预览作业",
      impact: "取消请求未完成，预览作业可能仍在等待或运行。",
      next: "点击“刷新状态”核对预览作业状态，再决定是否重试取消。",
    }), "error");
  }
}

function renderNodeStripRefresh() {
  if (!state.draft || state.route.view !== "builder") return;
  updateCanvasPositionsInPlace();
  updateSelectionInPlace();
  refreshCanvasWorkflowMarks();
  updateCanvasErrorMarks();
  updateCanvasToolbar();
}

async function removeNode(nodeId) {
  if (!state.draft) return;
  if (!nodeById(nodeId)) return;
  state.selectedNodeIds = new Set([nodeId]);
  state.selectedNodeId = nodeId;
  state.selectedEdgeKey = null;
  deleteSelection();
}

async function addPluginNode(pluginSummary) {
  try {
    let detail = await getPluginDetail(pluginSummary);
    if (!detail) detail = await getPluginDetail({ id: pluginSummary.id, version: pluginSummary.version });
    if (!detail) throw new ApiError({ code: "plugin_not_found", message: "插件版本不在目录中。" });
    if (!state.draft) {
      const created = await api.createDraft({ name: `${pluginPresentation(pluginSummary).displayName} 草稿`, nodes: [], edges: [] });
      openDraft(created.result);
      state.dirty = false;
      state.validations.clear();
      clearAllPreviews();
    }
    pushHistory("添加节点");
    const existing = new Set(state.draft.nodes.map((node) => node.id));
    let id = nodeIdFor("node");
    while (existing.has(id)) id = nodeIdFor("node");
    const index = state.draft.nodes.length;
    const node = {
      id,
      plugin: { id: detail.id, version: detail.version },
      config: {},
      position: { x: 40 + (index % 4) * 220, y: 40 + Math.floor(index / 4) * 130 },
    };
    state.draft.nodes.push(node);
    state.selectedNodeId = id;
    state.selectedNodeIds = new Set([id]);
    state.selectedEdgeKey = null;
    state.samples.delete(id);
    state.validations.delete(id);
    resetPreview(id);
    state.versionPrompt = null;
    state.dirty = true;
    state.editRevision++;
    updateSaveState();
    const saved = await saveDraft({ manual: false, auto: false });
    if (!saved) {
      syncRouteSelection();
      state.pendingFocus = `node-pill-${id}`;
      render();
      return;
    }
    syncRouteSelection();
    state.pendingFocus = `node-pill-${id}`;
    render();
    runDiagnostics();
    refreshPublishedPlans();
    setToast(`已添加节点 ${pluginPresentation(pluginSummary).displayName} v${pluginSummary.version}`, "ok");
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "草稿中的新节点",
      impact: "节点未添加，草稿保持原样。",
      next: "确认插件版本仍已安装并启用、目录已刷新后重试添加节点。",
    }) });
    render();
  }
}

/* ------------------------------ Drafts ------------------------------ */

async function deleteDraft(draft) {
  if (!canWrite()) return;
  const confirmed = await confirmDialog({
    title: "删除草稿",
    description: `删除草稿「${draft.name}」？草稿及未保存的修改无法恢复。已发布计划和运行记录将保留。`,
    confirmLabel: "删除草稿",
    cancelLabel: "取消",
    tone: "danger",
    testId: "delete-draft-dialog",
  });
  if (!confirmed) return;
  try {
    await api.deleteDraft(draft);
    if (state.draft?.id === draft.id) {
      clearAllPreviews();
      state.draft = state.selectedNodeId = state.versionPrompt = null;
      state.dirty = false;
      state.samples.clear();
      state.validations.clear();
    }
    state.drafts = state.drafts.filter(d => d.id !== draft.id);
    render();
    setToast("草稿已删除", "ok");
  } catch (e) {
    if (e.code === "draft_conflict") {
      await refreshDrafts().catch(() => {});
      render();
    }
    setBanner({ tone: "error", text: errorBannerText(e, {
      object: `草稿「${draft.name || draft.id}」`,
      impact: "草稿未删除，服务端与页面可能已不一致。",
      next: e.code === "draft_conflict" ? "刷新草稿列表核对最新修订后再决定是否删除。" : "刷新草稿列表确认状态后重试删除。",
    }) });
  }
}

const DRAFT_PAGE_SIZE = 12;
function draftsListUrl() {
  return routeHash("drafts", { q: state.draftsQuery, page: state.draftsPage });
}
function draftsSessionToUrl() {
  const target = draftsListUrl();
  if (location.hash !== target) replaceHash(target);
  state.currentHash = location.hash || "#/";
  state.route = parseRoute();
  updateNav();
}
function draftMatchesQuery(draft) {
  const query = state.draftsQuery.trim().toLowerCase();
  if (!query) return true;
  return [draft.name, draft.id].filter(Boolean).join(" ").toLowerCase().includes(query);
}
function renderDraftsBody(container) {
  const filtered = state.drafts.filter(draftMatchesQuery);
  const totalEl = viewEl.querySelector('[data-testid="drafts-total"]');
  if (totalEl) {
    const totalText = `共 ${filtered.length} 个草稿`;
    if (totalEl.textContent !== totalText) totalEl.textContent = totalText;
  }
  const pages = Math.max(1, Math.ceil(filtered.length / DRAFT_PAGE_SIZE));
  const page = Math.min(Math.max(1, state.draftsPage), pages);
  if (page !== state.draftsPage) {
    state.draftsPage = page;
    draftsSessionToUrl();
  }
  const slice = filtered.slice((page - 1) * DRAFT_PAGE_SIZE, page * DRAFT_PAGE_SIZE);
  const focused = document.activeElement;
  const focusTestId = focused && container.contains(focused) ? focused.dataset.testid : null;
  const parts = [];
  if (!state.drafts.length) {
    parts.push(h("div", { class: "card empty-state", "data-testid": "drafts-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("article", 32)),
      h("h2", { text: "还没有草稿" }),
      h("p", { text: "从插件目录添加节点开始搭建数据流程，草稿会保留节点配置与修订。" }),
      h("div", { class: "actions" }, h("button", { class: "btn primary", type: "button", onClick: newDraft, "data-testid": "new-draft", text: "新建草稿" }))));
  } else if (!filtered.length) {
    parts.push(h("div", { class: "card empty-state", "data-testid": "drafts-no-match" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("search", 32)),
      h("h2", { text: "没有匹配的草稿" }),
      h("p", { text: "调整搜索关键词，或清空搜索查看全部草稿。" }),
      h("div", { class: "actions" }, h("button", { class: "btn", type: "button", "data-testid": "drafts-clear-search",
        onClick: () => { state.draftsQuery = ""; state.draftsPage = 1; draftsSessionToUrl(); render(); }, text: "清空搜索" }))));
  } else {
    const list = h("div", { class: "draft-list", "data-testid": "draft-list" });
    for (const draft of slice) {
      list.appendChild(h("article", { class: "card draft-card", "data-testid": `draft-card-${draft.id}` },
        h("div", { class: "row between" }, h("h3", { text: draft.name }), h("span", { class: "badge", text: `修订 ${draft.revision}` })),
        h("div", { class: "meta" }, icon("article"), h("span", { text: `${draft.nodeCount} 个节点` })),
        h("p", { class: "small muted", text: `最近更新：${formatTime(draft.updatedAtMs)}` }),
        h("div", { class: "card-actions" },
          canWrite() && h("button", { class: "btn ghost small remove", "aria-label": "删除草稿 " + draft.name,
            "data-testid": "delete-draft-" + draft.id, onClick: () => deleteDraft(draft) }, icon("delete"), "删除"),
          h("a", { class: "btn primary small", href: routeHash("builder", { draftId: draft.id }), "data-testid": `open-draft-${draft.id}`, text: "打开草稿" }))));
    }
    parts.push(list);
    const pagerNode = pager({
      page, total: filtered.length, pageSize: DRAFT_PAGE_SIZE, label: "草稿分页",
      onPage: (next) => { state.draftsPage = next; draftsSessionToUrl(); renderDraftsBody(container); },
    });
    if (pagerNode) parts.push(pagerNode);
  }
  container.replaceChildren(...parts);
  if (focusTestId) container.querySelector(`[data-testid="${focusTestId}"]`)?.focus({ preventScroll: true });
}
function renderDrafts() {
  viewEl.appendChild(h("div", { class: "page-head" },
    h("div", {},
      h("h1", { text: "草稿" }),
      h("p", { class: "page-subtitle", text: "草稿保存节点配置与修订；搜索和分页保存在地址中。" })),
    h("div", { class: "head-actions" },
      h("button", { class: "btn", type: "button", onClick: async () => { await refreshDrafts(); render(); }, text: "刷新" }),
      h("button", { class: "btn primary", type: "button", onClick: newDraft, "data-testid": "new-draft", text: "新建草稿" }))));
  const body = h("div", { class: "stack", "data-testid": "drafts-body" });
  if (state.drafts.length) {
    viewEl.appendChild(h("div", { class: "filter-bar drafts-toolbar" },
      h("label", { class: "filter-search" }, icon("search"),
        h("input", { type: "search", value: state.draftsQuery, placeholder: "搜索草稿名称或 ID",
          "aria-label": "搜索草稿", "data-testid": "drafts-search",
          onInput: (event) => {
            state.draftsQuery = event.target.value;
            state.draftsPage = 1;
            draftsSessionToUrl();
            renderDraftsBody(body);
          } })),
      h("span", { class: "list-count muted small", "data-testid": "drafts-total", text: `共 ${state.drafts.length} 个草稿` })));
  }
  viewEl.appendChild(body);
  renderDraftsBody(body);
}

/* ------------------------------- Nodes ------------------------------- */

const NODE_PAGE_SIZE = 12;
function nodesListUrl() {
  return routeHash("nodes", { status: state.nodesStatus !== "all" ? state.nodesStatus : null, q: state.nodesQuery, page: state.route.view === "nodes" ? state.route.page : 1, includeOffline: state.nodesIncludeOffline });
}
function nodesSessionToUrl(page = 1) {
  const target = routeHash("nodes", { status: state.nodesStatus !== "all" ? state.nodesStatus : null, q: state.nodesQuery, page, includeOffline: state.nodesIncludeOffline });
  if (location.hash !== target) replaceHash(target);
  state.currentHash = location.hash || "#/";
  state.route = parseRoute();
  updateNav();
}
function nodeMatchesQuery(node) {
  const query = state.nodesQuery.trim().toLowerCase();
  if (!query) return true;
  const resources = node.resources || {};
  const plugins = (resources.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`);
  const labels = Object.entries(resources.labels || {}).map(([key, value]) => `${key}:${value}`);
  return [node.id, resources.pool, ...plugins, ...labels, ...(resources.capabilities || [])]
    .filter(Boolean).join(" ").toLowerCase().includes(query);
}
function nodeIsOnline(node) {
  return node.online !== false && node.status !== "offline";
}
function renderNodesBody(container) {
  let filtered = state.nodes.filter(nodeMatchesQuery);
  if (state.nodesStatus === "online") filtered = filtered.filter(nodeIsOnline);
  const pages = Math.max(1, Math.ceil(filtered.length / NODE_PAGE_SIZE));
  const page = Math.min(Math.max(1, state.route.page || 1), pages);
  if (page !== state.route.page) nodesSessionToUrl(page);
  const slice = filtered.slice((page - 1) * NODE_PAGE_SIZE, page * NODE_PAGE_SIZE);
  const focused = document.activeElement;
  const focusTestId = focused && container.contains(focused) ? focused.dataset.testid : null;
  const parts = [];
  if (!state.nodes.length) {
    parts.push(h("div", { class: "card empty-state", "data-testid": "nodes-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("dns", 32)),
      h("h2", { text: "暂无在线 Worker" }),
      h("p", { text: "启动 Worker 后刷新节点" })));
    container.replaceChildren(...parts);
    return;
  }
  if (!filtered.length) {
    parts.push(h("div", { class: "card empty-state", "data-testid": "nodes-no-match" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("search", 32)),
      h("h2", { text: "没有匹配的 Worker" }),
      h("p", { text: "调整搜索关键词或状态筛选查看全部节点。" }),
      h("div", { class: "actions" }, h("button", { class: "btn", type: "button", "data-testid": "nodes-clear-filter",
        onClick: () => { state.nodesQuery = ""; state.nodesStatus = "all"; nodesSessionToUrl(1); render(); }, text: "清空筛选" }))));
    container.replaceChildren(...parts);
    return;
  }
  const grid = h("div", { class: "nodes-grid", "data-testid": "nodes-grid" });
  const listHash = (location.hash || "#/nodes").startsWith("#/nodes") ? (location.hash || "#/nodes") : nodesListUrl();
  for (const node of slice) {
    const resources = node.resources || {};
    const plugins = resources.plugins || [];
    const labels = resources.labels || {};
    const capabilities = resources.capabilities || [];
    const online = nodeIsOnline(node);
    const detailHref = routeHash("node", { workerId: node.id, back: listHash });
    const openDetail = () => { location.hash = detailHref; };
    const statusBadge = online
      ? h("span", { class: "badge ok", "data-testid": `node-status-${node.id}` }, icon("check", 14), h("span", { text: "在线" }))
      : h("span", { class: "badge muted", "data-testid": `node-status-${node.id}` }, icon("warning", 14), h("span", { text: "离线" }));
    const lastUpdateText = node.lastSeenAtMs
      ? `最后更新 ${formatTime(node.lastSeenAtMs)}`
      : (online ? "最后更新 —" : "最后更新时间未知");
    const metrics = h("div", { class: "metric-row" },
      h("span", { class: "metric" }, "槽位 ", h("strong", { text: String(resources.slots ?? "—") })),
      h("span", { class: "metric" }, "CPU ", h("strong", { text: `${resources.cpuMillis ?? "—"}m` })),
      h("span", { class: "metric" }, "内存 ", h("strong", { text: `${resources.memoryMiB ?? "—"} MiB` })));
    grid.appendChild(h("article", {
      class: "card node-card clickable", "data-testid": `node-card-${node.id}`,
      onClick: (event) => { if (!event.target.closest("a, button, details, summary, input, select")) openDetail(); },
    },
      h("div", { class: "node-head" },
        h("div", { class: "node-identity" }, h("span", { class: "node-avatar", "aria-hidden": "true" }, icon("dns", 20)),
          h("h3", { class: "mono" }, h("a", { class: "node-title-link", href: detailHref, "data-testid": `node-link-${node.id}`, text: node.id }))),
        statusBadge),
      h("div", { class: `node-last-update small ${online ? "muted" : "node-offline-text"}`, "data-testid": `node-last-update-${node.id}`, text: lastUpdateText }),
      metrics,
      node.execution?.transfer && transferDiagnostics(node),
      h("dl", { class: "kv" },
        h("dt", { text: "资源池" }), h("dd", { text: resources.pool || "—" }),
        h("dt", { text: "标签" }), h("dd", { class: "chip-list" }, ...(Object.entries(labels).length ? Object.entries(labels).map(([key, value]) => h("span", { class: "badge", text: `${key}:${value}` })) : [h("span", { class: "muted", text: "无" })])),
        h("dt", { text: "能力" }), h("dd", { class: "chip-list" }, ...(capabilities.length ? capabilities.map((cap) => h("span", { class: "badge accent", text: cap })) : [h("span", { class: "muted", text: "无" })]))),
      h("div", { class: "node-plugins" },
        h("span", { class: "node-plugins-label", title: "已注册表示目录版本可调度，不等于 Worker 运行时已加载；运行时加载与卸载由后续插件中心验证。",
          text: "已注册插件 " + plugins.length + " / " + (state.boot.limits.maxWorkerPlugins ?? 16) }),
        h("div", { class: "chip-list" }, ...(plugins.length ? plugins.map((plugin) => h("span", { class: "badge info mono", title: `摘要 ${plugin.digest}`, text: `${plugin.id}@${plugin.version}` })) : [h("span", { class: "muted", text: "尚未注册插件" })]))),
      h("details", {}, disclosureSummary({ text: "会话详情" }),
        h("div", { class: "mono", text: `${node.session} · seq ${node.seq}` })),
      h("div", { class: "node-card-cta row between" },
        h("span", { class: "muted small", text: "打开独立 Worker 详情" }),
        h("a", { class: "btn small", href: detailHref, "data-testid": `node-open-${node.id}`, "aria-label": `打开 Worker ${node.id} 详情` }, "查看详情", icon("arrow-right", 14)))
    ));
  }
  parts.push(h("div", { class: "list-toolbar" }, h("span", { class: "muted small", text: `共 ${filtered.length} 个 Worker` })));
  parts.push(grid);
  const pagerNode = pager({
    page, total: filtered.length, pageSize: NODE_PAGE_SIZE, label: "Worker 分页",
    onPage: (next) => { nodesSessionToUrl(next); renderNodesBody(container); },
  });
  if (pagerNode) parts.push(pagerNode);
  container.replaceChildren(...parts);
  if (focusTestId) container.querySelector(`[data-testid="${focusTestId}"]`)?.focus({ preventScroll: true });
}
function renderNodes() {
  viewEl.appendChild(h("div", { class: "page-head" },
    h("div", {},
      h("h1", { text: "集群节点" }),
      h("p", { class: "page-subtitle", text: "Worker（工作节点）注册状态与资源快照；已注册不等于运行时已加载。搜索、状态筛选和分页保存在地址中。" })),
    h("div", { class: "head-actions" },
      h("button", { class: "btn", type: "button", onClick: async () => { await refreshNodes(); render(); }, "data-testid": "refresh-nodes", text: state.nodesLoading ? "刷新中…" : "刷新节点" }))));
  if (state.nodesError) {
    viewEl.appendChild(errorNotice(state.nodesError, {
      title: "读取节点失败",
      testId: "nodes-error",
      object: "集群 Worker 节点列表",
      impact: "无法显示 Worker 注册状态、资源与插件快照；既有节点不会被改动。",
      next: "确认 Coordinator 可访问后点击“重试”或“刷新节点”。",
      hint: "请确认 Coordinator 可访问，然后重试刷新。",
      retry: async () => { await refreshNodes(); render(); },
    }));
  }
  if (state.nodesLoading) {
    viewEl.appendChild(h("div", { class: "card card-pad muted", text: "正在读取节点…" }));
    return;
  }
  if (state.nodes.length) {
    viewEl.appendChild(h("div", { class: "filter-bar" },
      h("div", { class: "filter-tabs", role: "group", "aria-label": "筛选 Worker 状态" },
        h("button", { type: "button", "aria-pressed": String(state.nodesStatus === "all"), "data-testid": "nodes-filter-all",
          onClick: () => { state.nodesStatus = "all"; nodesSessionToUrl(1); render(); } }, "全部", h("span", { text: String(state.nodes.length) })),
        h("button", { type: "button", "aria-pressed": String(state.nodesStatus === "online"), "data-testid": "nodes-filter-online",
          onClick: () => { state.nodesStatus = "online"; nodesSessionToUrl(1); render(); } }, "在线", h("span", { text: String(state.nodes.filter(nodeIsOnline).length) }))),
      h("label", { class: "filter-search" }, icon("search"),
        h("input", { type: "search", value: state.nodesQuery, placeholder: "搜索 Worker、资源池或插件版本",
          "aria-label": "搜索 Worker", "data-testid": "nodes-search",
          onInput: (event) => {
            state.nodesQuery = event.target.value;
            nodesSessionToUrl(1);
            renderNodesBody(body);
          } })),
      h("label", { class: "inline-check", title: "包含最近断开且仍在本 Coordinator 有界目录中的 Worker" },
        h("input", { type: "checkbox", checked: state.nodesIncludeOffline, "data-testid": "nodes-include-offline",
          onChange: async (event) => {
            state.nodesIncludeOffline = event.target.checked;
            nodesSessionToUrl(1);
            await refreshNodes();
            render();
          } }),
        h("span", { text: "包含离线" }))));
  }
  const body = h("div", { class: "stack", "data-testid": "nodes-body" });
  viewEl.appendChild(body);
  renderNodesBody(body);
}

const transferSamples = new Map();
function transferDiagnostics(node) {
  const sample = node.execution.transfer;
  const previous = transferSamples.get(node.id);
  const comparable = previous && previous.session === node.session && sample.backpressure >= previous.count;
  const delta = comparable ? sample.backpressure - previous.count : null;
  transferSamples.set(node.id, { session: node.session, count: sample.backpressure });
  if (transferSamples.size > 1024) transferSamples.delete(transferSamples.keys().next().value);
  const busy = delta === null ? sample.backpressure > 0 : delta > 0;
  return h("section", { class: busy ? "notice warn" : "notice", "aria-label": "直传诊断" },
    h("div", {}, h("strong", { text: "直传背压累计 " + sample.backpressure + " 次" }),
      h("div", { text: `在途 ${sample.inFlightBytes} B · 峰值 ${sample.peakInFlightBytes} B · 已发送 ${sample.remoteBytes} B · 失败 ${sample.failures} 次` }),
      h("span", { text: delta === null ? "下次刷新将比较本会话的背压增量。" : node.id + " 较上次刷新新增 " + delta + " 次背压。" }),
      busy && h("span", { text: "检查接收端读取速度及网络。" })));
}

/* --------------------------- Worker detail (T04) --------------------------- */

const NODE_TABS = [
  { id: "overview", label: "概览", icon: "gauge" },
  { id: "resources", label: "资源", icon: "activity" },
  { id: "plugins", label: "插件", icon: "plug" },
  { id: "tasks", label: "任务", icon: "list" },
  { id: "events", label: "日志与事件", icon: "file-text" },
  { id: "config", label: "配置", icon: "shield" },
  { id: "maintenance", label: "维护", icon: "wrench" },
];
const NODE_TAB_IDS = NODE_TABS.map((tab) => tab.id);
const NODE_TASK_PAGE_SIZE = 6;
const NODE_EVENT_PAGE_SIZE = 10;
const NODE_POLL_MS = 5000;
const NODE_JOB_STATES = {
  Pending: ["等待调度", "muted"], Reserving: ["预留中", "info"], Starting: ["启动中", "info"],
  Running: ["运行中", "accent"], Recovering: ["恢复中", "warn"], Cancelling: ["取消中", "warn"],
  Cancelled: ["已取消", "muted"], Completed: ["已完成", "ok"], Failed: ["失败", "danger"],
};

function svgEl(tag, attrs = {}, ...children) {
  const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attrs || {})) {
    if (value === null || value === undefined || value === false) continue;
    el.setAttribute(key, value === true ? "" : String(value));
  }
  const append = (child) => {
    if (child === null || child === undefined || child === false) return;
    if (Array.isArray(child)) child.forEach(append);
    else if (child instanceof Node) el.appendChild(child);
    else el.appendChild(document.createTextNode(String(child)));
  };
  children.forEach(append);
  return el;
}

function formatBytes(value, digits = 1) {
  if (value === null || value === undefined || !Number.isFinite(Number(value))) return "暂无数据";
  let bytes = Number(value);
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let index = 0;
  while (Math.abs(bytes) >= 1024 && index < units.length - 1) { bytes /= 1024; index += 1; }
  return `${index === 0 ? Math.round(bytes) : bytes.toFixed(digits)} ${units[index]}`;
}
function formatRate(value) {
  if (value === null || value === undefined || !Number.isFinite(Number(value))) return "暂无数据";
  return `${formatBytes(value, 1)}/s`;
}
function formatPercent(value) {
  if (value === null || value === undefined || !Number.isFinite(Number(value))) return "暂无数据";
  return `${Number(value).toFixed(1)}%`;
}
function formatElapsedMs(ms) {
  if (ms === null || ms === undefined || !Number.isFinite(Number(ms))) return "暂无数据";
  const total = Math.max(0, Math.floor(Number(ms) / 1000));
  if (total < 60) return `${total} 秒`;
  const minutes = Math.floor(total / 60);
  if (minutes < 60) return `${minutes} 分 ${total % 60} 秒`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours} 小时 ${minutes % 60} 分`;
  return `${Math.floor(hours / 24)} 天 ${hours % 24} 小时`;
}
function formatRelative(ms) {
  if (!ms) return "暂无数据";
  const delta = Math.max(0, Date.now() - Number(ms));
  if (delta < 2000) return "刚刚";
  if (delta < 60000) return `${Math.floor(delta / 1000)} 秒前`;
  if (delta < 3600000) return `${Math.floor(delta / 60000)} 分钟前`;
  if (delta < 86400000) return `${Math.floor(delta / 3600000)} 小时前`;
  return `${Math.floor(delta / 86400000)} 天前`;
}
function nodeIsOnlineDetail(detail) { return Boolean(detail) && detail.online !== false && detail.status !== "offline"; }
function nodeBackHref() {
  const back = state.route.back || "";
  return back && ["#/nodes", "#/job", "#/connection", "#/sync", "#/alerts", "#/events", "#/home", "#/plugin"].some((prefix) => back.startsWith(prefix)) ? back : routeHash("nodes");
}
function nodeBackLabel() {
  const back = state.route.back || "";
  if (back.startsWith("#/alerts")) return "返回告警详情";
  if (back.startsWith("#/events")) return "返回事件检索";
  if (back.startsWith("#/home")) return "返回运维工作台";
  if (back.startsWith("#/job")) return "返回作业详情";
  if (back.startsWith("#/connection")) return "返回数据连接";
  if (back.startsWith("#/sync")) return "返回同步任务";
  if (back.startsWith("#/plugin")) return "返回插件版本详情";
  return "返回集群节点";
}
function nodeTabHref(tab, extras = {}) {
  const route = state.route;
  const isTasks = tab === "tasks";
  const keepAt = tab === "resources" || tab === "events";
  return routeHash("node", {
    workerId: state.nodeId || route.workerId,
    tab,
    back: nodeBackHref(),
    plugin: tab === "plugins" ? (extras.plugin !== undefined ? extras.plugin : route.plugin) : null,
    jobId: isTasks ? (extras.jobId !== undefined ? extras.jobId : route.jobId) : null,
    atMs: keepAt ? (extras.atMs !== undefined ? extras.atMs : route.atMs) : null,
    page: isTasks ? (extras.page ?? (route.tab === "tasks" ? route.page : 1)) : 1,
  });
}

function stopNodePoll() {
  if (state.nodePollTimer) { clearTimeout(state.nodePollTimer); state.nodePollTimer = null; }
}

function scheduleNodePoll() {
  stopNodePoll();
  if (state.route.view !== "node" || !state.nodeId || state.expired) return;
  state.nodePollTimer = setTimeout(async () => {
    state.nodePollTimer = null;
    await pollNodeLive();
    if (state.route.view === "node" && state.nodeId && !state.expired) scheduleNodePoll();
  }, NODE_POLL_MS);
}

async function loadNodeRoute(generation, { force = false } = {}) {
  const id = state.route.workerId;
  if (!id) {
    state.nodeError = null;
    state.node = null;
    state.nodeLoading = false;
    state.nodeSkeletonVisible = false;
    return;
  }
  if (!/^[A-Za-z0-9_.-]{1,64}$/.test(id)) {
    state.nodeId = id;
    state.node = null;
    state.nodeError = new ApiError({ code: "invalid_worker_id", kind: "invalid", message: "Worker ID 格式无效；应为 1–64 位字母、数字、点、下划线或连字符。" });
    return;
  }
  const sameNode = !force && state.nodeId === id && state.node;
  if (!sameNode) {
    state.nodeId = id;
    state.node = null;
    state.nodeError = null;
    state.nodeTasks = null;
    state.nodeTasksError = null;
    state.nodeEvents = null;
    state.nodeEventsError = null;
    state.nodeFocusNotice = null;
    state.nodeRenderedSignature = null;
    if (state.nodeMaint?.nodeId && state.nodeMaint.nodeId !== id) {
      state.nodeMaint = { action: null, busy: false, error: null, unknown: null, result: null, preview: null, token: null, requestId: null, notice: null };
    }
  }
  state.nodeLoading = true;
  const token = ++state.nodeLoadToken;
  if (!sameNode) {
    if (state.nodeSkeletonTimer) clearTimeout(state.nodeSkeletonTimer);
    state.nodeSkeletonVisible = false;
    state.nodeSkeletonTimer = setTimeout(() => {
      state.nodeSkeletonTimer = null;
      if (token === state.nodeLoadToken && state.nodeLoading && !state.node && state.route.view === "node" && state.route.workerId === id) {
        state.nodeSkeletonVisible = true;
        render();
      }
    }, SKELETON_DELAY_MS);
    try {
      const { result } = await api.node(id);
      if (token !== state.nodeLoadToken || generation !== routeGeneration || state.route.view !== "node") return;
      state.node = result.resource;
      state.nodeError = null;
      state.nodePollError = null;
    } catch (error) {
      if (state.expired) return;
      if (token !== state.nodeLoadToken || generation !== routeGeneration || state.route.view !== "node") return;
      state.nodeError = error;
      state.node = null;
    } finally {
      if (token === state.nodeLoadToken) {
        state.nodeLoading = false;
        state.nodeSkeletonVisible = false;
        if (state.nodeSkeletonTimer) { clearTimeout(state.nodeSkeletonTimer); state.nodeSkeletonTimer = null; }
      }
    }
  } else {
    state.nodeLoading = false;
  }
  if (!state.node) return;
  const tab = state.route.tab || "overview";
  if (tab === "tasks" && state.node.tasks?.available) {
    await loadNodeTasks(id, state.route.page || 1, { generation });
  } else if (tab === "events" && state.node.events?.available) {
    if (!state.nodeEvents || state.nodeEvents.workerId !== id || !state.nodeEvents.loaded) {
      await loadNodeEvents(id, { generation, force: true });
    }
  }
}

async function loadNodeTasks(id, page, { generation = routeGeneration, silent = false } = {}) {
  if (state.route.view !== "node" || state.route.workerId !== id) return;
  const token = ++state.nodeTasksToken;
  state.nodeTasksLoading = true;
  state.nodeTasksError = null;
  if (!state.nodeTasks || state.nodeTasks.workerId !== id) {
    state.nodeTasks = { workerId: id, page, current: null, history: null, currentError: null, historyError: null };
  }
  state.nodeTasks.page = page;
  try {
    const [currentResult, historyResult] = await Promise.allSettled([
      api.nodeTasks(id, "current", 1, 50),
      api.nodeTasks(id, "history", page, NODE_TASK_PAGE_SIZE),
    ]);
    if (token !== state.nodeTasksToken || generation !== routeGeneration || state.route.view !== "node" || state.route.workerId !== id) return;
    const tasks = state.nodeTasks && state.nodeTasks.workerId === id
      ? state.nodeTasks
      : { workerId: id, page, current: null, history: null, currentError: null, historyError: null };
    tasks.page = page;
    if (currentResult.status === "fulfilled") { tasks.current = currentResult.value.result; tasks.currentError = null; }
    else { tasks.currentError = currentResult.reason; }
    if (historyResult.status === "fulfilled") { tasks.history = historyResult.value.result; tasks.historyError = null; }
    else { tasks.historyError = historyResult.reason; }
    state.nodeTasks = tasks;
    if (currentResult.status === "rejected") state.nodeTasksError = currentResult.reason;
    else if (historyResult.status === "rejected") state.nodeTasksError = historyResult.reason;
  } finally {
    if (token === state.nodeTasksToken) {
      state.nodeTasksLoading = false;
      if (silent && state.nodeTasks) state.nodeTasks.page = page;
    }
  }
}

async function loadNodeEvents(id, { generation = routeGeneration, append = false, force = false } = {}) {
  if (state.route.view !== "node" || state.route.workerId !== id) return;
  if (!state.node?.events?.available) return;
  let events = state.nodeEvents && state.nodeEvents.workerId === id ? state.nodeEvents : null;
  if (!events) {
    events = { workerId: id, items: [], nextCursor: null, hasMore: false, loaded: false, loading: false, error: null };
    state.nodeEvents = events;
  }
  if (events.loading) return;
  if (append && !events.nextCursor) return;
  if (!append && events.loaded && !force) return;
  const token = ++state.nodeEventsToken;
  events.loading = true;
  events.error = null;
  state.nodeEventsLoading = true;
  try {
    const { result } = await api.nodeEvents(id, append ? events.nextCursor : null, NODE_EVENT_PAGE_SIZE);
    if (token !== state.nodeEventsToken || generation !== routeGeneration || state.route.view !== "node" || state.route.workerId !== id) return;
    const current = state.nodeEvents && state.nodeEvents.workerId === id ? state.nodeEvents : events;
    current.items = append ? [...current.items, ...(result.items || [])] : [...(result.items || [])];
    current.nextCursor = result.nextCursor ?? null;
    current.hasMore = Boolean(result.hasMore);
    current.loaded = true;
    current.error = null;
    state.nodeEvents = current;
  } catch (error) {
    if (token !== state.nodeEventsToken || state.route.view !== "node") return;
    const current = state.nodeEvents && state.nodeEvents.workerId === id ? state.nodeEvents : events;
    current.error = error;
    state.nodeEventsError = error;
    state.nodeEvents = current;
  } finally {
    if (token === state.nodeEventsToken) {
      events.loading = false;
      state.nodeEventsLoading = false;
    }
  }
}

async function pollNodeLive() {
  if (state.route.view !== "node" || !state.nodeId || state.expired || !state.boot) return;
  const id = state.nodeId;
  const generation = routeGeneration;
  try {
    const { result } = await api.node(id);
    if (generation !== routeGeneration || state.route.view !== "node" || state.nodeId !== id) return;
    state.node = result.resource;
    state.nodeError = null;
    state.nodePollError = null;
    if (state.route.tab === "tasks" && state.node.tasks?.available) {
      await loadNodeTasks(id, state.route.page || 1, { generation, silent: true });
      if (generation !== routeGeneration || state.route.view !== "node" || state.nodeId !== id) return;
    }
    updateNodeLive();
  } catch (error) {
    if (state.expired || generation !== routeGeneration || state.route.view !== "node" || state.nodeId !== id) return;
    state.nodePollError = error;
    updateNodeLive();
  }
}

async function refreshNodeNow() {
  const id = state.route.workerId;
  if (!id) return;
  const generation = routeGeneration;
  state.nodePollError = null;
  try {
    const { result } = await api.node(id);
    if (generation !== routeGeneration || state.route.view !== "node" || state.route.workerId !== id) return;
    state.node = result.resource;
    state.nodeError = null;
    if (state.route.tab === "tasks" && state.node.tasks?.available) {
      await loadNodeTasks(id, state.route.page || 1, { generation, silent: true });
    } else if (state.route.tab === "events" && state.node.events?.available) {
      await loadNodeEvents(id, { generation, force: true });
    }
    render();
  } catch (error) {
    if (state.expired) return;
    state.nodePollError = error;
    updateNodeLive();
  }
}

function nodePanel(title, iconName, children, options = {}) {
  return h("section", {
    class: `card card-pad node-panel${options.className ? ` ${options.className}` : ""}`,
    ...(options.testId ? { "data-testid": options.testId } : {}),
  },
    h("div", { class: "node-panel-head" },
      h("h2", {}, icon(iconName, 16), h("span", { text: title })),
      options.aside || null),
    ...children);
}

function nodeKv(rows) {
  const children = [];
  for (const [label, value] of rows) {
    const content = value instanceof Node
      ? value
      : h("span", { text: value === null || value === undefined || value === "" ? "暂无数据" : String(value) });
    children.push(h("dt", { text: label }), h("dd", {}, content));
  }
  return h("dl", { class: "kv node-kv" }, ...children);
}

function nodeStat(label, value, testId) {
  return h("div", { class: "node-stat" },
    h("span", { class: "node-stat-label", text: label }),
    h("strong", { "data-testid": testId, text: value }));
}

function nodeStatusBadge(detail, attrs = {}) {
  const online = nodeIsOnlineDetail(detail);
  return h("span", { class: `badge ${online ? "ok" : "muted"}`, "data-testid": "node-status", ...attrs },
    icon(online ? "check" : "warning", 14),
    h("span", { "data-testid": "node-status-text", text: online ? "在线" : "离线" }));
}

function nodeEmpty(iconName, title, description, testId, actions = []) {
  return h("div", { class: "card empty-state node-empty", "data-testid": testId },
    h("div", { class: "empty-icon", "aria-hidden": "true" }, icon(iconName, 22)),
    h("h2", { text: title }),
    h("p", { text: description }),
    actions.length ? h("div", { class: "actions" }, ...actions) : null);
}

function renderNodeHeader(detail) {
  const online = nodeIsOnlineDetail(detail);
  const lastUpdate = detail.lastSeenAtMs
    ? `${formatTime(detail.lastSeenAtMs)}（${formatRelative(detail.lastSeenAtMs)}）`
    : "暂无数据";
  const lease = online
    ? `剩余 ${detail.leaseRemainingMs ?? "—"} ms · 到期 ${formatTime(detail.leaseExpiresAtMs)}`
    : `已失效 · 最后到期 ${formatTime(detail.leaseExpiresAtMs)}`;
  const onlineFor = online
    ? `${formatElapsedMs(detail.onlineForMs)} · 首次 ${formatTime(detail.firstSeenAtMs)}`
    : `已离线 · 首次 ${formatTime(detail.firstSeenAtMs)}`;
  return h("div", { class: "stack node-detail-head" },
    h("div", { class: "detail-head" },
      h("div", {},
        h("div", { class: "node-title-row" },
          h("span", { class: "node-avatar node-avatar-lg", "aria-hidden": "true" }, icon("dns", 22)),
          h("h1", { class: "mono", "data-testid": "node-title", text: detail.id }),
          nodeStatusBadge(detail)),
        h("p", { class: "page-subtitle", "data-testid": "node-subtitle", text: `Worker 详情 · ${online ? "在线" : "离线"} · 控制协议 v${detail.protocolVersion ?? "—"} · 运行版本 ${detail.workerVersion || "未上报"} · 实例 ${shortId(detail.instance, 12)}` })),
      h("div", { class: "head-actions" },
        h("button", { class: "btn", type: "button", "data-testid": "node-refresh", onClick: async () => { await refreshNodeNow(); } }, icon("refresh"), "刷新"))),
    h("div", { class: "node-stat-strip", "data-testid": "node-stat-strip" },
      nodeStat("最后更新", lastUpdate, "node-last-update"),
      nodeStat("最后心跳", detail.lastHeartbeatAtMs ? `${formatTime(detail.lastHeartbeatAtMs)} · seq ${detail.seq ?? "—"}` : "暂无数据", "node-heartbeat"),
      nodeStat("租约", lease, "node-lease"),
      nodeStat("在线时长 / 首次注册", onlineFor, "node-online-for")),
    h("div", { "data-testid": "node-poll-error", hidden: !state.nodePollError }));
}

function renderNodeTabs() {
  const current = state.route.tab || "overview";
  return h("nav", { class: "node-tabs", role: "tablist", "aria-label": "Worker 详情分区" },
    ...NODE_TABS.map((tab) => h("a", {
      class: `node-tab${tab.id === current ? " active" : ""}`,
      href: nodeTabHref(tab.id),
      role: "tab",
      "aria-selected": String(tab.id === current),
      "aria-current": tab.id === current ? "page" : null,
      "data-testid": `node-tab-${tab.id}`,
    }, icon(tab.icon, 15), h("span", { text: tab.label }))));
}

function renderNodeSkeleton() {
  const cardSkeleton = () => h("div", { class: "card card-pad node-skeleton-card", "aria-hidden": "true" },
    h("div", { class: "skeleton-block sk-w-40 skeleton-line" }),
    h("div", { class: "skeleton-block sk-w-80 skeleton-line" }),
    h("div", { class: "skeleton-block sk-w-70 skeleton-line" }),
    h("div", { class: "skeleton-block sk-w-55 skeleton-line" }));
  return h("div", { class: "stack node-detail", "data-testid": "node-detail-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载 Worker 详情" }),
    h("div", { class: "node-skeleton-head", "aria-hidden": "true" },
      h("div", { class: "skeleton-block sk-w-20 skeleton-line" }),
      h("div", { class: "skeleton-row row" },
        h("div", { class: "skeleton-block skeleton-icon", "aria-hidden": "true" }),
        h("div", { class: "skeleton-stack" },
          h("div", { class: "skeleton-block sk-w-25 skeleton-line" }),
          h("div", { class: "skeleton-block sk-w-45 skeleton-line-sm" }))),
      h("div", { class: "node-skeleton-stats" },
        h("div", { class: "skeleton-block", "aria-hidden": "true" }),
        h("div", { class: "skeleton-block", "aria-hidden": "true" }),
        h("div", { class: "skeleton-block", "aria-hidden": "true" }),
        h("div", { class: "skeleton-block", "aria-hidden": "true" }))),
    h("div", { class: "node-skeleton-tabs row", "aria-hidden": "true" },
      ...NODE_TABS.map(() => h("div", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }))),
    h("div", { class: "node-overview-grid node-skeleton-grid", "aria-hidden": "true" },
      cardSkeleton(), cardSkeleton(), cardSkeleton(), cardSkeleton()));
}

function renderNodeMissingId() {
  return nodeEmpty("dns", "未指定 Worker", "Worker 详情链接需要包含 id（例如 #/node?id=worker-a）。请从集群节点列表打开一个 Worker。", "node-missing-id", [
    h("a", { class: "btn primary", href: routeHash("nodes"), "data-testid": "node-missing-back", text: "返回集群节点" }),
  ]);
}

function renderNodeError() {
  const error = state.nodeError;
  const notFound = error?.code === "resource_not_found";
  return h("div", { class: "stack" },
    backLink(nodeBackHref(), "node-back", nodeBackLabel()),
    errorNotice(error || { code: "resource_not_found" }, {
      title: notFound ? "Worker 不存在或已从目录移除" : "读取 Worker 详情失败",
      testId: "node-error",
      object: `Worker ${state.route.workerId || "—"}`,
      impact: notFound
        ? "该 ID 不在 Coordinator 当前有界目录中（Coordinator 重启或目录淘汰后旧记录不再保留）；不会影响正在运行的作业。"
        : "未显示 Worker 详情；已保留列表中的既有数据，不会修改调度状态。",
      next: notFound
        ? "返回集群节点列表核对 Worker ID，或确认 Worker 仍连接到当前 Coordinator。"
        : "确认 Coordinator 可访问后点击“重试”；若仍失败，查看错误码与详情。",
      retry: async () => {
        state.nodeError = null;
        await loadNodeRoute(routeGeneration, { force: true });
        if (state.route.view === "node") render();
      },
    }),
    h("div", { class: "row" },
      h("a", { class: "btn", href: nodeBackHref(), "data-testid": "node-error-back", text: "返回集群节点" }),
      h("a", { class: "btn ghost", href: routeHash("nodes", { includeOffline: true }), text: "查看包含离线的节点列表" })));
}

function nodeSampleReason(reason) {
  return {
    sampling_disabled: "该 Worker 已关闭宿主资源采样（control.host_metrics=false）；页面不会用调度预留账本或 0 代替。",
    no_samples_yet: "Worker 已启用宿主采样，但尚未收到完整样本（每 2 秒采样一次）；请稍后刷新。",
    not_reported: "尚未收到该 Worker 的宿主资源采样；旧版 Worker 或未启用采样时会一直显示暂无数据。",
  }[reason] || "尚未收到宿主资源采样；缺失值保持为空，不补零。";
}

function renderNodeOverview(detail) {
  const parts = [];
  const online = nodeIsOnlineDetail(detail);
  if (!online) {
    parts.push(notice("warn", "Worker 离线", `最后更新 ${detail.lastSeenAtMs ? formatTime(detail.lastSeenAtMs) : "暂无数据"}；${detail.leaseExpiresAtMs ? `租约最后到期 ${formatTime(detail.leaseExpiresAtMs)}。` : ""}当前显示最后一次上报的快照，调度不会向离线节点派发新任务。`, { testId: "node-offline-notice" }));
  }
  const capacity = detail.capacity || {};
  const cap = capacity.capacity || {};
  const used = capacity.used || {};
  const free = capacity.free || {};
  const show = (object, key, suffix = "") => (object && object[key] !== null && object[key] !== undefined ? `${object[key]}${suffix}` : "暂无数据");
  const plugins = detail.plugins || {};
  const samples = detail.samples || {};
  const latest = (samples.items || []).slice(-1)[0] || null;
  const tasks = detail.tasks || {};
  const identity = nodePanel("身份与连接", "server", [
    nodeKv([
      ["节点 ID", h("span", { class: "mono", text: detail.id })],
      ["角色", "Worker"],
      ["实例 ID", h("span", { class: "mono", text: detail.instance || "暂无数据" })],
      ["会话 ID", h("span", { class: "mono", text: detail.session || "暂无数据" })],
      ["运行版本", detail.workerVersion || "未上报"],
      ["控制协议", `v${detail.protocolVersion ?? "—"}（范围 ${detail.protocolMin || "—"}–${detail.protocolMax || "—"}）`],
      ["首次注册 / 观察", detail.firstSeenAtMs ? formatTime(detail.firstSeenAtMs) : "暂无数据"],
      ["本次在线开始", detail.onlineSinceAtMs ? formatTime(detail.onlineSinceAtMs) : "暂无数据"],
      ["心跳序号", detail.seq ?? "—"],
      ["会话 / 恢复 / 断开", `${detail.sessionCount ?? 0} / ${detail.resumeCount ?? 0} / ${detail.disconnectCount ?? 0}`],
    ]),
  ], { testId: "node-identity-panel" });
  const capacityPanel = nodePanel("调度容量与预留", "server", [
    nodeKv([
      ["槽位", `${show(cap, "slots")} 容量 · ${show(used, "slots")} 已占 · ${show(free, "slots")} 余量`],
      ["CPU", `${show(cap, "cpuMillis")} m 容量 · ${show(used, "cpuMillis")} m 已占 · ${show(free, "cpuMillis")} m 余量`],
      ["内存", `${show(cap, "memoryMiB")} MiB 容量 · ${show(used, "memoryMiB")} MiB 已占 · ${show(free, "memoryMiB")} MiB 余量`],
    ]),
    h("p", { class: "small muted node-panel-note", text: capacity.note || "来自 Worker 执行快照的调度预留账本；不是宿主 OS 实测。" }),
    h("div", { class: "row" }, h("a", { class: "btn small", href: nodeTabHref("resources"), "data-testid": "overview-open-resources" }, "查看资源趋势", icon("arrow-right", 14))),
  ], { testId: "node-capacity-panel" });
  const pluginPanel = nodePanel("插件：注册目录与运行时", "plug", [
    nodeKv([
      ["注册目录（可调度）", `${plugins.registeredCount ?? 0} / ${plugins.limit ?? "—"}`],
      ["运行时已加载", !online
        ? "离线 · 快照过期"
        : plugins.runtime?.available
        ? `${plugins.runtime.loadedArtifactCount ?? 0} 个制品 · ${plugins.runtime.activeReferences ?? 0} 个引用 · ${plugins.runtime.activeProcesses ?? 0} 个原生进程`
        : "暂无数据（未上报）"],
      ["运行时释放状态", !online
        ? "离线未知"
        : plugins.runtime?.available
        ? (plugins.runtime.state === "releasing" ? "最后一个引用已释放，处于宽限期" : plugins.runtime.state === "active" ? "任务运行中" : "当前无驻留代码")
        : "暂无数据"],
      ["活动作业引用", plugins.usage?.available ? `${(plugins.usage.referencedByActiveTasks || []).length} 个插件版本` : "暂无数据（无权限或不可用）"],
    ]),
    h("p", { class: "small muted node-panel-note", text: plugins.runtime?.note || "注册目录是调度资格；运行时清单来自 Worker 心跳，只含真实任务加载的模块/实例与受控进程。" }),
    h("div", { class: "row" }, h("a", { class: "btn small", href: nodeTabHref("plugins"), "data-testid": "overview-open-plugins" }, "查看插件", icon("arrow-right", 14))),
  ], { testId: "node-plugins-summary" });
  const taskPanel = nodePanel("当前分配", "list", [
    nodeKv([
      ["当前分配", tasks.available ? `${tasks.currentCount ?? 0} 个` : "暂无数据（当前身份无权限）"],
      ["历史作业", tasks.available ? "按页查看（入队顺序）" : "暂无数据（当前身份无权限）"],
    ]),
    tasks.available
      ? h("div", { class: "row" }, h("a", { class: "btn small", href: nodeTabHref("tasks"), "data-testid": "overview-open-tasks" }, "查看任务与历史", icon("arrow-right", 14)))
      : h("p", { class: "small muted node-panel-note", text: tasks.note || "当前身份无权限读取任务分配与历史。" }),
  ], { testId: "node-tasks-summary" });
  const samplePanel = nodePanel("宿主资源最新采样", "activity", [
    latest
      ? nodeKv([
        ["采样时间", latest.sampledAtMs ? formatTime(latest.sampledAtMs) : "暂无数据"],
        ["CPU / 内存", `${formatPercent(latest.cpuPercent)} · ${formatPercent(latest.memoryTotalBytes ? (latest.memoryUsedBytes / latest.memoryTotalBytes) * 100 : null)}`],
        ["磁盘 / 网络", `${formatPercent(latest.diskTotalBytes ? (latest.diskUsedBytes / latest.diskTotalBytes) * 100 : null)} · 接收 ${formatRate(latest.networkRxBytesPerSec)} / 发送 ${formatRate(latest.networkTxBytesPerSec)}`],
      ])
      : nodeKv([["采样", "暂无数据"], ["原因", nodeSampleReason(samples.reason)]]),
    h("p", { class: "small muted node-panel-note", text: `每 ${(samples.intervalMs || 2000) / 1000} 秒采样，保留最近 ${samples.retention ?? "—"} 个样本（当前 ${samples.count ?? 0} 个）。` }),
    h("div", { class: "row" }, h("a", { class: "btn small", href: nodeTabHref("resources"), "data-testid": "overview-open-samples" }, "查看全部采样", icon("arrow-right", 14))),
  ], { testId: "node-samples-summary" });
  parts.push(h("div", { class: "node-overview-grid" }, identity, capacityPanel, pluginPanel, taskPanel, samplePanel));
  return parts;
}

function sparkline(samples, series, label) {
  const width = 280;
  const height = 64;
  const pad = 6;
  const values = [];
  for (const def of series) for (const sample of samples) {
    const value = def.value(sample);
    if (Number.isFinite(value)) values.push(value);
  }
  if (!values.length) return null;
  const min = 0;
  const max = Math.max(...values, 1);
  const xAt = (index) => (samples.length <= 1 ? width / 2 : pad + (index * (width - 2 * pad)) / (samples.length - 1));
  const yAt = (value) => height - pad - ((value - min) / (max - min || 1)) * (height - 2 * pad);
  const children = [svgEl("title", {}, label)];
  for (const def of series) {
    const valid = [];
    for (let index = 0; index < samples.length; index += 1) {
      const value = def.value(samples[index]);
      if (Number.isFinite(value)) valid.push({ x: xAt(index), y: yAt(value) });
    }
    if (valid.length >= 2) {
      children.push(svgEl("polyline", {
        class: `trend-line ${def.className}`,
        points: valid.map((point) => `${point.x.toFixed(1)},${point.y.toFixed(1)}`).join(" "),
        fill: "none",
      }));
    } else if (valid.length === 1) {
      children.push(svgEl("circle", { class: `trend-dot ${def.className}`, cx: valid[0].x.toFixed(1), cy: valid[0].y.toFixed(1), r: 2.5 }));
    }
  }
  children.push(svgEl("line", { class: "trend-axis", x1: pad, y1: height - pad, x2: width - pad, y2: height - pad }));
  return svgEl("svg", { class: "trend-svg", viewBox: `0 0 ${width} ${height}`, role: "img", "aria-label": label }, ...children);
}

function nodeTrendCard({ id, title, iconName, value, detail, samples, series, label, hasData }) {
  const chart = hasData ? sparkline(samples, series, label) : null;
  return h("section", { class: "card card-pad node-trend-card", "data-testid": `node-trend-${id}` },
    h("div", { class: "node-trend-head" },
      h("h3", {}, icon(iconName, 16), h("span", { text: title })),
      h("strong", { "data-testid": `node-trend-${id}-value`, text: value })),
    h("div", { class: "trend-chart", "data-testid": `node-trend-${id}-chart` },
      chart || h("div", { class: "trend-empty", text: hasData ? "样本不足 2 个，暂不绘制趋势线；显示最新值。" : "暂无数据" })),
    h("div", { class: "small muted", text: detail }));
}

function renderNodeResources(detail) {
  const parts = [];
  const samplesInfo = detail.samples || {};
  const samples = samplesInfo.items || [];
  const capacity = detail.capacity || {};
  const cap = capacity.capacity || {};
  const used = capacity.used || {};
  const free = capacity.free || {};
  const show = (object, key, suffix = "") => (object && object[key] !== null && object[key] !== undefined ? `${object[key]}${suffix}` : "暂无数据");
  parts.push(nodePanel("调度容量与预留（账本）", "server", [
    h("div", { class: "node-capacity-grid", "data-testid": "node-capacity-grid" },
      h("div", { class: "node-capacity-cell" }, h("span", { class: "muted small", text: "槽位" }), h("strong", { text: show(cap, "slots") }), h("span", { class: "small muted", text: `已占 ${show(used, "slots")} · 余量 ${show(free, "slots")}` })),
      h("div", { class: "node-capacity-cell" }, h("span", { class: "muted small", text: "CPU" }), h("strong", { text: `${show(cap, "cpuMillis")} m` }), h("span", { class: "small muted", text: `已占 ${show(used, "cpuMillis")} m · 余量 ${show(free, "cpuMillis")} m` })),
      h("div", { class: "node-capacity-cell" }, h("span", { class: "muted small", text: "内存" }), h("strong", { text: `${show(cap, "memoryMiB")} MiB` }), h("span", { class: "small muted", text: `已占 ${show(used, "memoryMiB")} MiB · 余量 ${show(free, "memoryMiB")} MiB` }))),
    h("p", { class: "small muted node-panel-note", text: capacity.note || "容量、已占与余量来自 Worker 最近一次执行快照（调度预留账本），不是宿主 OS 实测。" }),
  ], { testId: "node-capacity-panel-detail" }));

  if (!samplesInfo.available || !samples.length) {
    parts.push(h("section", { class: "card card-pad node-samples-empty", "data-testid": "node-samples-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("activity", 22)),
      h("h2", { text: "暂无数据" }),
      h("p", { class: "muted", text: `宿主 CPU、内存、磁盘与网络趋势暂无数据。${nodeSampleReason(samplesInfo.reason)}` }),
      h("p", { class: "small muted", text: `采样间隔 ${(samplesInfo.intervalMs || 2000) / 1000} 秒，最多保留 ${samplesInfo.retention ?? "—"} 个样本；缺失值不会被补零。` })));
    return parts;
  }

  const latestValue = (pick) => {
    for (let index = samples.length - 1; index >= 0; index -= 1) {
      const value = pick(samples[index]);
      if (Number.isFinite(value)) return { value, sample: samples[index] };
    }
    return null;
  };
  const memoryPercent = (sample) => (sample.memoryTotalBytes > 0 ? (sample.memoryUsedBytes / sample.memoryTotalBytes) * 100 : null);
  const diskPercent = (sample) => (sample.diskTotalBytes > 0 ? (sample.diskUsedBytes / sample.diskTotalBytes) * 100 : null);
  const cpu = latestValue((sample) => sample.cpuPercent);
  const memory = latestValue(memoryPercent);
  const disk = latestValue(diskPercent);
  const latest = samples[samples.length - 1];
  const rx = latestValue((sample) => sample.networkRxBytesPerSec);
  const tx = latestValue((sample) => sample.networkTxBytesPerSec);
  const range = `${formatTime(samples[0].sampledAtMs)} – ${formatTime(latest.sampledAtMs)} · ${samples.length} 个样本`;
  parts.push(h("div", { class: "node-trend-grid", "data-testid": "node-trend-grid" },
    nodeTrendCard({
      id: "cpu", title: "CPU 使用率", iconName: "cpu",
      value: formatPercent(cpu?.value), samples,
      detail: cpu ? `最新采样 ${formatTime(cpu.sample.sampledAtMs)}` : "该指标未上报",
      series: [{ value: (sample) => sample.cpuPercent, className: "trend-primary" }],
      label: `CPU 使用率趋势，最新 ${formatPercent(cpu?.value)}`,
      hasData: Boolean(cpu),
    }),
    nodeTrendCard({
      id: "memory", title: "内存使用率", iconName: "memory-stick",
      value: formatPercent(memory?.value), samples,
      detail: memory ? `${formatBytes(memory.sample.memoryUsedBytes)} / ${formatBytes(memory.sample.memoryTotalBytes)}` : "该指标未上报",
      series: [{ value: memoryPercent, className: "trend-primary" }],
      label: `内存使用率趋势，最新 ${formatPercent(memory?.value)}`,
      hasData: Boolean(memory),
    }),
    nodeTrendCard({
      id: "disk", title: "磁盘使用率", iconName: "hard-drive",
      value: formatPercent(disk?.value), samples,
      detail: disk ? `${formatBytes(disk.sample.diskUsedBytes)} / ${formatBytes(disk.sample.diskTotalBytes)}` : "该指标未上报",
      series: [{ value: diskPercent, className: "trend-primary" }],
      label: `磁盘使用率趋势，最新 ${formatPercent(disk?.value)}`,
      hasData: Boolean(disk),
    }),
    nodeTrendCard({
      id: "network", title: "网络吞吐", iconName: "network",
      value: rx || tx ? `接收 ${formatRate(rx?.value)} · 发送 ${formatRate(tx?.value)}` : "暂无数据",
      samples,
      detail: "全部可见接口（含环回）；速率按相邻采样差值计算",
      series: [
        { value: (sample) => sample.networkRxBytesPerSec, className: "trend-primary" },
        { value: (sample) => sample.networkTxBytesPerSec, className: "trend-secondary" },
      ],
      label: `网络吞吐趋势，最新接收 ${formatRate(rx?.value)}、发送 ${formatRate(tx?.value)}`,
      hasData: Boolean(rx || tx || samples.some((sample) => Number.isFinite(sample.networkRxBytesPerSec) || Number.isFinite(sample.networkTxBytesPerSec))),
    })));
  parts.push(h("div", { class: "row between node-sample-range" },
    h("span", { class: "small muted", "data-testid": "node-samples-range", text: `采样区间 ${range} · 每 ${(samplesInfo.intervalMs || 2000) / 1000} 秒 · 保留最近 ${samplesInfo.retention} 个` }),
    h("span", { class: "small muted", text: "宿主 OS 实测，非调度预留账本" })));

  const ordered = [...samples].reverse();
  const focusedSample = state.route.atMs
    ? ordered.reduce((best, sample) => (Math.abs(sample.sampledAtMs - state.route.atMs) < Math.abs(best.sampledAtMs - state.route.atMs) ? sample : best), ordered[0])
    : null;
  if (state.route.atMs && focusedSample) {
    parts.push(notice("info", "已按时间定位采样", `目标时间 ${formatTime(state.route.atMs)}；最近采样为 ${formatTime(focusedSample.sampledAtMs)}（相差 ${Math.abs(focusedSample.sampledAtMs - state.route.atMs)} ms）。`, {
      testId: "node-sample-focus",
      action: h("a", { class: "btn small", href: nodeTabHref("resources", { atMs: null }), text: "清除时间定位" }),
    }));
  }
  const rows = ordered.map((sample) => h("tr", {
    class: focusedSample && sample.sampledAtMs === focusedSample.sampledAtMs ? "focused-row" : "",
    ...(focusedSample && sample.sampledAtMs === focusedSample.sampledAtMs ? { "data-testid": "node-focused-sample" } : {}),
  },
    h("td", {}, h("a", { class: "mono", href: nodeTabHref("events", { atMs: sample.sampledAtMs }), "data-testid": `sample-time-${sample.sampledAtMs}`, text: formatTime(sample.sampledAtMs) })),
    h("td", { text: formatPercent(sample.cpuPercent) }),
    h("td", { text: sample.memoryTotalBytes ? `${formatBytes(sample.memoryUsedBytes)} / ${formatBytes(sample.memoryTotalBytes)}` : "暂无数据" }),
    h("td", { text: sample.diskTotalBytes ? `${formatBytes(sample.diskUsedBytes)} / ${formatBytes(sample.diskTotalBytes)}` : "暂无数据" }),
    h("td", { text: `接收 ${formatRate(sample.networkRxBytesPerSec)} · 发送 ${formatRate(sample.networkTxBytesPerSec)}` })));
  parts.push(h("details", { class: "card card-pad node-sample-details", open: Boolean(state.route.atMs) },
    disclosureSummary({ text: `查看采样明细（${samples.length} 条）` }),
    h("div", { class: "table-wrap" },
      h("table", { class: "data-table", "data-testid": "node-sample-table" },
        h("thead", {}, h("tr", {}, ...["采样时间", "CPU", "内存", "磁盘", "网络"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...rows)))));
  return parts;
}

function shortId(value, length = 8) {
  if (!value) return "暂无数据";
  const text = String(value);
  return text.length <= length ? text : `${text.slice(0, length)}…`;
}

function nodePluginKey(plugin) {
  return plugin ? `${plugin.id}@${plugin.version}` : "";
}

function runtimeExecutionLabel(execution) {
  if (execution === "native") return "Rust 原生受控进程";
  if (execution === "wasm") return "WASM 沙箱（wasmi）";
  if (execution === "python") return "历史 Python 进程（仅开发兼容）";
  return execution || "未知执行方式";
}

function runtimeStateBadge(state) {
  if (state === "loaded" || state === "active") return h("span", { class: "badge ok", text: state === "loaded" ? "已加载" : "运行中" });
  if (state === "releasing") return h("span", { class: "badge warn", text: "释放宽限" });
  if (state === "idle") return h("span", { class: "badge muted", text: "当前未加载" });
  if (state === "offline") return h("span", { class: "badge warn", text: "离线 · 快照过期" });
  if (state === "not_loaded") return h("span", { class: "badge muted", text: "未加载" });
  if (state === "not_reported") return h("span", { class: "badge muted", text: "未上报" });
  return h("span", { class: "badge muted", text: state || "暂无数据" });
}

function runtimeLoadTimeText(ms, us) {
  if (Number.isFinite(us)) return `${us < 1000 ? `${us} µs` : `${(us / 1000).toFixed(2)} ms`}`;
  if (Number.isFinite(ms)) return `${ms} ms`;
  return "暂无数据";
}

function runtimeRssText(bytes) {
  return Number.isFinite(bytes) ? formatBytes(bytes) : "暂无数据";
}

function runtimeInstanceNode(instance, { key = "" } = {}) {
  const target = instance.pid ? `PID ${instance.pid}` : "WASM 实例";
  return h("div", { class: "runtime-instance", "data-testid": `runtime-instance-${key}-${instance.instanceId}` },
    h("div", { class: "runtime-instance-head" },
      h("span", { class: "mono", text: target }),
      h("span", { class: "badge accent", text: instance.kind === "native" ? "原生进程" : instance.kind === "wasm" ? "WASM 实例" : instance.kind || "实例" }),
      instance.pid ? h("span", { class: "badge ok", text: "受控进程" }) : null,
      h("span", { class: "small muted mono", text: `#${instance.instanceId}` })),
    h("dl", { class: "runtime-kv" },
      h("dt", { text: "作业 / 分配" }), h("dd", { class: "mono", text: `${instance.jobId || "—"}${instance.allocation ? ` · unit ${instance.allocation.unit} · gen ${instance.allocation.generation}` : ""}` }),
      h("dt", { text: "状态 / 启动" }), h("dd", { text: `${instance.state} · ${formatTime(instance.startedAtMs)}` }),
      h("dt", { text: "RSS" }), h("dd", { text: `${runtimeRssText(instance.rssBytes)}${instance.workerRssBytes ? `（Worker 进程 ${formatBytes(instance.workerRssBytes)}）` : ""}` }),
      h("dt", { text: "加载耗时" }), h("dd", { text: `${runtimeLoadTimeText(instance.loadDurationMs, instance.loadDurationUs)} · 实例启动 ${runtimeLoadTimeText(instance.instanceStartMs)}` }),
      h("dt", { text: "最后使用 / 调用" }), h("dd", { text: `${formatTime(instance.lastUsedAtMs)} · ${instance.calls ?? 0} 次${instance.isolation ? ` · ${instance.isolation}` : ""}` })));
}

function runtimeArtifactNode(artifact, { showWorker = false } = {}) {
  const key = nodePluginKey(artifact);
  const refs = artifact.references || [];
  const instances = artifact.instances || [];
  const processes = artifact.processes || [];
  const processPids = processes.map((process) => process.pid).filter(Boolean);
  const referenceText = refs.length
    ? refs.map((reference) => `${reference.jobId} ×${reference.count ?? 1}`).join("；")
    : "无活动引用";
  const releaseText = artifact.state === "loaded"
    ? "未释放"
    : `已释放 ${formatTime(artifact.releasedAtMs)}${artifact.releaseDueAtMs ? ` · 宽限至 ${formatTime(artifact.releaseDueAtMs)}` : ""}`;
  const moduleText = artifact.moduleId != null
    ? `模块 #${artifact.moduleId} · ${formatBytes(artifact.moduleBytes || 0)} · 复用 ${artifact.moduleUses ?? 0} 次`
    : artifact.execution === "wasm" ? "暂无模块记录" : "无 WASM 模块（原生进程不共享）";
  const peakRss = instances.reduce((peak, instance) => Math.max(peak, Number(instance.rssBytes) || 0), 0);
  return h("article", {
    class: "runtime-artifact card card-pad",
    "data-testid": `runtime-artifact-${key}`,
    "data-runtime-state": artifact.state || "",
  },
  h("div", { class: "runtime-artifact-head" },
    h("div", { class: "row" },
      h("strong", { class: "mono", text: key }),
      runtimeStateBadge(artifact.state),
      h("span", { class: "badge accent", text: runtimeExecutionLabel(artifact.execution) }),
      showWorker && artifact.workerId ? h("a", { class: "mono small", href: routeHash("node", { workerId: artifact.workerId, tab: "plugins" }), "data-testid": `runtime-artifact-worker-${key}`, text: `Worker ${artifact.workerId}` }) : null),
    h("span", { class: "small muted mono", text: `摘要 ${shortId(artifact.digest, 16)}` })),
  h("dl", { class: "runtime-kv" },
    h("dt", { text: "任务引用" }), h("dd", { "data-testid": `runtime-refs-${key}`, text: `${artifact.referenceCount ?? 0} 个引用 · ${referenceText}` }),
    h("dt", { text: "加载 / 最后使用" }), h("dd", { text: `${formatTime(artifact.loadedAtMs)} · ${formatTime(artifact.lastUsedAtMs)}` }),
    h("dt", { text: "加载耗时 / 模块" }), h("dd", { text: `${runtimeLoadTimeText(artifact.loadDurationMs, artifact.loadDurationUs)} · ${moduleText}` }),
    h("dt", { text: "实例 / 进程" }), h("dd", { text: `${instances.length} 个实例 · ${processes.length} 个受控进程${processPids.length ? `（PID ${processPids.join("、")}）` : ""}${peakRss ? ` · 峰值 RSS ${formatBytes(peakRss)}` : ""}` }),
    h("dt", { text: "释放" }), h("dd", { "data-testid": `runtime-release-${key}`, text: `${releaseText} · 失败计数 ${artifact.failures ?? 0}` })),
  instances.length
    ? h("div", { class: "runtime-instances", "data-testid": `runtime-instances-${key}` }, ...instances.map((instance) => runtimeInstanceNode(instance, { key })))
    : h("p", { class: "small muted", text: "当前没有活动实例或受控进程；释放后仅保留有界历史记录。" }));
}

function runtimeReleaseNode(release, { testId = "" } = {}) {
  const key = nodePluginKey(release.artifact || {});
  const reasonLabel = { released: "正常释放", failed: "失败清理", aborted: "中止清理", reset: "会话重置", session_reset: "会话重置", reload_requested: "重载清理" }[release.reason] || release.reason || "释放";
  return h("div", { class: "runtime-release", "data-testid": testId || `runtime-release-item-${key}-${release.atMs}` },
    h("div", { class: "row" },
      h("strong", { class: "mono", text: key }),
      h("span", { class: "badge muted", text: reasonLabel }),
      release.workerId ? h("span", { class: "small muted mono", text: `Worker ${release.workerId}` }) : null,
      h("span", { class: "small muted", text: formatTime(release.releasedAtMs || release.atMs) })),
    h("div", { class: "small muted", text: `加载 ${runtimeLoadTimeText(release.loadDurationMs)} · 实例 ${release.instances ?? 0} · 进程 ${release.processes ?? 0}${release.peakRssBytes ? ` · 峰值 RSS ${formatBytes(release.peakRssBytes)}` : ""}${release.error ? ` · 错误 ${release.error}` : ""}` }));
}

function runtimeWorkerRow(worker, { testId = "" } = {}) {
  const key = worker.id || "worker";
  const jobText = (worker.jobIds || []).length ? `引用作业 ${(worker.jobIds || []).join("、")}` : "无活动作业引用";
  return h("div", { class: "runtime-worker", "data-testid": testId || `runtime-worker-${key}` },
    h("div", { class: "row" },
      h("a", { class: "mono", href: routeHash("node", { workerId: worker.id, tab: "plugins" }), "data-testid": `runtime-worker-link-${key}`, text: worker.id || "未知 Worker" }),
      runtimeStateBadge(!worker.online ? "offline" : worker.state === "loaded" ? "loaded" : worker.state === "releasing" ? "releasing" : "not_loaded"),
      worker.online ? h("span", { class: "badge accent", text: `${worker.loadedArtifacts ?? 0} 个已加载` }) : h("span", { class: "badge warn", text: "离线，不计入已加载" })),
    h("div", { class: "small muted", text: `${jobText} · 引用 ${worker.activeReferences ?? 0} · 实例 ${worker.activeInstances ?? 0} · 进程 ${worker.activeProcesses ?? 0} · 心跳 ${formatTime(worker.lastHeartbeatAtMs)}` }));
}

function runtimeCapacityText(runtime) {
  const limits = runtime.limits || {};
  const parts = [];
  if (limits.maxArtifacts != null) parts.push(`制品 ${runtime.residentArtifacts ?? 0}/${limits.maxArtifacts}`);
  if (limits.maxModuleBytes != null) parts.push(`模块字节 ${formatBytes(runtime.residentModuleBytes ?? 0)}/${formatBytes(limits.maxModuleBytes)}`);
  if (limits.maxInstances != null) parts.push(`实例 ${runtime.activeInstances ?? 0}/${limits.maxInstances}`);
  if (limits.releaseGraceMs != null) parts.push(`释放宽限 ${limits.releaseGraceMs} ms`);
  return parts.join(" · ") || "容量上限来自 Worker 运行时配置";
}

function showPendingLink(kind, key) {
  state.nodeFocusNotice = { kind, key };
  updateNodeLive();
}

function renderNodePlugins(detail) {
  const plugins = detail.plugins || {};
  const registered = plugins.registered || [];
  const usage = plugins.usage || {};
  const runtime = plugins.runtime || {};
  const online = nodeIsOnlineDetail(detail);
  const focus = state.route.plugin;
  const found = focus ? registered.find((plugin) => nodePluginKey(plugin) === focus) : null;
  const parts = [
    notice("info", "注册目录 ≠ 运行时已加载", "注册目录是 Worker 上报的目录固定版本（可调度资格，含摘要）。下方“运行时加载与实例化”只展示本机运行时注册表在真实任务中记录的 WASM 模块/实例、原生受控进程、引用计数、加载耗时与释放状态；空闲或未调度时不会把注册清单当作已加载。", { testId: "plugin-registry-vs-runtime" }),
  ];
  if (focus && found) {
    parts.push(notice("ok", "已定位插件版本", `注册目录中已定位 ${focus}（摘要 ${found.digest}）。插件中心版本详情已提供运行时加载/实例化与释放状态，可继续下钻；本页高亮注册条目并显示本 Worker 的真实运行时记录。`, {
      testId: "node-plugin-focus",
      action: h("div", { class: "row" },
        h("a", { class: "btn small primary", href: pluginDetailHref(found, nodeTabHref("plugins")), "data-testid": "node-plugin-focus-center", text: "在插件中心打开" }),
        h("a", { class: "btn small", href: nodeTabHref("plugins", { plugin: null }), text: "清除定位" })),
    }));
  } else if (focus) {
    parts.push(notice("warn", "未在注册目录找到该插件版本", `插件 ${focus} 可能已卸载、未启用，或该 Worker 尚未注册此版本。已保留插件分区，可清除定位后查看当前注册目录与运行时清单。`, {
      testId: "node-plugin-missing",
      action: h("a", { class: "btn small", href: nodeTabHref("plugins", { plugin: null }), text: "查看全部注册插件" }),
    }));
  }
  const referenceMap = new Map();
  if (usage.available) {
    for (const item of usage.referencedByActiveTasks || []) {
      if (item?.id && item?.version) referenceMap.set(`${item.id}@${item.version}`, item);
    }
  }
  const rows = registered.map((plugin, index) => {
    const key = nodePluginKey(plugin);
    const focused = focus === key;
    const references = referenceMap.get(key);
    return h("div", { class: `node-plugin-row${focused ? " focused" : ""}`, "data-testid": `node-plugin-${key}`, "data-plugin-index": String(index) },
      h("div", { class: "node-plugin-main" },
        h("span", { class: "node-avatar", "aria-hidden": "true" }, icon("plug", 18)),
        h("div", { class: "node-plugin-copy" },
          h("strong", { class: "mono", text: key }),
          h("span", { class: "badge accent", text: "注册目录" }),
          h("div", { class: "small muted mono", text: `摘要 ${plugin.digest}` }),
          references
            ? h("div", { class: "small" }, "活动作业引用：", ...(references.jobIds || []).map((jobId) => h("a", { class: "mono", href: jobFocusHref(jobId), text: jobId })))
            : h("div", { class: "small muted", text: usage.available ? "当前没有活动作业引用" : "活动作业引用不可用（无权限或未启用调度）" }))),
      h("div", { class: "row node-plugin-actions" },
        h("a", { class: "btn small", href: nodeTabHref("plugins", { plugin: key }), "data-testid": `node-plugin-focus-${key}`, "aria-current": focused ? "true" : null }, focused ? "已定位" : "定位"),
        h("a", { class: "btn small primary", href: pluginDetailHref(plugin, nodeTabHref("plugins")), "data-testid": `node-plugin-center-open-${key}` }, "在插件中心打开")));
  });
  parts.push(nodePanel(`注册目录（可调度，${registered.length} / ${plugins.limit ?? "—"}）`, "plug", [
    h("p", { class: "small muted", text: plugins.source || "来自 Worker 注册目录快照；注册目录表示固定版本可被调度，不代表已加载。" }),
    rows.length ? h("div", { class: "stack node-plugin-list", "data-testid": "node-plugin-list" }, ...rows)
      : nodeEmpty("plug", "尚未注册插件", "该 Worker 未上报任何目录固定版本；可运行的插件需先由管理员在插件中心启用/导入并重载 Worker 目录。", "node-plugins-empty"),
  ], { testId: "node-registered-plugins" }));
  const runtimeBody = [];
  if (!online) {
    runtimeBody.push(notice("warn", "Worker 离线：运行时快照已过期", runtime.note || "当前离线，最后一次心跳快照不能代表当前驻留；重连或重启后以新的真实清单为准。", { testId: "node-runtime-offline" }));
  }
  if (runtime.available) {
    const artifacts = runtime.artifacts || [];
    const releases = runtime.releases || [];
    runtimeBody.push(h("div", { class: "runtime-summary", "data-testid": "node-runtime-summary" },
      h("div", { class: "row runtime-summary-row" },
        runtimeStateBadge(runtime.state),
        h("span", { class: "badge accent", text: `已加载 ${runtime.loadedArtifacts ?? 0}` }),
        h("span", { class: "badge warn", text: `释放宽限 ${runtime.releasingArtifacts ?? 0}` }),
        h("span", { class: "small muted", text: `引用 ${runtime.activeReferences ?? 0} · 模块 ${runtime.moduleCount ?? 0} · 实例 ${runtime.activeInstances ?? 0} · 原生进程 ${runtime.activeProcesses ?? 0}` })),
      h("div", { class: "small muted", "data-testid": "node-runtime-capacity", text: `${runtimeCapacityText(runtime)}${runtime.workerRssBytes != null ? ` · Worker 进程 RSS ${formatBytes(runtime.workerRssBytes)}` : ""}` })));
    if (artifacts.length) {
      runtimeBody.push(h("div", { class: "stack runtime-artifacts", "data-testid": "node-runtime-artifacts" },
        ...artifacts.map((artifact) => runtimeArtifactNode(artifact))));
    } else {
      runtimeBody.push(h("div", { class: "empty-state runtime-empty", "data-testid": "node-runtime-plugins-empty" },
        h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("plug", 20)),
        h("div", {},
          h("strong", { text: online ? "当前没有已加载的插件代码" : "离线快照已过期" }),
          h("div", { class: "small muted", text: online ? "注册目录仍可查看；只有任务运行时才会出现 WASM 模块/实例或原生受控进程，最后引用释放后到宽限期结束归零。" : "重连后以新的真实运行时清单为准。" }))));
    }
    if (releases.length) {
      runtimeBody.push(h("details", { class: "runtime-releases", open: artifacts.length === 0, "data-testid": "node-runtime-releases" },
        disclosureSummary({ text: `最近释放记录（${releases.length} 条）` }),
        h("div", { class: "stack runtime-release-list" }, ...releases.map((release) => runtimeReleaseNode(release)))));
    }
    runtimeBody.push(h("p", { class: "small muted", text: `${runtime.note || ""} 数据生成于 ${formatTime(runtime.generatedAtMs)}${runtime.reportedAtMs ? `，最近心跳上报 ${formatTime(runtime.reportedAtMs)}` : ""}。` }));
  } else {
    runtimeBody.push(h("div", { class: "empty-state runtime-empty", "data-testid": "node-runtime-plugins-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("activity", 20)),
      h("div", { class: "grow" },
        h("strong", { text: online ? "运行时清单：暂无数据" : "运行时清单：离线未知" }),
        h("div", { class: "small muted", text: runtime.note || "该 Worker 尚未上报运行时清单（未配置插件存储或版本不支持）。注册目录不会被当作已加载清单。" })),
      h("button", { class: "btn small", type: "button", "data-testid": "node-runtime-retry", onClick: async () => { await refreshNodeNow(); } }, icon("refresh", 14), "重试")));
  }
  parts.push(nodePanel("运行时加载与实例化（本机真实清单）", "plug", runtimeBody, { testId: "node-runtime-plugins" }));
  let usageBody;
  if (usage.available) {
    const referenced = usage.referencedByActiveTasks || [];
    usageBody = referenced.length
      ? h("div", { class: "stack", "data-testid": "node-plugin-references" },
          ...referenced.map((item) => {
            const key = `${item.id}@${item.version}`;
            const jobLinks = (item.jobIds || []).map((jobId) => h("a", {
              class: "mono", href: jobFocusHref(jobId), "data-testid": `plugin-job-${jobId}`, text: jobId,
            }));
            return h("div", { class: "node-plugin-row" },
              h("div", { class: "node-plugin-main" },
                icon("plug", 16),
                h("div", { class: "node-plugin-copy" },
                  h("a", { class: "mono", href: nodeTabHref("plugins", { plugin: key }), text: key }),
                  h("div", { class: "small muted", text: `摘要 ${item.digest || "—"}` }),
                  h("div", { class: "small" }, "引用作业：", ...jobLinks))));
          }))
      : nodeEmpty("plug", "当前没有活动作业引用插件", "活动作业（当前分配）未引用插件，或作业尚未进入运行阶段。", "node-plugin-refs-empty");
  } else {
    usageBody = notice("warn", "活动作业引用不可用", usage.note || "当前身份或调度状态无法读取活动作业引用；仅展示注册目录。", { testId: "node-plugin-usage-restricted" });
  }
  parts.push(nodePanel("实际使用（活动作业引用）", "list", [
    h("p", { class: "small muted", text: usage.source || "当前活动作业引用的插件；引用不等于插件代码已被加载。" }),
    usageBody,
  ], { testId: "node-plugin-usage" }));
  return parts;
}

function jobFocusHref(jobId) {
  return routeHash("node", {
    workerId: state.nodeId,
    tab: "tasks",
    back: nodeBackHref(),
    page: state.route.tab === "tasks" ? state.route.page : 1,
    jobId,
  });
}

function nodeJobStateBadge(stateName) {
  const [label, tone] = NODE_JOB_STATES[stateName] || [stateName || "未知", "muted"];
  return h("span", { class: `badge ${tone}`, text: label });
}

function findNodeTaskJob(jobId) {
  const tasks = state.nodeTasks && state.nodeTasks.workerId === state.nodeId ? state.nodeTasks : null;
  if (!tasks) return null;
  for (const source of [tasks.current, tasks.history]) {
    for (const job of source?.items || []) {
      if (job.job_id === jobId) return job;
    }
  }
  return null;
}

function renderNodeTaskRow(job) {
  const focused = state.route.jobId === job.job_id;
  const assignments = (job.assignments || []).filter((item) => item.worker === state.nodeId);
  const previous = (job.previous || []).filter((item) => item.worker === state.nodeId);
  const shown = assignments.length ? assignments : previous;
  const stageLabel = { Requested: "已请求", Reserved: "已预留", Running: "运行中" };
  const assignmentText = shown.length
    ? shown.map((item) => `单元 ${item.unit} · ${stageLabel[item.stage] || item.stage || "—"} · 会话 ${shortId(item.session, 8)}${item.fallback ? ` · 备用 ${item.fallback}` : ""}`).join("；")
    : "本节点无分配绑定";
  return h("article", { class: `card card-pad node-task-row${focused ? " focused" : ""}`, "data-testid": `node-task-${job.job_id}`, ...(focused ? { "data-focused": "true" } : {}) },
    h("div", { class: "node-task-head" },
      h("div", { class: "row" },
        h("a", { class: "mono node-task-id", href: jobFocusHref(job.job_id), "data-testid": `job-link-${job.job_id}`, text: job.job_id }),
        nodeJobStateBadge(job.state),
        h("a", { class: "btn ghost small", href: routeHash("job", { jobId: job.job_id, back: nodeTabHref("tasks", { page: state.route.page || 1 }) }), "data-testid": `job-detail-link-${job.job_id}` }, icon("activity", 14), "查看作业详情")),
      h("div", { class: "row" },
        h("span", { class: "badge muted", text: job.capability || "—" }),
        h("span", { class: "small muted", text: `${job.units ?? 1} 单元` }))),
    nodeKv([
      ["资源 / 优先级", `每单元 ${job.perUnit?.slots ?? "—"} 槽 · ${job.perUnit?.cpuMillis ?? "—"} m · ${job.perUnit?.memoryMiB ?? "—"} MiB · 优先级 ${job.priority || "—"}`],
      ["本节点分配", assignmentText],
      ["入队时间", h("a", { class: "mono", href: nodeTabHref("events", { atMs: job.enqueuedAtMs }), "data-testid": `job-enqueued-${job.job_id}`, text: formatTime(job.enqueuedAtMs) })],
      ["插件版本", job.plugin
        ? h("a", { class: "mono", href: nodeTabHref("plugins", { plugin: nodePluginKey(job.plugin) }), "data-testid": `job-plugin-${job.job_id}`, text: nodePluginKey(job.plugin) })
        : "无插件（探测/交换作业）"],
      ["关联同步任务", job.sync_id
        ? h("a", { class: "mono", href: routeHash("sync", { syncId: job.sync_id, back: nodeTabHref("tasks", { page: state.route.page || 1 }) }), "data-testid": `job-sync-${job.job_id}`, text: job.sync_id })
        : "无"],
    ]));
}

function renderNodeTasksTab(detail) {
  const tasks = detail.tasks || {};
  if (!tasks.available) {
    return [nodePanel("当前分配与历史作业", "list", [
      notice("warn", "当前身份无权限读取任务信息", `${tasks.note || "当前身份无权读取作业分配与历史。"} 仍可查看该 Worker 的概览、资源与插件注册目录；不会泄露作业 ID、插件引用或历史。`, { testId: "node-tasks-restricted" }),
    ], { testId: "node-tasks-panel" })];
  }
  const page = state.route.page || 1;
  const tasksState = state.nodeTasks && state.nodeTasks.workerId === state.nodeId ? state.nodeTasks : null;
  const parts = [];
  if (state.route.jobId) {
    const job = findNodeTaskJob(state.route.jobId);
    if (job) {
      parts.push(notice("info", "已定位作业", `作业 ${job.job_id}（${(NODE_JOB_STATES[job.state] || [job.state])[0]}）位于当前页；T05 已交付独立作业/同步任务详情页，可打开 #/job 查看拓扑、尝试、检查点与恢复入口，或继续查看本页摘要。`, {
        testId: "job-focus-notice",
        action: h("div", { class: "row" },
          h("a", { class: "btn small primary", href: routeHash("job", { jobId: job.job_id, back: nodeTabHref("tasks", { page }) }), "data-testid": "job-focus-detail-link", text: "打开作业详情" }),
          h("a", { class: "btn small", href: nodeTabHref("tasks", { jobId: null, page }), text: "清除作业定位" })),
      }));
    } else if (tasksState?.current && tasksState?.history) {
      parts.push(notice("warn", "当前页未找到该作业", `作业 ${state.route.jobId} 不在本页的当前分配或历史页中。T05 运行记录可跨 Worker 查找该作业；当前可翻页、打开运行记录，或到调度队列核对全量等待作业。`, {
        testId: "job-missing-notice",
        action: h("div", { class: "row" },
          h("a", { class: "btn small", href: routeHash("job", { jobId: state.route.jobId, back: nodeTabHref("tasks", { page }) }), "data-testid": "job-missing-detail-link", text: "在运行记录中打开" }),
          h("a", { class: "btn small", href: nodeTabHref("tasks", { jobId: null, page }), text: "清除作业定位" })),
      }));
    }
  }
  if (state.nodeFocusNotice?.kind === "task") {
    parts.push(notice("info", "作业详情深链（T05 已交付）", `T05 已交付独立作业详情与跨 Worker 追溯；当前已在本页定位到 ${state.nodeFocusNotice.key}。行内“查看作业详情”进入 #/job，同步任务保留反向入口。`, { testId: "task-reserved-notice" }));
  }
  let currentBody;
  if (!tasksState?.current && !tasksState?.currentError) {
    currentBody = h("p", { class: "muted", text: "正在加载当前分配…" });
  } else if (tasksState?.currentError) {
    currentBody = errorNotice(tasksState.currentError, {
      title: "读取当前分配失败", testId: "node-current-error",
      object: "当前分配", impact: "无法显示实时分配；历史作业和数据未被修改。", next: "确认 Coordinator 可访问后重试。",
      retry: async () => { await loadNodeTasks(state.nodeId, page, { generation: routeGeneration }); updateNodeLive(); },
    });
  } else if (!(tasksState?.current?.items || []).length) {
    currentBody = nodeEmpty("list", "当前没有活动分配", "调度器当前没有把活动作业分配到这个 Worker；出现新分配后刷新可见。", "node-current-empty");
  } else {
    currentBody = h("div", { class: "stack node-task-list", "data-testid": "node-current-list" }, ...tasksState.current.items.map(renderNodeTaskRow));
  }
  parts.push(nodePanel("当前分配", "list", [
    h("p", { class: "small muted", text: tasksState?.current ? `共 ${tasksState.current.total ?? tasksState.current.items.length} 个活动分配${tasksState.current.hasMore ? "（显示前 50 个）" : ""}；来自调度器活动作业。` : "来自调度器活动作业。" }),
    currentBody,
  ], { testId: "node-current-panel" }));

  const history = tasksState?.history;
  let historyBody;
  if (!history && !tasksState?.historyError) {
    historyBody = h("p", { class: "muted", text: "正在加载历史作业…" });
  } else if (tasksState?.historyError) {
    historyBody = errorNotice(tasksState.historyError, {
      title: "读取历史作业失败", testId: "node-history-error",
      object: "历史作业", impact: "无法显示已结束作业；调度状态不受影响。", next: "确认 Coordinator 可访问后重试。",
      retry: async () => { await loadNodeTasks(state.nodeId, page, { generation: routeGeneration }); updateNodeLive(); },
    });
  } else if (!(history?.items || []).length) {
    historyBody = nodeEmpty("list", page > 1 ? "这一页没有历史作业" : "暂无历史作业", page > 1 ? "该页没有已结束作业，可返回上一页。" : "此 Worker 尚无已结束（完成、失败或取消）的作业；当前分配在上方显示。", "node-history-empty");
  } else {
    historyBody = h("div", { class: "stack node-task-list", "data-testid": "node-history-list" }, ...history.items.map(renderNodeTaskRow));
  }
  const prev = page > 1
    ? h("a", { class: "btn small", href: nodeTabHref("tasks", { page: page - 1, jobId: null }), "data-testid": "node-history-prev" }, icon("arrow-left", 14), "上一页")
    : h("button", { class: "btn small", type: "button", disabled: true, "data-testid": "node-history-prev", text: "上一页" });
  const next = history?.hasMore
    ? h("a", { class: "btn small", href: nodeTabHref("tasks", { page: page + 1, jobId: null }), "data-testid": "node-history-next" }, "下一页", icon("arrow-right", 14))
    : h("button", { class: "btn small", type: "button", disabled: true, "data-testid": "node-history-next", text: "下一页" });
  parts.push(nodePanel("历史作业", "list", [
    h("p", { class: "small muted", text: `按入队顺序分页，每页 ${NODE_TASK_PAGE_SIZE} 条；只包含已结束作业，扫描与页大小均有界。${history ? ` 第 ${page} 页。` : ""}` }),
    historyBody,
    h("div", { class: "node-task-pager row between", "data-testid": "node-history-pager" },
      h("span", { class: "small muted", "data-testid": "node-history-page", text: `第 ${page} 页` }),
      h("div", { class: "row" }, prev, next)),
  ], { testId: "node-history-panel" }));
  parts.push(notice("info", "任务深链边界", "T05 已交付独立作业与同步任务详情、跨 Worker 追溯；行内“查看作业详情”进入 #/job，关联同步任务与插件版本仍可跳转；本页保留当前分配、历史分页与页内定位。", { testId: "node-task-boundary" }));
  return parts;
}

function renderNodeEventsTab(detail) {
  const events = detail.events || {};
  const lifecycle = [...(events.lifecycle || [])].reverse();
  const audit = state.nodeEvents && state.nodeEvents.workerId === state.nodeId ? state.nodeEvents : null;
  const parts = [];
  const allTimes = [
    ...lifecycle.map((item) => ({ atMs: item.atMs, kind: "lifecycle", ref: item })),
    ...((audit?.items || []).map((item) => ({ atMs: item.timestampMs, kind: "audit", ref: item }))),
  ].filter((item) => Number.isFinite(item.atMs));
  let nearest = null;
  if (state.route.atMs && allTimes.length) {
    nearest = allTimes.reduce((best, item) => (Math.abs(item.atMs - state.route.atMs) < Math.abs(best.atMs - state.route.atMs) ? item : best), allTimes[0]);
    parts.push(notice("info", "已按时间定位事件", `目标时间 ${formatTime(state.route.atMs)}；最近的可见事件时间为 ${formatTime(nearest.atMs)}（相差 ${Math.abs(nearest.atMs - state.route.atMs)} ms）。审计事件仅加载当前分页时，可能不是全量最近事件。`, {
      testId: "node-event-focus",
      action: h("a", { class: "btn small", href: nodeTabHref("events", { atMs: null }), text: "清除时间定位" }),
    }));
  }
  const kindLabel = { registered: "注册", resumed: "恢复连接", disconnected: "断开" };
  const lifecycleRows = lifecycle.map((event) => {
    const focused = nearest?.kind === "lifecycle" && nearest.ref.atMs === event.atMs && nearest.ref.kind === event.kind;
    return h("tr", { class: focused ? "focused-row" : "", ...(focused ? { "data-testid": "node-focused-event" } : {}) },
      h("td", {}, h("a", { class: "mono", href: nodeTabHref("resources", { atMs: event.atMs }), "data-testid": `lifecycle-time-${event.atMs}`, text: formatTime(event.atMs) })),
      h("td", {}, h("span", { class: "badge muted", text: kindLabel[event.kind] || event.kind || "事件" })),
      h("td", { class: "mono", text: shortId(event.session, 12) }),
      h("td", { text: event.detail || "—" }));
  });
  parts.push(nodePanel("节点生命周期（本 Coordinator 进程内有界记录）", "file-text", [
    lifecycleRows.length
      ? h("div", { class: "table-wrap" }, h("table", { class: "data-table", "data-testid": "node-lifecycle-table" },
        h("thead", {}, h("tr", {}, ...["时间", "事件", "会话", "说明"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...lifecycleRows)))
      : nodeEmpty("file-text", "暂无生命周期事件", "Worker 注册、恢复或断开后这里会出现记录。", "node-lifecycle-empty"),
  ], { testId: "node-lifecycle-panel" }));
  if (!events.available) {
    parts.push(nodePanel("审计事件", "shield", [
      notice("warn", "当前身份无权限读取审计事件", `${events.note || "审计事件仅管理员可读。"} 仍可查看节点生命周期事件；不会泄露操作者、请求号或目标信息。`, { testId: "node-events-restricted" }),
    ], { testId: "node-audit-panel" }));
    return parts;
  }
  let auditBody;
  if (!audit || !audit.loaded) {
    auditBody = h("p", { class: "muted", text: "正在加载审计事件…" });
  } else if (audit.error) {
    auditBody = errorNotice(audit.error, {
      title: "读取审计事件失败", testId: "node-audit-error",
      object: `Worker ${state.nodeId} 的审计事件`, impact: "无法显示审计记录；节点状态不受影响。", next: "确认权限与 Coordinator 可访问后重试。",
      retry: async () => { await loadNodeEvents(state.nodeId, { force: true }); updateNodeLive(); },
    });
  } else if (!audit.items.length) {
    auditBody = nodeEmpty("shield", "暂无审计事件", "尚无以此 Worker 为目标的审计事件（例如查看节点详情后刷新即可出现）。", "node-audit-empty");
  } else {
    const outcomeTone = (outcome) => (["ok", "replayed"].includes(outcome) ? "ok" : outcome === "dry_run" ? "info" : "danger");
    const rows = audit.items.map((event) => {
      const focused = nearest?.kind === "audit" && nearest.ref.seq === event.seq;
      return h("tr", { class: focused ? "focused-row" : "", ...(focused ? { "data-testid": "node-focused-event" } : {}) },
        h("td", { class: "mono", text: `#${event.seq}` }),
        h("td", {}, h("a", { class: "mono", href: nodeTabHref("resources", { atMs: event.timestampMs }), text: formatTime(event.timestampMs) })),
        h("td", { text: event.identity || "—" }),
        h("td", { class: "mono", text: event.operation || "—" }),
        h("td", {}, h("span", { class: `badge ${outcomeTone(event.outcome)}`, text: event.outcome || "—" })),
        h("td", { class: "mono", text: `${event.resourceType || "—"}/${event.resourceId || "—"}` }),
        h("td", { class: "mono", text: event.requestId || "—" }),
        h("td", { text: event.detail || "—" }));
    });
    auditBody = h("div", { class: "stack" },
      h("div", { class: "table-wrap" }, h("table", { class: "data-table", "data-testid": "node-audit-table" },
        h("thead", {}, h("tr", {}, ...["序号", "时间", "身份", "操作", "结果", "目标", "请求号", "详情"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...rows))),
      h("div", { class: "row between" },
        h("span", { class: "small muted", text: `已加载 ${audit.items.length} 条；游标分页，每页 ${NODE_EVENT_PAGE_SIZE} 条。` }),
        audit.hasMore
          ? h("button", { class: "btn small", type: "button", disabled: audit.loading, "data-testid": "node-events-more", onClick: async () => { await loadNodeEvents(state.nodeId, { append: true }); updateNodeLive(); } }, audit.loading ? "加载中…" : "加载更多")
          : null));
  }
  parts.push(nodePanel("审计事件（以此 Worker 为目标）", "shield", [
    h("p", { class: "small muted", text: "审计事件以该 Worker 为目标，按游标分页，每页 10 条；仅管理员可读。" }),
    auditBody,
  ], { testId: "node-audit-panel" }));
  return parts;
}

function renderNodeConfigTab(detail) {
  const config = detail.config || {};
  const listText = (value) => {
    if (value === null || value === undefined) return "暂无数据";
    if (Array.isArray(value)) return value.length ? value.join("、") : "暂无数据";
    if (typeof value === "object") return Object.keys(value).length ? Object.entries(value).map(([key, item]) => `${key}:${item}`).join("、") : "暂无数据";
    return String(value);
  };
  const boolText = (value) => (value === true ? "启用" : value === false ? "关闭" : "未上报");
  return [
    notice("info", "脱敏配置（只读）", config.note || "只展示注册与会话元数据；不返回密钥、令牌、连接串、私钥或本地配置文件内容。", { testId: "node-config-redacted" }),
    nodePanel("注册与会话元数据", "shield", [
      h("p", { class: "small muted", text: config.source || "来自 Worker 注册与心跳上报的调度元数据；Coordinator 不保存 Worker 本地配置文件。" }),
      nodeKv([
        ["节点 ID / 实例", h("span", { class: "mono", text: `${config.nodeId || "—"} / ${config.instance || "—"}` })],
        ["会话 ID", h("span", { class: "mono", text: config.session || "暂无数据" })],
        ["资源池", listText(config.pool)],
        ["标签", listText(config.labels)],
        ["能力", listText(config.capabilities)],
        ["交换对端", listText(config.exchangePeers)],
        ["注册容量", `槽位 ${listText(config.slots)} · CPU ${listText(config.cpuMillis)} m · 内存 ${listText(config.memoryMiB)} MiB`],
        ["控制协议", `协商 v${config.protocol?.negotiated ?? "—"} · 范围 ${config.protocol?.min || "—"}–${config.protocol?.max || "—"}`],
        ["心跳 / 租约", `每 ${config.heartbeat?.intervalMs ?? "—"} ms 心跳 · 租约 ${config.heartbeat?.leaseMs ?? "—"} ms`],
        ["宿主资源采样", boolText(config.hostMetrics)],
        ["平台", [config.platform?.os, config.platform?.osVersion, config.platform?.kernelVersion].filter(Boolean).join(" · ") || "暂无数据"],
      ]),
    ], { testId: "node-config-panel" }),
    nodePanel("明确不收集与不返回", "shield", [
      h("p", { class: "small muted", text: "以下类别不进入 Coordinator 的节点记录，也不由本接口返回；页面不读取 Worker 本地文件。" }),
      h("div", { class: "chip-list", "data-testid": "node-config-omitted" }, ...(config.omitted || ["secrets", "tokens", "connectionStrings", "privateKeys"]).map((item) => h("span", { class: "badge muted mono", text: item }))),
      h("p", { class: "small muted", text: "Worker 本地配置、证书、管理令牌与连接凭证由该 Worker 管理员在部署侧维护；修改入口不在 Worker 详情页。" }),
    ], { testId: "node-config-omitted-panel" }),
  ];
}

function nodeMaintRequestId(action) {
  const suffix = typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  return `node-${action}-${suffix}`;
}

function nodeMaintActionLabel(id) {
  return id === "drain" ? "排空（停止接收新任务）" : id === "resume" ? "恢复调度" : id;
}

async function refreshNodeAfterMaint() {
  if (state.route.view !== "node" || !state.nodeId) { updateNodeLive(); return; }
  const id = state.nodeId;
  const generation = routeGeneration;
  try {
    const { result } = await api.node(id);
    if (generation !== routeGeneration || state.nodeId !== id || state.route.view !== "node") return;
    state.node = result.resource;
    state.nodeError = null;
    state.nodePollError = null;
  } catch (error) {
    if (generation === routeGeneration && state.nodeId === id) state.nodePollError = error;
  }
  updateNodeLive();
}

function nodeMaintConfirmDialog(action, preview, requestId, trigger) {
  const impact = preview.impact || {};
  const jobLine = (job, extra = null) => h("li", { class: "t08-maint-job" },
    h("span", { class: "mono", text: job.jobId || "—" }),
    job.state ? h("span", { class: "badge muted", text: jobStateLabel(job.state) }) : null,
    job.reason ? h("span", { class: "badge warn", text: job.reason }) : null,
    extra ? h("span", { class: "small muted", text: extra }) : null);
  const strict = impact.strictPinnedWaiting || [];
  const reroute = impact.reroutable || [];
  const current = impact.currentJobs || [];
  const otherWaiting = impact.otherWaiting || [];
  const warnings = preview.warnings || [];
  const body = h("div", { class: "stack", "data-testid": "node-maintenance-preview" },
    h("dl", { class: "t08-facts" },
      h("dt", { text: "节点" }), h("dd", { class: "mono", text: preview.nodeId }),
      h("dt", { text: "状态变化" }), h("dd", { text: `${preview.currentState === "draining" ? "排空中" : "正常"} → ${preview.nextState === "draining" ? "排空中（停止新派发）" : "正常（按原规则恢复派发）"}` }),
      h("dt", { text: "请求号" }), h("dd", { class: "mono", text: requestId }),
      h("dt", { text: "当前分配（不强制迁移）" }), h("dd", { "data-testid": "maintenance-preview-current-count", text: `${impact.currentAssignments ?? 0} 个；保持原绑定并安全结束` }),
      h("dt", { text: "正在等待的相关作业" }), h("dd", { text: `共 ${impact.pendingJobs ?? 0} 个：严格指定本节点 ${impact.strictPinnedCount ?? 0} 个 · 可改派 ${impact.reroutableCount ?? 0} 个 · 其他等待 ${impact.otherWaitingCount ?? 0} 个` }),
      h("dt", { text: "节点影响" }), h("dd", { text: preview.note || "" })),
    h("div", { class: "t08-preview-group", "data-testid": "maintenance-preview-current" },
      h("h4", { class: "t08-sub-title", text: `当前分配（${current.length}）` }),
      current.length ? h("ul", { class: "t08-maint-jobs" }, ...current.map((job) => jobLine(job, job.syncId ? `同步 ${job.syncId}` : null)))
        : h("p", { class: "small muted", text: "该节点当前没有活动分配。" })),
    h("div", { class: "t08-preview-group", "data-testid": "maintenance-preview-strict" },
      h("h4", { class: "t08-sub-title", text: `严格指定本节点且不可迁移（${impact.strictPinnedCount ?? 0}）` }),
      strict.length ? h("ul", { class: "t08-maint-jobs" }, ...strict.map((job) => jobLine(job, `仅允许 ${(job.placement?.workerIds || []).join("、") || "本节点"}；${action === "drain" ? "排空期间保持等待，恢复调度后按原规则派发" : "恢复后按原规则派发"}`)))
        : h("p", { class: "small muted", text: "没有严格指定本节点的等待作业。" })),
    h("div", { class: "t08-preview-group", "data-testid": "maintenance-preview-reroute" },
      h("h4", { class: "t08-sub-title", text: `可改派到其他节点（${impact.reroutableCount ?? 0}，当前可立即安排 ${impact.reroutableNowCount ?? 0}）` }),
      reroute.length ? h("ul", { class: "t08-maint-jobs" }, ...reroute.map((job) => jobLine(job, `${(job.alternativeWorkers || []).join("、") || "其他合格节点"}；${job.runnableElsewhere ? "替代节点当前有余量" : "替代节点当前容量不足，等待资源"}`)))
        : h("p", { class: "small muted", text: "没有依赖本节点且可改派的其他等待作业。" })),
    otherWaiting.length ? h("div", { class: "t08-preview-group", "data-testid": "maintenance-preview-waiting" },
      h("h4", { class: "t08-sub-title", text: `其他等待作业（${impact.otherWaitingCount ?? 0}）` }),
      h("ul", { class: "t08-maint-jobs" }, ...otherWaiting.map((job) => jobLine(job, "无其他合格替代节点；继续等待条件满足")))) : null,
    warnings.length ? h("div", { class: "notice warn", "data-testid": "maintenance-preview-warnings" }, icon("warning", 16), h("div", { class: "grow" }, h("strong", { text: "注意" }), ...warnings.map((text) => h("div", { class: "small", text })))) : null,
    h("p", { class: "small muted", text: "确认后才写入维护记录、操作记录与审计；提交结果未知时不会自动重发，请先刷新节点状态核对。" }));
  return openModal({
    title: action === "drain" ? "确认排空该 Worker？" : "确认恢复该 Worker 的调度？",
    description: action === "drain"
      ? "排空会立即停止向该节点派发新任务；已有分配继续运行并安全结束；严格指定该节点的等待作业在恢复调度前不会派发。"
      : "恢复只清除排空约束并按原调度规则重新评估等待作业；不会强制迁移运行中的分配。",
    body, testId: "node-maintenance-dialog", danger: action === "drain", trigger,
    actions: [
      { label: "取消", value: false, className: "btn ghost", testId: "node-maintenance-cancel", initial: true },
      { label: action === "drain" ? "确认排空" : "确认恢复调度", value: true, className: action === "drain" ? "btn danger-solid" : "btn primary", testId: "node-maintenance-confirm" },
    ],
  }).then((value) => value === true);
}

async function runNodeMaintenance(action, trigger = null) {
  const id = state.nodeId;
  if (!id || state.nodeMaint?.busy) return;
  const requestId = nodeMaintRequestId(action);
  state.nodeMaint = { nodeId: id, action, stage: "preview", busy: true, requestId, error: null, unknown: null, result: null, preview: null, token: null };
  updateNodeLive();
  let previewResponse;
  try {
    previewResponse = await api.nodeMaintenance(id, action, { requestId, dryRun: true });
  } catch (error) {
    if (state.nodeId !== id) return;
    state.nodeMaint = { ...state.nodeMaint, stage: null, busy: false, error, unknown: null };
    await refreshNodeAfterMaint();
    return;
  }
  if (state.nodeId !== id) return;
  const result = previewResponse.result || {};
  const token = result.confirmation?.token || null;
  state.nodeMaint.preview = result.preview || null;
  state.nodeMaint.token = token;
  const accepted = token ? await nodeMaintConfirmDialog(action, result.preview || {}, requestId, trigger) : false;
  if (state.nodeId !== id) return;
  if (!accepted || !token) {
    state.nodeMaint = { ...state.nodeMaint, stage: null, busy: false, preview: null, token: null };
    updateNodeLive();
    return;
  }
  state.nodeMaint = { ...state.nodeMaint, stage: "commit", busy: true };
  updateNodeLive();
  try {
    const committed = await api.nodeMaintenance(id, action, { requestId, confirm: token });
    if (state.nodeId !== id) return;
    state.nodeMaint = { nodeId: id, action, stage: null, busy: false, requestId, error: null, unknown: null, result: committed.result || null, preview: null, token: null };
  } catch (error) {
    if (state.nodeId !== id) return;
    const unknown = error.status === 0 || error.status >= 500 || error.kind === "unavailable" || error.retryable === true || ["studio_unreachable", "invalid_response"].includes(error.code);
    state.nodeMaint = {
      nodeId: id, action, stage: null, busy: false, requestId,
      error: unknown ? null : error,
      unknown: unknown ? { error, requestId, action } : null,
      result: null, preview: null, token: null,
    };
  }
  await refreshNodeAfterMaint();
}

function renderNodeMaintenanceTab(detail) {
  const maintenance = detail.maintenance || {};
  const actions = maintenance.actions || [];
  const activeAllocations = maintenance.activeAllocations;
  const draining = maintenance.draining === true;
  const maint = state.nodeMaint && state.nodeMaint.nodeId === detail.id ? state.nodeMaint : {};
  const busy = maint.busy === true;
  const parts = [
    notice(draining ? "warn" : "info", draining ? "该节点正在排空中（停止接收新任务）" : "该节点当前接受新任务（未排空）",
      draining
        ? "排空期间不向该节点派发新任务；已有分配保持原绑定并安全结束；严格指定该节点的等待作业在恢复调度前不会派发。"
        : "排空可停止新派发并安全处理已有分配；恢复调度按原调度规则重新评估等待作业。",
      { testId: draining ? "node-maintenance-draining" : "node-maintenance-active" }),
    nodePanel("维护状态与动作", "wrench", [
      h("p", { class: "small muted", "data-testid": "node-maintenance-origin", text: "来源：T08 真实维护操作。动作先预检影响、再确认提交；需要管理员或运维（operator）角色；结果写入维护记录、操作记录与审计。" }),
      nodeKv([
        ["当前维护状态", h("span", { "data-testid": "node-maintenance-state", text: draining ? "排空中（停止新派发）" : "正常（接受新任务）" })],
        ["排空起始", maintenance.sinceMs ? `${formatTime(maintenance.sinceMs)}（${formatRelative(maintenance.sinceMs)}）` : "当前未排空"],
        ["最近更新", maintenance.updatedAtMs ? `${formatTime(maintenance.updatedAtMs)}（${formatRelative(maintenance.updatedAtMs)}）` : "暂无记录"],
        ["原因", maintenance.reasonText || "未填写"],
        ["操作人 / 请求号", maintenance.actor ? `${maintenance.actor} / ${maintenance.requestId || "—"}` : "暂无维护操作"],
        ["操作记录 ID", maintenance.operationId ? h("span", { class: "mono", "data-testid": "node-maintenance-operation", text: maintenance.operationId }) : "—"],
        ["确认", maintenance.confirmed ? "已通过一次性确认令牌" : "—"],
        ["当前活动分配", activeAllocations === null || activeAllocations === undefined ? "暂无数据（当前身份不可读取或调度不可用）" : `${activeAllocations} 个`],
        ["权限", maintenance.available ? "当前身份可执行维护动作（管理员/运维）" : "当前身份只读：需要管理员或运维（operator）角色"],
      ]),
      h("div", { class: "stack node-maint-actions", "data-testid": "node-maintenance-panel" }, ...(actions.length ? actions : [
        { id: "drain", label: "排空（停止接收新任务）", enabled: false, reason: "维护接口暂不可用。", reasonCode: "unavailable" },
        { id: "resume", label: "恢复调度", enabled: false, reason: "维护接口暂不可用。", reasonCode: "unavailable" },
      ]).map((action) => {
        const isBusy = busy && maint.action === action.id;
        const badge = action.enabled ? "可用" : action.reasonCode === "permission_denied" ? "只读" : action.reasonCode === "already_draining" ? "排空中" : action.reasonCode === "not_draining" ? "未排空" : "不可用";
        return h("div", { class: `node-maint-action${action.enabled ? "" : " disabled"}` },
          h("div", { class: "row" },
            h("button", {
              class: `btn${action.id === "resume" ? " primary" : ""}`, type: "button",
              disabled: !action.enabled || busy, "data-testid": `maintenance-${action.id}`,
              "aria-describedby": `maintenance-reason-${action.id}`,
              onClick: (event) => runNodeMaintenance(action.id, event.currentTarget),
            }, icon(action.id === "drain" ? "pause" : "play", 14), isBusy ? (maint.stage === "commit" ? "提交中…" : "预检中…") : action.label),
            h("span", { class: "badge muted", text: badge })),
          h("p", { id: `maintenance-reason-${action.id}`, class: "small muted", "data-testid": `maintenance-reason-text-${action.id}`,
            text: action.reason || (action.id === "drain"
              ? "停止向该节点派发新任务；已有分配保持原绑定并安全结束；严格指定该节点的等待作业保持等待，恢复调度后按原规则派发。先预检影响，再确认提交。"
              : "清除排空约束并按原调度规则重新评估等待作业（含严格指定该节点的作业）；不强制迁移运行中的分配。先预检，再确认提交。") }));
      })),
    ], { testId: "node-maintenance-state-panel" }),
  ];
  if (maint.error) {
    const error = maint.error;
    const code = error.code || "";
    const next = code === "permission_denied" ? "当前身份无权执行维护操作；请使用管理员或运维（operator）身份。"
      : code === "node_already_draining" ? "该节点已在排空中；页面已重新读取当前状态，重复操作已被服务端拒绝。"
        : code === "node_not_draining" ? "该节点当前未排空；页面已重新读取当前状态，无需恢复。"
          : code === "confirmation_invalid" || code === "confirmation_expired" ? "确认令牌已失效或已被使用；请重新预检后再确认。"
            : code === "invalid_reason" ? "原因文本无效（最多 240 字符且不能包含控制字符）；请清空原因后重试。"
              : "服务端拒绝了本次维护请求或执行失败；节点状态以当前显示为准，可重新预检后重试。";
    parts.push(errorNotice(error, {
      title: "维护操作未完成", testId: "node-maintenance-error", object: `Worker ${detail.id} · ${nodeMaintActionLabel(maint.action)}`,
      impact: "节点仍保持当前显示状态；已有分配未被本页迁移或取消；没有自动重发请求。",
      next, hint: maint.requestId ? `请求号：${maint.requestId}` : null, hintTestId: "node-maintenance-error-request",
    }));
  }
  if (maint.unknown) {
    parts.push(notice("warn", "提交结果未知，请先刷新核对状态", `请求号 ${maint.unknown.requestId} 已发出但未收到确定响应；为避免重复操作，页面不会自动重发。请先刷新节点状态确认最终结果。`, {
      testId: "node-maintenance-unknown",
      action: h("button", { type: "button", class: "btn small", "data-testid": "node-maintenance-recheck", disabled: busy, onClick: async () => {
        await refreshNodeAfterMaint();
        if (state.nodeMaint?.unknown) { state.nodeMaint = { ...state.nodeMaint, unknown: null, error: null }; updateNodeLive(); }
      } }, icon("refresh", 14), "刷新节点状态"),
    }));
  }
  if (maint.result && maint.result.nodeId === detail.id) {
    const r = maint.result;
    parts.push(notice("ok", r.action === "drain" ? "排空已生效" : "恢复调度已生效",
      `节点 ${r.nodeId} 当前状态：${r.state === "draining" ? "排空中（停止新派发）" : "正常（按原规则派发）"}；操作人 ${r.actor}；请求号 ${r.requestId}；操作记录 ${r.operationId}；已通过确认令牌与审计记录。${r.dispatchRefreshed === false ? " 调度重算将在下一轮维护/轮询应用。" : ""}`,
      { testId: "node-maintenance-result" }));
  }
  const history = maintenance.history || [];
  parts.push(nodePanel("最近维护记录", "clock", [
    history.length
      ? h("div", { class: "stack t08-maint-history", "data-testid": "node-maintenance-history" }, ...history.map((entry, index) => h("article", { class: "t08-maint-history-row", "data-testid": `node-maintenance-history-${index}` },
          h("div", { class: "row between" },
            h("div", { class: "row" },
              h("span", { class: "badge muted", text: nodeMaintActionLabel(entry.action) }),
              h("span", { class: `badge ${entry.state === "draining" ? "warn" : "ok"}`, text: entry.state === "draining" ? "排空中" : "正常" }),
              h("span", { class: "small mono", text: `${entry.actor} · ${entry.requestId}` })),
            h("span", { class: "small muted", text: `${formatTime(entry.atMs)}（${formatRelative(entry.atMs)}）` })),
          h("p", { class: "small muted", text: `${
            entry.reason ? `原因：${entry.reason} · ` : ""
          }影响作业 ${entry.affectedCount ?? 0} 个 · 当前分配 ${entry.currentAssignments ?? 0} 个 · 严格指定等待 ${entry.strictPinnedCount ?? 0} 个 · 已确认${entry.confirmed ? "" : "（未记录）"}${entry.operationId ? ` · 操作记录 ${entry.operationId}` : ""}` }))))
      : h("p", { class: "small muted", "data-testid": "node-maintenance-history-empty", text: "暂无维护操作记录；排空或恢复调度后会在这里保留最近 8 次结果（操作人、请求号、确认与影响范围）。" }),
  ], { testId: "node-maintenance-history-panel" }));
  parts.push(notice("info", "调度硬约束与回退", "排空/恢复不修改租约、不取消运行中作业、不强制迁移；严格指定节点的作业在排空期间保持等待。回退时先停止新的维护请求，刷新确认每个节点的最终维护状态，再由管理员按原规则恢复调度；不要强行迁移任务。", { testId: "node-maintenance-constraints" }));
  return parts;
}

function buildNodeTabBody() {
  const detail = state.node;
  const tab = state.route.tab || "overview";
  let parts;
  if (tab === "resources") parts = renderNodeResources(detail);
  else if (tab === "plugins") parts = renderNodePlugins(detail);
  else if (tab === "tasks") parts = renderNodeTasksTab(detail);
  else if (tab === "events") parts = renderNodeEventsTab(detail);
  else if (tab === "config") parts = renderNodeConfigTab(detail);
  else if (tab === "maintenance") parts = renderNodeMaintenanceTab(detail);
  else parts = renderNodeOverview(detail);
  const label = NODE_TABS.find((item) => item.id === tab)?.label || "概览";
  return h("div", { class: "node-tab-body stack", id: "node-tab-body", "data-testid": "node-tab-body", role: "tabpanel", "aria-label": `${label}分区` }, ...parts);
}

function nodeTaskSignature() {
  const tasks = state.nodeTasks && state.nodeTasks.workerId === state.nodeId ? state.nodeTasks : null;
  if (!tasks) return null;
  const sig = (job) => [job.job_id, job.state, job.run_id, job.capability, job.units, job.plugin?.id, job.plugin?.version, job.sync_id, (job.assignments || []).map((item) => [item.worker, item.session, item.unit, item.stage, item.fallback])];
  return {
    page: tasks.page,
    current: (tasks.current?.items || []).map(sig),
    currentError: tasks.currentError?.code || null,
    currentTotal: tasks.current?.total,
    currentHasMore: tasks.current?.hasMore,
    history: (tasks.history?.items || []).map(sig),
    historyError: tasks.historyError?.code || null,
    historyHasMore: tasks.history?.hasMore,
    loading: state.nodeTasksLoading,
  };
}

function nodeEventsSignature() {
  const events = state.nodeEvents && state.nodeEvents.workerId === state.nodeId ? state.nodeEvents : null;
  if (!events) return null;
  return {
    loaded: events.loaded,
    items: (events.items || []).map((event) => [event.seq, event.timestampMs, event.identity, event.operation, event.outcome]),
    nextCursor: events.nextCursor,
    hasMore: events.hasMore,
    error: events.error?.code || null,
    loading: events.loading,
  };
}

function nodeBodySignature() {
  const detail = state.node;
  if (!detail) return "";
  const tab = state.route.tab || "overview";
  return JSON.stringify({
    tab,
    page: state.route.page,
    plugin: state.route.plugin,
    jobId: state.route.jobId,
    atMs: state.route.atMs,
    focusNotice: state.nodeFocusNotice,
    online: detail.online,
    status: detail.status,
    capacity: detail.capacity,
    plugins: detail.plugins,
    sampleSig: { count: detail.samples?.count, latest: detail.samples?.latestAtMs, last: (detail.samples?.items || []).slice(-1)[0] || null },
    taskSummary: { available: detail.tasks?.available, currentCount: detail.tasks?.currentCount, reason: detail.tasks?.reason, current: (detail.tasks?.current || []).map((job) => [job.job_id, job.state]) },
    lifecycle: (detail.events?.lifecycle || []).map((event) => [event.atMs, event.kind, event.session]),
    config: detail.config,
    maintenance: detail.maintenance,
    nodeMaint: state.nodeMaint && state.nodeMaint.nodeId === (detail.id || state.nodeId)
      ? { action: state.nodeMaint.action, stage: state.nodeMaint.stage, busy: state.nodeMaint.busy, requestId: state.nodeMaint.requestId, error: state.nodeMaint.error?.code || null, unknown: Boolean(state.nodeMaint.unknown), result: state.nodeMaint.result?.requestId || null }
      : null,
    links: detail.links,
    tasks: nodeTaskSignature(),
    events: nodeEventsSignature(),
  });
}

function setNodeText(testId, text) {
  const element = viewEl.querySelector(`[data-testid="${testId}"]`);
  if (element && element.textContent !== text) element.textContent = text;
}

function updateNodeHeaderDom() {
  const detail = state.node;
  if (!detail) return;
  const online = nodeIsOnlineDetail(detail);
  const badge = viewEl.querySelector('[data-testid="node-status"]');
  if (badge && badge.dataset.online !== String(online)) {
    badge.dataset.online = String(online);
    badge.className = `badge ${online ? "ok" : "muted"}`;
    badge.replaceChildren(icon(online ? "check" : "warning", 14), h("span", { "data-testid": "node-status-text", text: online ? "在线" : "离线" }));
  }
  setNodeText("node-subtitle", `Worker 详情 · ${online ? "在线" : "离线"} · 控制协议 v${detail.protocolVersion ?? "—"} · 运行版本 ${detail.workerVersion || "未上报"} · 实例 ${shortId(detail.instance, 12)}`);
  setNodeText("node-last-update", detail.lastSeenAtMs ? `${formatTime(detail.lastSeenAtMs)}（${formatRelative(detail.lastSeenAtMs)}）` : "暂无数据");
  setNodeText("node-heartbeat", detail.lastHeartbeatAtMs ? `${formatTime(detail.lastHeartbeatAtMs)} · seq ${detail.seq ?? "—"}` : "暂无数据");
  setNodeText("node-lease", online
    ? `剩余 ${detail.leaseRemainingMs ?? "—"} ms · 到期 ${formatTime(detail.leaseExpiresAtMs)}`
    : `已失效 · 最后到期 ${formatTime(detail.leaseExpiresAtMs)}`);
  setNodeText("node-online-for", online
    ? `${formatElapsedMs(detail.onlineForMs)} · 首次 ${formatTime(detail.firstSeenAtMs)}`
    : `已离线 · 首次 ${formatTime(detail.firstSeenAtMs)}`);
}

function updateNodePollError() {
  const slot = viewEl.querySelector('[data-testid="node-poll-error"]');
  if (!slot) return;
  if (!state.nodePollError) {
    slot.hidden = true;
    slot.replaceChildren();
    return;
  }
  slot.hidden = false;
  slot.replaceChildren(errorNotice(state.nodePollError, {
    title: "自动刷新暂时失败",
    testId: "node-poll-error-notice",
    object: `Worker ${state.nodeId || "—"}`,
    impact: "页面保留上一次成功读取的数据；节点状态可能不是最新。",
    next: "确认 Coordinator 与网络可用后点击“重试”，或使用页面“刷新”按钮。",
    retry: async () => { state.nodePollError = null; await refreshNodeNow(); },
  }));
}

function replaceNodeTabBody() {
  if (state.route.view !== "node" || !state.node) return;
  const current = viewEl.querySelector('[data-testid="node-tab-body"]');
  const focused = current && document.activeElement && current.contains(document.activeElement) ? document.activeElement : null;
  const focusId = focused?.dataset?.testid || focused?.closest("[data-testid]")?.dataset?.testid || null;
  const fresh = buildNodeTabBody();
  if (current) current.replaceWith(fresh);
  else viewEl.appendChild(fresh);
  state.nodeRenderedSignature = nodeBodySignature();
  if (focusId) fresh.querySelector(`[data-testid="${focusId}"]`)?.focus({ preventScroll: true });
}

function updateNodeLive() {
  if (state.route.view !== "node" || !state.node) return;
  updateNodeHeaderDom();
  updateNodePollError();
  const signature = nodeBodySignature();
  if (signature !== state.nodeRenderedSignature) replaceNodeTabBody();
}

function renderNodeDetail() {
  if (!state.route.workerId && !state.node) {
      viewEl.appendChild(h("div", { class: "stack" }, h("div", { class: "row" }, backLink(nodeBackHref(), "node-back", nodeBackLabel())), renderNodeMissingId()));
    return;
  }
  if (state.nodeError && !state.node) {
    viewEl.appendChild(renderNodeError());
    return;
  }
  if (!state.node || state.nodeId !== state.route.workerId) {
    viewEl.appendChild(h("div", { class: "stack" },
      h("div", { class: "row" }, backLink(nodeBackHref(), "node-back", nodeBackLabel())),
      state.nodeSkeletonVisible ? renderNodeSkeleton() : h("div", { class: "card card-pad muted", "data-testid": "node-loading", text: "正在读取 Worker 详情…" })));
    return;
  }
  viewEl.appendChild(h("div", { class: "row node-back-row" }, backLink(nodeBackHref(), "node-back", nodeBackLabel())));
  viewEl.appendChild(renderNodeHeader(state.node));
  viewEl.appendChild(renderNodeTabs());
  viewEl.appendChild(buildNodeTabBody());
  state.nodeRenderedSignature = nodeBodySignature();
  updateNodePollError();
}

/* --------------------- T10 plugin center --------------------- */

const PLUGIN_PAGE_SIZE = 8;
const PLUGIN_TYPE_FILTERS = [["all", "全部方向/类型"], ["source", "来源（读取）"], ["sink", "目标（写入）"], ["transform", "处理（转换）"]];
const PLUGIN_STATUS_FILTERS = [
  ["all", "全部状态"], ["installed", "已安装"], ["enabled", "已启用"], ["registered", "Worker 已注册"],
  ["not_installed", "未安装"], ["disabled", "已停用"], ["uninstalled", "已卸载（历史保留）"],
];
const PLUGIN_CAPABILITY_FILTERS = [
  ["all", "全部能力"], ["read", "读取 Kafka（暂存）"], ["write_events", "事件写 Kafka"], ["mirror", "消费后写数据库镜像"],
  ["source", "数据源（读取）"], ["sink", "写入目标"], ["cdc", "变更捕获 CDC"], ["stream", "常驻流作业"], ["transform", "转换/算子"],
];

function pluginCapabilityText(entry) {
  if (entry?.capabilityLabel) return entry.capabilityLabel;
  return {
    read: "读取 Kafka（暂存）", write_events: "事件写 Kafka", mirror: "消费后写数据库镜像",
    source: "数据源（读取）", sink: "写入目标", cdc: "变更捕获 CDC", stream: "常驻流作业", transform: "转换/算子",
  }[entry?.capability] || "未登记能力";
}

function pluginDeliveryText(entry) {
  const level = entry?.outputLevel;
  const label = { at_least_once: "声明输出等级：至少一次", per_key_eventual: "声明输出等级：按键最终一致", end_to_end_exactly_once: "声明输出等级：端到端精确一次" }[level];
  return [entry?.delivery || "未声明交付保证", label].filter(Boolean).join(" · ");
}

function pluginDetailHref(entry, back = null) {
  if (!entry?.id) return routeHash("plugins");
  return routeHash("plugin", { pluginId: entry.id, pluginVersion: entry.version, back: back || null });
}

function pluginListTarget(overrides = {}) {
  const r = state.route;
  return routeHash("plugins", {
    q: r.q || "", page: r.page || 1, status: r.status || "all",
    pluginType: r.pluginType || null, capability: r.capability || null, family: r.family || null,
    ...overrides,
  });
}

function pluginListNavigate(overrides = {}) {
  const target = pluginListTarget(overrides);
  if ((location.hash || "#/plugins") === target) {
    state.route = parseRoute();
    updateNav();
    render();
  } else {
    location.hash = target;
  }
}

function pluginCatalogErrorNode() {
  const error = state.pluginCatalogError || { code: "plugins_unavailable", message: "无法读取插件目录。" };
  return h("div", { class: "stack", "data-testid": "plugins-error" },
    pageHead("插件中心", "插件目录读取失败；不会修改插件、任务或 Worker 状态。", [
      h("button", { class: "btn", type: "button", "data-testid": "plugins-error-back", onClick: () => { location.hash = "#/home"; } }, icon("arrow-left", 14), "返回首页"),
    ]),
    errorNotice(error, {
      title: "读取插件目录失败", testId: "plugins-error-notice",
      object: "插件目录与职责清单",
      impact: "未显示插件目录；已安装插件、调度任务与 Worker 注册保持不变。",
      next: error.code === "permission_denied" ? "当前身份无权读取插件目录；请联系管理员调整角色或权限。" : "确认 Coordinator 与 Studio 可用后重试；如仍失败请查看错误码与详情。",
      retry: error.code === "permission_denied" ? null : async () => {
        state.pluginCatalogError = null;
        await loadPluginCatalogData(routeGeneration, { force: true });
        render();
      },
    }));
}

function renderPluginsSkeleton() {
  const stat = () => h("div", { class: "pc-stat pc-skeleton-stat", "aria-hidden": "true" }, h("div", { class: "skeleton-block sk-w-35 skeleton-line-sm" }), h("div", { class: "skeleton-block sk-w-55 skeleton-line" }));
  const card = () => h("div", { class: "card card-pad pc-family pc-skeleton-family", "aria-hidden": "true" },
    h("div", { class: "skeleton-block sk-w-25 skeleton-line" }),
    h("div", { class: "skeleton-block sk-w-70 skeleton-line-sm" }),
    h("div", { class: "pc-grid" }, h("div", { class: "pc-card pc-skeleton-card" }, h("div", { class: "skeleton-block sk-w-45 skeleton-line" }), h("div", { class: "skeleton-block sk-w-80 skeleton-line-sm" }), h("div", { class: "skeleton-block sk-w-65 skeleton-line-sm" })), h("div", { class: "pc-card pc-skeleton-card" }, h("div", { class: "skeleton-block sk-w-45 skeleton-line" }), h("div", { class: "skeleton-block sk-w-80 skeleton-line-sm" }), h("div", { class: "skeleton-block sk-w-65 skeleton-line-sm" }))));
  return h("div", { class: "stack pc-page", "data-testid": "plugins-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载插件目录与职责清单" }),
    h("div", { class: "pc-skeleton-head", "aria-hidden": "true" }, h("div", { class: "skeleton-block sk-w-20 skeleton-line" }), h("div", { class: "skeleton-block sk-w-45 skeleton-line-sm" })),
    h("div", { class: "pc-stats", "aria-hidden": "true" }, stat(), stat(), stat(), stat()),
    h("div", { class: "card card-pad pc-skeleton-filter", "aria-hidden": "true" }, h("div", { class: "skeleton-block sk-w-30 skeleton-line" })),
    card(), card());
}

function pluginEntrySearchText(entry) {
  const parts = [entry.id, entry.name, entry.type, entry.category, entry.description, entry.capability, entry.capabilityLabel,
    entry.eventSemantics, entry.boundary, entry.family?.id, entry.family?.name, entry.entry?.package,
    ...(entry.formats || []), ...(entry.inputs || []), ...(entry.outputs || [])];
  return parts.filter(Boolean).join(" ").toLowerCase();
}

function pluginEntryMatches(entry, filters) {
  if (filters.type && filters.type !== "all" && entry.type !== filters.type) return false;
  if (filters.capability && filters.capability !== "all" && entry.capability !== filters.capability) return false;
  if (filters.family && filters.family !== "all" && entry.family?.id !== filters.family) return false;
  if (filters.status && filters.status !== "all") {
    const installed = Boolean(entry.installed), enabled = Boolean(entry.enabled), registered = Boolean(entry.registered);
    const uninstalled = Boolean(entry.uninstalled);
    const matched = {
      installed: installed && !uninstalled, enabled, registered,
      not_installed: !installed,
      disabled: installed && !enabled && !uninstalled,
      uninstalled: installed && uninstalled,
    }[filters.status];
    if (!matched) return false;
  }
  const query = (filters.q || "").trim().toLowerCase();
  if (query && !pluginEntrySearchText(entry).includes(query)) return false;
  return true;
}

function pluginActiveFilters() {
  return {
    q: state.route.q || "", type: state.route.pluginType || "all",
    capability: state.route.capability || "all", status: state.route.status || "all",
    family: state.route.family || "all",
  };
}

function pluginStatusBadges(entry) {
  const badges = [];
  const current = entry.status || {};
  const installed = current.installed ?? entry.installed ?? false;
  const uninstalled = current.uninstalled ?? entry.uninstalled ?? false;
  const enabled = current.enabled ?? entry.enabled ?? false;
  const registered = current.registered ?? entry.registered ?? false;
  if (!installed) badges.push(h("span", { class: "badge warn", text: "未安装" }));
  else if (uninstalled) badges.push(h("span", { class: "badge muted", text: "已卸载 · 历史保留" }));
  else if (!enabled) badges.push(h("span", { class: "badge warn", text: "已停用" }));
  else if (registered) badges.push(h("span", { class: "badge ok", text: "可调度" }));
  else badges.push(h("span", { class: "badge muted", text: "已启用 · 待 Worker 注册" }));
  if (installed && enabled && registered) badges.push(h("span", { class: "badge accent", text: "Worker 已注册" }));
  if (installed && uninstalled) badges.push(h("span", { class: "badge muted", text: "不可调度" }));
  if (entry.deprecation?.deprecated) badges.push(h("span", { class: "badge danger", text: "历史 / 已弃用" }));
  if (!installed) badges.push(h("span", { class: "badge muted", text: "仅职责清单" }));
  return badges;
}

function pluginEntryCard(entry, family, back) {
  const id = entry.id, version = entry.version;
  const packagePath = entry.entry?.package || "未登记内置包路径";
  const replaces = entry.deprecation?.replacement;
  const facts = [
    ["方向 / 类型", `${pluginTypeLabel(entry.type)} · ${entry.type === "source" ? "读取来源" : entry.type === "sink" ? "写出目标" : "处理转换"}`],
    ["能力", pluginCapabilityText(entry)],
    ["交付保证", pluginDeliveryText(entry)],
    ["格式 / 事件语义", (entry.formats || []).join("；") || "未登记格式"],
    ["输入", (entry.inputs || []).join("；") || "未登记输入"],
    ["输出", (entry.outputs || []).join("；") || "未登记输出"],
    ["包入口", `${packagePath} · ${entry.entry?.execution || "unknown"} · ${(entry.entry?.operations || []).join(" / ") || "操作未登记"}`],
  ];
  return h("article", { class: `pc-card${entry.installed ? "" : " pc-card-uninstalled"}`, "data-testid": `plugin-entry-${id}@${version}` },
    h("div", { class: "pc-card-head" },
      h("span", { class: "pc-avatar", "aria-hidden": "true" }, icon(entry.type === "sink" ? "database" : entry.type === "source" ? "dns" : "transform", 18)),
      h("div", { class: "pc-card-title" },
        h("div", { class: "row pc-title-row" }, h("h3", { text: entry.name || id }), ...pluginStatusBadges(entry)),
        h("div", { class: "small mono muted", text: `${id}@${version}` })),
      h("span", { class: `badge ${entry.deprecation?.deprecated ? "warn" : "accent"}`, text: pluginCapabilityText(entry) })),
    h("p", { class: "pc-semantics", "data-testid": `plugin-semantics-${id}@${version}`, text: entry.eventSemantics || entry.description || "未登记事件语义" }),
    h("dl", { class: "pc-facts" }, ...facts.flatMap(([label, value]) => [h("dt", { text: label }), h("dd", { text: value })])),
    replaces ? h("div", { class: "pc-replacement small", "data-testid": `plugin-replacement-${id}@${version}` },
      icon("git-compare", 14), h("span", { text: `替代/迁移：${entry.deprecation?.deprecated ? `由 ${replaces} 替代` : `取代 ${replaces}`}` }),
      h("span", { class: "muted", text: entry.deprecation?.note || "" })) : null,
    h("div", { class: "pc-boundary", "data-testid": `plugin-boundary-${id}@${version}` }, icon("info", 15), h("span", { text: entry.boundary || "未登记能力边界" })),
    h("div", { class: "pc-card-actions" },
      h("a", { class: "btn small primary", href: pluginDetailHref(entry, back), "data-testid": `plugin-open-${id}@${version}` }, icon("article", 14), entry.installed ? (entry.uninstalled ? "查看历史版本与恢复" : "查看版本详情") : "查看职责与安装边界"),
      h("span", { class: "small muted", text: entry.installed ? (entry.uninstalled ? `已卸载于 ${formatTime(entry.uninstalledAtMs)} · 历史制品保留` : `安装于 ${formatTime(entry.installedAtMs)}`) : "尚未安装到当前目录" })));
}

function renderPlugins() {
  if (state.pluginCatalogError && !state.pluginCatalog) { viewEl.appendChild(pluginCatalogErrorNode()); return; }
  if (!state.pluginCatalog) {
    viewEl.appendChild(state.pluginCatalogSkeletonVisible ? renderPluginsSkeleton() : h("div", { class: "card card-pad muted", "data-testid": "plugins-loading", text: "正在读取插件目录与职责清单…" }));
    return;
  }
  const catalog = state.pluginCatalog;
  const filters = pluginActiveFilters();
  const allEntries = catalog.items || [];
  const matched = allEntries.filter((entry) => pluginEntryMatches(entry, filters));
  const totalPages = Math.max(1, Math.ceil(matched.length / PLUGIN_PAGE_SIZE));
  const page = Math.min(Math.max(1, Number(state.route.page) || 1), totalPages);
  const pageItems = matched.slice((page - 1) * PLUGIN_PAGE_SIZE, page * PLUGIN_PAGE_SIZE);
  const currentHash = location.hash || "#/plugins";
  const back = currentHash;
  const summary = catalog.summary || {};
  const pageContent = h("div", { class: "stack pc-page", "data-testid": "plugins-page", "data-catalog-revision": String(catalog.catalogRevision ?? "") });

  pageContent.appendChild(pageHead("插件中心", "按连接器家族与读写能力查看插件职责、边界、固定版本与真实引用；从目录进入版本详情核对字段、权限、摘要和关联对象。", [
    state.boot?.caller?.role === "admin"
      ? h("a", { class: "btn primary", href: "#/plugin-import", "data-testid": "plugin-import-open" }, icon("upload", 15), "导入插件包")
      : null,
    h("button", { class: "btn", type: "button", "data-testid": "plugins-refresh", disabled: state.pluginCatalogLoading,
      onClick: async () => {
        state.pluginCatalogError = null;
        state.pluginCatalogLoading = true;
        render();
        await loadPluginCatalogData(routeGeneration, { force: true });
        if (state.route.view === "plugins") render();
      } }, icon(state.pluginCatalogLoading ? "refresh" : "refresh", 15), state.pluginCatalogLoading ? "刷新中…" : "刷新目录"),
  ]));

  pageContent.appendChild(notice("info", "目录发现只读，且注册目录 ≠ 运行时已加载",
    "浏览目录与版本详情只解析静态清单/表单、目录记录与 Worker 心跳快照，不启动插件进程、不实例化 WASM、不提交作业。管理员可通过“导入插件包”离线导入（T11）并管理版本；Worker 注册只表示固定版本可调度资格。运行时清单（T12）来自在线 Worker 的本机注册表：只列出真实任务加载的 WASM 模块/实例与原生受控进程，空闲时为空。",
    { testId: "plugins-registry-vs-runtime" }));

  const runtime = catalog.runtime || {};
  const runtimeLoaded = runtime.available
    ? (runtime.state === "loaded" ? `${runtime.loadedArtifactCount ?? 0} 个已加载` : runtime.state === "releasing" ? "释放宽限中" : "当前未加载")
    : "暂无数据";
  pageContent.appendChild(h("div", { class: "pc-stats", "data-testid": "plugins-stats" },
    h("div", { class: "pc-stat" }, h("span", { class: "pc-stat-label", text: "职责条目" }), h("strong", { "data-testid": "plugin-stat-inventory", text: `${summary.inventory ?? allEntries.length}` }), h("span", { class: "small muted", text: `内置 ${summary.known ?? "—"} · 已安装 ${summary.installed ?? "—"}` })),
    h("div", { class: "pc-stat" }, h("span", { class: "pc-stat-label", text: "已启用" }), h("strong", { "data-testid": "plugin-stat-enabled", text: `${summary.enabled ?? "—"}` }), h("span", { class: "small muted", text: "停用只阻止新准备/执行前复核" })),
    h("div", { class: "pc-stat" }, h("span", { class: "pc-stat-label", text: "Worker 已注册" }), h("strong", { "data-testid": "plugin-stat-registered", text: `${summary.registered ?? "—"}` }), h("span", { class: "small muted", text: "注册快照，不代表已加载" })),
    h("div", { class: "pc-stat" }, h("span", { class: "pc-stat-label", text: "运行时加载清单" }), h("strong", { "data-testid": "plugin-stat-runtime", text: runtimeLoaded }), h("span", { class: "small muted", text: runtime.available ? `${runtime.loadedWorkerCount ?? 0} 台 Worker 加载 · ${runtime.activeReferences ?? 0} 个引用 · 空闲为 0` : (runtime.note || "在线 Worker 尚未上报运行时清单") }))));

  const runtimePanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugins-runtime-panel" },
    h("div", { class: "section-title" },
      h("h2", {}, icon("activity", 18), "运行时加载清单"),
      h("div", { class: "row" },
        runtime.available ? runtimeStateBadge(runtime.state) : h("span", { class: "badge muted", text: "暂无数据" }),
        h("button", { class: "btn small", type: "button", "data-testid": "plugins-runtime-refresh", disabled: state.pluginCatalogLoading,
          onClick: async () => { state.pluginCatalogError = null; state.pluginCatalogLoading = true; render(); await loadPluginCatalogData(routeGeneration, { force: true }); if (state.route.view === "plugins") render(); } },
          icon("refresh", 14), state.pluginCatalogLoading ? "刷新中…" : "刷新运行时"))),
    h("p", { class: "small muted", text: runtime.available
      ? `${runtime.note || ""} 生成于 ${formatTime(runtime.generatedAtMs)}；仅统计在线 Worker，离线节点显示为未知而不计入已加载。`
      : (runtime.note || "当前没有在线 Worker 运行时快照；注册目录仍可在下方查看，但不代表已加载。") }));
  if (runtime.available) {
    const workers = runtime.workers || [];
    if (workers.length) {
      runtimePanel.appendChild(h("div", { class: "runtime-workers", "data-testid": "plugins-runtime-workers" },
        ...workers.map((worker) => runtimeWorkerRow(worker))));
    }
    const artifacts = runtime.artifacts || [];
    if (artifacts.length) {
      runtimePanel.appendChild(h("div", { class: "stack runtime-artifacts", "data-testid": "plugins-runtime-artifacts" },
        ...artifacts.map((artifact) => runtimeArtifactNode(artifact, { showWorker: true }))));
    } else {
      runtimePanel.appendChild(h("div", { class: "empty-state runtime-empty", "data-testid": "plugins-runtime-empty" },
        h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("plug", 20)),
        h("div", {},
          h("strong", { text: "当前没有已加载的插件代码" }),
          h("div", { class: "small muted", text: "只有真实任务运行或处于释放宽限期时才会出现条目；注册目录与安装目录不在此计数。最近释放记录如下。" }))));
    }
    const releases = runtime.releases || [];
    if (releases.length) {
      runtimePanel.appendChild(h("details", { class: "runtime-releases", open: artifacts.length === 0, "data-testid": "plugins-runtime-releases" },
        disclosureSummary({ text: `最近释放记录（${releases.length} 条）` }),
        h("div", { class: "stack runtime-release-list" }, ...releases.map((release) => runtimeReleaseNode(release)))));
    }
  }
  pageContent.appendChild(runtimePanel);

  const familyOptions = [["all", "全部连接器家族"], ...(catalog.families || []).map((family) => [family.id, `${family.name}（${family.itemCount}）`])];
  const filterForm = h("form", { class: "card card-pad pc-filters", "data-testid": "plugins-filters", role: "search", "aria-label": "筛选插件目录",
    onSubmit: (event) => {
      event.preventDefault();
      const values = new FormData(event.currentTarget);
      const value = (key) => String(values.get(key) || "").trim();
      pluginListNavigate({
        q: value("q"), pluginType: value("type") === "all" ? null : value("type"),
        capability: value("capability") === "all" ? null : value("capability"),
        status: value("status") === "all" ? null : value("status"),
        family: value("family") === "all" ? null : value("family"), page: 1,
      });
    } },
    h("label", { class: "pc-field pc-field-search" }, h("span", { text: "搜索" }),
      h("input", { type: "search", name: "q", class: "input", value: filters.q, placeholder: "ID、名称、能力、格式、事件语义", "data-testid": "plugins-search", maxlength: "80" })),
    h("label", { class: "pc-field" }, h("span", { text: "方向 / 类型" }),
      h("select", { name: "type", class: "input", "data-testid": "plugins-filter-type" }, ...PLUGIN_TYPE_FILTERS.map(([value, label]) => h("option", { value, selected: filters.type === value, text: label })))),
    h("label", { class: "pc-field" }, h("span", { text: "能力" }),
      h("select", { name: "capability", class: "input", "data-testid": "plugins-filter-capability" }, ...PLUGIN_CAPABILITY_FILTERS.map(([value, label]) => h("option", { value, selected: filters.capability === value, text: label })))),
    h("label", { class: "pc-field" }, h("span", { text: "状态" }),
      h("select", { name: "status", class: "input", "data-testid": "plugins-filter-status" }, ...PLUGIN_STATUS_FILTERS.map(([value, label]) => h("option", { value, selected: filters.status === value, text: label })))),
    h("label", { class: "pc-field" }, h("span", { text: "分类 / 家族" }),
      h("select", { name: "family", class: "input", "data-testid": "plugins-filter-family" }, ...familyOptions.map(([value, label]) => h("option", { value, selected: filters.family === value, text: label })))),
    h("div", { class: "pc-filter-actions" },
      h("button", { type: "submit", class: "btn primary", "data-testid": "plugins-apply-filters" }, icon("search", 15), "应用筛选"),
      h("button", { type: "button", class: "btn", "data-testid": "plugins-reset-filters",
        onClick: () => pluginListNavigate({ q: "", pluginType: null, capability: null, status: null, family: null, page: 1 }) }, "清除筛选")));
  pageContent.appendChild(filterForm);

  pageContent.appendChild(h("div", { class: "row between pc-result-head" },
    h("div", { class: "row" }, h("span", { class: "badge accent", text: `共 ${matched.length} 项` }),
      h("span", { class: "small muted", "data-testid": "plugins-result-count", text: matched.length ? `第 ${page} / ${totalPages} 页 · 按连接器家族与能力聚合` : "没有符合条件的插件" })),
    (filters.q || filters.type !== "all" || filters.capability !== "all" || filters.status !== "all" || filters.family !== "all")
      ? h("span", { class: "small muted", "data-testid": "plugins-active-filters", text: "已应用筛选；筛选条件已写入地址，刷新/返回保留。" }) : null));

  if (!matched.length) {
    pageContent.appendChild(h("div", { class: "card empty-state pc-empty", "data-testid": "plugins-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("search", 22)),
      h("h2", { text: "没有符合条件的插件" }),
      h("p", { text: "当前筛选条件下没有职责条目。可清除关键词或切换方向、能力、状态、家族；不会修改任何插件或任务。" }),
      h("div", { class: "actions" }, h("button", { type: "button", class: "btn primary", "data-testid": "plugins-empty-reset",
        onClick: () => pluginListNavigate({ q: "", pluginType: null, capability: null, status: null, family: null, page: 1 }) }, "清除筛选并查看全部"))));
    viewEl.appendChild(pageContent);
    return;
  }

  const familiesById = new Map((catalog.families || []).map((family) => [family.id, family]));
  const orderedFamilies = [];
  for (const family of catalog.families || []) if (pageItems.some((entry) => entry.family?.id === family.id)) orderedFamilies.push(family);
  for (const entry of pageItems) {
    const family = entry.family || { id: "ext:other", name: "已安装的扩展插件" };
    if (!orderedFamilies.some((item) => item.id === family.id)) orderedFamilies.push(familiesById.get(family.id) || family);
  }
  for (const family of orderedFamilies) {
    const familyEntries = pageItems.filter((entry) => (entry.family?.id || "ext:other") === (family.id || "ext:other"));
    if (!familyEntries.length) continue;
    const groups = (family.capabilityGroups || []).filter((group) => familyEntries.some((entry) => entry.capability === group.capability));
    for (const entry of familyEntries) {
      if (!groups.some((group) => group.capability === entry.capability)) groups.push({
        capability: entry.capability, label: pluginCapabilityText(entry), description: "未登记内置职责含义；按清单与任务事实展示。",
      });
    }
    const section = h("section", { class: "card card-pad pc-family", "data-testid": `plugin-family-${family.id}` },
      h("div", { class: "pc-family-head" },
        h("div", {}, h("h2", {}, icon("plug", 18), family.name || family.id),
          h("p", { class: "small muted pc-family-summary", text: family.summary || "" })),
        h("div", { class: "row pc-family-counts" },
          h("span", { class: "badge muted", text: `本页 ${familyEntries.length} / 共 ${family.itemCount ?? familyEntries.length} 项` }),
          h("span", { class: "badge ok", text: `已启用 ${family.enabledCount ?? 0}` }),
          h("span", { class: "badge accent", text: `可调度 ${family.registeredCount ?? 0}` }))),
      family.boundary ? h("div", { class: "pc-family-boundary small" }, icon("info", 15), h("span", { text: family.boundary })) : null,
      family.policy ? h("div", { class: "pc-family-policy small" }, icon("git-compare", 15), h("span", { text: `迁移/弃用策略：${family.policy}` })) : null,
      ...groups.map((group) => h("div", { class: "pc-capability-group", "data-testid": `plugin-group-${family.id}-${group.capability}` },
        h("div", { class: "pc-capability-head" },
          h("h3", { text: group.label || pluginCapabilityText({ capability: group.capability }) }),
          h("span", { class: "small muted", text: group.description || "" })),
        h("div", { class: "pc-grid" }, ...familyEntries.filter((entry) => entry.capability === group.capability).map((entry) => pluginEntryCard(entry, family, back))))));
    pageContent.appendChild(section);
  }

  const pagerNode = pager({
    page, total: matched.length, pageSize: PLUGIN_PAGE_SIZE,
    onPage: (next) => pluginListNavigate({ page: next }), label: "插件目录分页",
  });
  if (pagerNode) pageContent.appendChild(pagerNode);
  pageContent.appendChild(h("p", { class: "small muted pc-footnote", "data-testid": "plugins-boundaries",
    text: `发现/详情不执行插件代码；离线导入与版本管理（T11）已由管理员使用；按任务运行时加载/卸载（T12）已交付，运行时清单仅来自在线 Worker 心跳中的本机注册表，空闲或离线不作为已加载。当前目录修订 ${catalog.catalogRevision ?? "—"}，数据生成于 ${formatTime(catalog.generatedAtMs)}。` }));
  viewEl.appendChild(pageContent);
}

async function loadPluginCatalogData(generation, { force = false } = {}) {
  if (!force && state.pluginCatalog && !state.pluginCatalogError) return;
  const token = ++state.pluginCatalogToken;
  state.pluginCatalogLoading = true;
  state.pluginCatalogError = null;
  state.pluginCatalogSkeletonVisible = false;
  if (state.pluginCatalogTimer) clearTimeout(state.pluginCatalogTimer);
  state.pluginCatalogTimer = setTimeout(() => {
    state.pluginCatalogTimer = null;
    if (token === state.pluginCatalogToken && state.pluginCatalogLoading && generation === routeGeneration) {
      state.pluginCatalogSkeletonVisible = true;
      if (state.route.view === "plugins") render();
    }
  }, SKELETON_DELAY_MS);
  try {
    const response = await api.pluginCatalog({ pageSize: 200 });
    if (token !== state.pluginCatalogToken) return;
    state.pluginCatalog = response.result;
    state.catalogRevision = response.result.catalogRevision;
    state.pluginCatalogError = null;
  } catch (error) {
    if (state.expired || token !== state.pluginCatalogToken) return;
    state.pluginCatalogError = error;
  } finally {
    if (state.pluginCatalogTimer) { clearTimeout(state.pluginCatalogTimer); state.pluginCatalogTimer = null; }
    if (token === state.pluginCatalogToken) {
      state.pluginCatalogLoading = false;
      state.pluginCatalogSkeletonVisible = false;
    }
  }
}

async function loadPluginsRoute(generation, options = {}) {
  await loadPluginCatalogData(generation, options);
}

function pluginBackHref() {
  const back = state.route.back || "";
  const allowed = ["#/plugins", "#/node", "#/job", "#/connection", "#/sync", "#/builder", "#/drafts", "#/queue", "#/nodes"];
  return back && allowed.some((prefix) => back.startsWith(prefix)) ? back : "#/plugins";
}

function pluginBackLabel() {
  const back = state.route.back || "";
  return back.startsWith("#/node") ? "返回 Worker 插件分区"
    : back.startsWith("#/job") ? "返回作业详情"
      : back.startsWith("#/connection") ? "返回数据连接"
        : back.startsWith("#/sync") ? "返回同步任务"
          : back.startsWith("#/plugins") ? "返回插件目录" : "返回插件中心";
}

function pluginCopyButton(text, label, testId, okLabel = "已复制") {
  const btn = h("button", { type: "button", class: "btn small", "data-testid": testId, "aria-label": `${label}：${text}`, title: `${label}：${text}` },
    icon("clipboard", 14), h("span", { text: label }));
  btn.addEventListener("click", async () => {
    const copied = await copyText(text);
    const span = btn.querySelector("span");
    if (copied) {
      setToast(`${okLabel}：${text.length > 96 ? `${text.slice(0, 96)}…` : text}`, "ok");
      if (span) span.textContent = "已复制";
      setTimeout(() => { if (span) span.textContent = label; }, 1200);
    } else {
      setToast(`复制失败，请手动选择：${text}`, "error");
    }
  });
  return btn;
}

function pluginCatalogEntryFor(key) {
  return (state.pluginCatalog?.items || []).find((entry) => `${entry.id}@${entry.version}` === key) || null;
}

function pluginReferenceUnavailable(title, note) {
  return h("div", { class: "pc-ref-block" }, h("h4", { text: title }), notice("warn", "当前身份无权读取该关联对象", note, { testId: "plugin-reference-restricted" }));
}

function pluginReferenceEmpty(title, text) {
  return h("div", { class: "pc-ref-block" }, h("h4", { text: title }), h("p", { class: "small muted", text }));
}

function renderPluginReferences(detail, currentHash) {
  const refs = detail.references || {};
  const parts = [];
  const refList = (testId, items, renderItem) => h("div", { class: "pc-ref-list", "data-testid": testId }, ...items.map(renderItem));
  const workerRefs = refs.workers || {};
  if (workerRefs.available) {
    const online = workerRefs.online || [];
    const offline = workerRefs.offline || [];
    const allWorkers = [...online.map((worker) => ({ worker, online: true })), ...offline.map((worker) => ({ worker, online: false }))];
    const rows = allWorkers.map(({ worker, online: isOnline }) =>
      h("div", { class: "pc-ref-row", "data-testid": `plugin-worker-ref-${worker.id}` },
        icon("dns", 15),
        h("a", { class: "mono", href: routeHash("node", { workerId: worker.id, tab: "plugins", plugin: `${detail.id}@${detail.version}`, back: currentHash }), text: worker.id }),
        h("span", { class: `badge ${isOnline ? "ok" : "muted"}`, text: isOnline ? "在线注册" : "最近离线" }),
        h("span", { class: "small muted", text: `最后心跳 ${formatTime(worker.lastHeartbeatAtMs)}` })));
    parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-workers" },
      h("h4", { text: `Worker 注册引用（在线 ${online.length} · 最近离线 ${offline.length}）` }),
      allWorkers.length ? refList("plugin-worker-refs", allWorkers, ({ worker, online: isOnline }) =>
        h("div", { class: "pc-ref-row", "data-testid": `plugin-worker-ref-${worker.id}` },
          icon("dns", 15),
          h("a", { class: "mono", href: routeHash("node", { workerId: worker.id, tab: "plugins", plugin: `${detail.id}@${detail.version}`, back: currentHash }), text: worker.id }),
          h("span", { class: `badge ${isOnline ? "ok" : "muted"}`, text: isOnline ? "在线注册" : "最近离线" }),
          h("span", { class: "small muted", text: `最后心跳 ${formatTime(worker.lastHeartbeatAtMs)}` })))
        : h("p", { class: "small muted", "data-testid": "plugin-worker-refs-empty", text: "当前没有 Worker 注册该固定版本；启用后需 Worker 重载目录并重新注册。" })));
  } else {
    parts.push(pluginReferenceUnavailable("Worker 注册引用", workerRefs.note || "当前进程未汇总 Worker 注册目录。"));
  }
  const jobs = refs.jobs || {};
  const jobItems = jobs.items || [];
  if (jobs.available) {
    if (jobItems.length) {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-jobs" },
        h("h4", { text: `关联调度作业（显示 ${jobItems.length} / 扫描 ${jobs.scanned ?? "—"}${jobs.truncated ? "，已截断" : ""}）` }),
        refList("plugin-job-refs", jobItems, (job) =>
          h("div", { class: "pc-ref-row", "data-testid": `plugin-job-ref-${job.jobId}` },
            icon("activity", 15),
            h("a", { class: "mono", href: routeHash("job", { jobId: job.jobId, back: currentHash }), text: job.jobId }),
            h("span", { class: "badge muted", text: job.state || "—" }),
            job.syncId ? h("a", { class: "small mono", href: routeHash("sync", { syncId: job.syncId, back: currentHash }), text: job.syncId }) : null,
            h("span", { class: "small mono muted", title: job.digest || "", text: `作业固定摘要 ${job.digest ? `${job.digest.slice(0, 16)}…` : "未记录"}` })))));
    } else {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-jobs-empty" },
        h("h4", { text: "关联调度作业" }),
        h("p", { class: "small muted", text: "最近有界扫描中暂无固定引用该版本的作业；历史任务不受目录启停影响。" })));
    }
  } else {
    parts.push(pluginReferenceUnavailable("关联调度作业", jobs.note || "当前身份无权读取作业记录。"));
  }
  const syncs = refs.syncs || {};
  const syncItems = syncs.items || [];
  if (syncs.available) {
    if (syncItems.length) {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-syncs" },
        h("h4", { text: `关联同步任务（${syncItems.length} / 共 ${syncs.total ?? syncItems.length}${syncs.truncated ? "，已截断" : ""}）` }),
        refList("plugin-sync-refs", syncItems, (sync) =>
          h("div", { class: "pc-ref-row", "data-testid": `plugin-sync-ref-${sync.id}-${sync.side}` },
            icon("sync", 15),
            h("a", { class: "mono", href: routeHash("sync", { syncId: sync.id, back: currentHash }), text: sync.id }),
            h("span", { class: "badge accent", text: sync.side === "source" ? "来源" : "写入目标" }),
            h("span", { class: "badge muted", text: sync.status || "—" }),
            sync.table ? h("span", { class: "small muted", text: `表 ${sync.table}` }) : null))));
    } else {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-syncs-empty" },
        h("h4", { text: "关联同步任务" }),
        h("p", { class: "small muted", text: "当前没有同步任务固定引用该版本。" })));
    }
  } else {
    parts.push(pluginReferenceUnavailable("关联同步任务", syncs.note || "当前身份无权读取同步任务。"));
  }
  const connections = refs.connections || {};
  const connectionItems = connections.items || [];
  if (connections.available) {
    if (connectionItems.length) {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-connections" },
        h("h4", { text: `关联数据连接（${connectionItems.length} / 共 ${connections.total ?? connectionItems.length}${connections.truncated ? "，已截断" : ""}）` }),
        refList("plugin-connection-refs", connectionItems, (connection) =>
          h("div", { class: "pc-ref-row", "data-testid": `plugin-connection-ref-${connection.id}` },
            icon("link", 15),
            h("a", { class: "mono", href: routeHash("connection", { connectionId: connection.id, back: currentHash }), text: connection.id }),
            h("span", { class: "small muted", text: `${connection.name || ""} · ${connection.side === "source" ? "来源" : "目标"} · 修订 ${connection.revision ?? "—"}` })))));
    } else {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-connections-empty" },
        h("h4", { text: "关联数据连接" }),
        h("p", { class: "small muted", text: "当前没有数据连接绑定该版本。" })));
    }
  } else {
    parts.push(pluginReferenceUnavailable("关联数据连接", connections.note || "当前身份无权读取数据连接。"));
  }
  const plans = refs.plans || {};
  const planItems = plans.items || [];
  if (plans.available) {
    if (planItems.length) {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-plans" },
        h("h4", { text: `已发布任务版本引用（${planItems.length} / 共 ${plans.total ?? planItems.length}${plans.truncated ? "，已截断" : ""}）` }),
        refList("plugin-plan-refs", planItems, (plan) =>
          h("div", { class: "pc-ref-row", "data-testid": `plugin-plan-ref-${plan.planId}` },
            icon("builder", 15),
            h("span", { class: "mono", text: plan.planId || `${plan.taskId}@${plan.version}` }),
            h("span", { class: "badge muted", text: "固定计划" }),
            h("span", { class: "small muted", text: `节点 ${(plan.nodes || []).map((node) => `${node.nodeId}: ${node.digest ? `${node.digest.slice(0, 12)}…` : "无摘要"}`).join("、")}` })))));
    } else {
      parts.push(h("div", { class: "pc-ref-block", "data-testid": "plugin-ref-plans-empty" },
        h("h4", { text: "已发布任务版本引用" }),
        h("p", { class: "small muted", text: "当前没有已发布计划在节点中固定引用该版本。" })));
    }
  } else {
    parts.push(pluginReferenceUnavailable("已发布任务版本引用", plans.note || "当前身份无权读取已发布计划。"));
  }
  return h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-references-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("link", 18), "关联任务、连接与 Worker（真实引用）"),
      h("span", { class: "small muted", text: "来自调度作业、同步、连接、发布计划与 Worker 注册快照；只读，不改写固定摘要。" })),
    h("div", { class: "pc-ref-grid" }, ...parts));
}

function pluginFieldRows(fields = []) {
  if (!fields.length) return h("p", { class: "small muted", "data-testid": "plugin-form-empty", text: "该插件没有额外配置字段。" });
  return h("div", { class: "table-wrap" },
    h("table", { class: "data-table pc-form-table", "data-testid": "plugin-form-table" },
      h("thead", {}, h("tr", {}, ...["字段", "键", "组件", "必填", "默认值", "选项"].map((label) => h("th", { text: label })))),
      h("tbody", {}, ...fields.map((field) => h("tr", { "data-testid": `plugin-field-${field.key}` },
        h("td", { text: field.label || "—" }),
        h("td", { class: "mono", text: field.key || "—" }),
        h("td", { class: "mono", text: field.component || "—" }),
        h("td", { text: field.required ? "是" : "否" }),
        h("td", { class: "mono", text: field.default === undefined || field.default === null ? "—" : (typeof field.default === "string" ? field.default : JSON.stringify(field.default)) }),
        h("td", { class: "small", text: (field.options || []).join(" / ") || "—" }))))));
}

function pcKv(pairs) {
  return h("dl", { class: "pc-kv" }, ...pairs.flatMap(([label, value]) => [h("dt", { text: label }), h("dd", {}, value)]));
}

/* --------------------- T11 offline import and version management --------------------- */

function semverCompare(left, right) {
  const parse = (value) => {
    const [core, pre = null] = String(value || "").split("-", 2);
    const numbers = core.split(".").map((part) => Number.parseInt(part, 10) || 0);
    return { numbers: [numbers[0] || 0, numbers[1] || 0, numbers[2] || 0], pre };
  };
  const a = parse(left), b = parse(right);
  for (let index = 0; index < 3; index += 1) {
    if (a.numbers[index] !== b.numbers[index]) return a.numbers[index] > b.numbers[index] ? 1 : -1;
  }
  if (a.pre === b.pre) return 0;
  if (a.pre === null) return 1;
  if (b.pre === null) return -1;
  return a.pre > b.pre ? 1 : -1;
}

function pluginImportHref(back = null) {
  return back ? routeHash("plugin-import", { back }) : "#/plugin-import";
}

function pluginReferenceBlockers(error) {
  const details = error?.details || {};
  const refs = details.references || {};
  const rows = [];
  for (const job of (refs.jobs?.items || [])) rows.push(h("li", {}, "调度作业 ", h("a", { class: "mono", href: routeHash("job", { jobId: job.jobId, back: location.hash }), text: job.jobId }), `（${job.state || "—"}）`));
  for (const plan of (refs.plans?.items || [])) rows.push(h("li", {}, "已发布计划 ", h("span", { class: "mono", text: plan.planId || `${plan.taskId}@${plan.version}` })));
  for (const sync of (refs.syncs?.items || [])) rows.push(h("li", {}, "同步任务 ", h("a", { class: "mono", href: routeHash("sync", { syncId: sync.id, back: location.hash }), text: sync.id }), `（${sync.side === "source" ? "来源" : "目标"} · ${sync.status || "—"}）`));
  for (const connection of (refs.connections?.items || [])) rows.push(h("li", {}, "数据连接 ", h("a", { class: "mono", href: routeHash("connection", { connectionId: connection.id, back: location.hash }), text: connection.id }), `（${connection.name || "—"}）`));
  for (const dependent of (details.dependents || [])) rows.push(h("li", {}, "依赖插件 ", h("span", { class: "mono", text: `${dependent.id}@${dependent.version}` }), dependent.enabled ? "（已启用）" : "（已停用）"));
  if (!rows.length && refs.truncated) rows.push(h("li", { text: "引用扫描达到上限，无法证明未被引用；请先减少引用对象或归档相关任务后重试。" }));
  return rows;
}

function renderPluginVersions(detail, currentHash) {
  const versions = [...(detail.versions || [])].sort((left, right) => semverCompare(right.version, left.version));
  const admin = state.boot?.caller?.role === "admin";
  const busy = state.pluginVersionBusy;
  const current = detail.version;
  const error = state.pluginVersionError;
  const panel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-versions-panel" },
    h("div", { class: "section-title" },
      h("h2", {}, icon("git-compare", 18), "版本与可调度状态（升级 / 回退 / 启停 / 卸载）"),
      h("span", { class: "badge muted", text: `同一 id 共 ${versions.length} 个已登记版本` })));
  panel.appendChild(notice("info", "版本固定、旧版保留、切换需确认",
    "升级/回退只切换“可调度版本”：目标版本启用、同 id 其它已启用版本停用，旧版记录、制品对象与固定摘要全部保留；已发布任务固定原版本与摘要，不会静默改变。启用/停用仍可多版本同时启用；卸载只在没有任何任务/计划/同步/连接/依赖引用时允许，且不删除任何历史记录与制品。",
    { testId: "plugin-version-policy" }));
  if (error) {
    const blockers = pluginReferenceBlockers(error);
    panel.appendChild(errorNotice(error, {
      title: "版本操作未完成", testId: "plugin-version-error",
      object: `插件 ${detail.id} 的版本操作`,
      impact: "可调度版本与卸载状态未按本次请求改变；历史版本、制品与已发布任务保持不变。",
      next: error.code === "plugin_in_use"
        ? "先迁移/删除错误详情列出的引用对象或依赖插件，再重试卸载；不得删除旧制品来绕过引用检查。"
        : (error.code === "plugin_references_incomplete" ? "引用扫描达到上限，暂不能证明空闲；先减少引用对象后重试。" : "刷新详情核对当前版本状态后重试；如仍失败请复制错误码联系管理员。"),
    }));
    if (blockers.length) panel.appendChild(h("div", { class: "pi-blocker-list", "data-testid": "plugin-uninstall-blockers" },
      h("strong", { text: "仍被引用的对象（卸载已拒绝）" }), h("ul", {}, ...blockers)));
  }
  const rows = versions.map((row) => {
    const isCurrent = row.version === current;
    const key = `${detail.id}@${row.version}`;
    const direction = semverCompare(row.version, current) > 0 ? "upgrade" : "rollback";
    const switchAllowed = admin && !row.uninstalled && !detail.status?.uninstalled && detail.status?.enabled && !isCurrent;
    return h("div", { class: `pi-version-row${isCurrent ? " current" : ""}${row.uninstalled ? " uninstalled" : ""}`, "data-testid": `plugin-version-${row.version}` },
      h("div", { class: "pi-version-main" },
        h("div", { class: "row pi-version-title" },
          h("a", { class: "mono pi-version-link", href: pluginDetailHref({ id: detail.id, version: row.version }, currentHash), "data-testid": `plugin-version-link-${row.version}` }, `v${row.version}`),
          isCurrent ? h("span", { class: "badge accent", text: "当前查看" }) : null,
          row.uninstalled ? h("span", { class: "badge muted", text: "已卸载 · 历史保留" })
            : row.enabled ? h("span", { class: "badge ok", text: "已启用 · 可进入调度" }) : h("span", { class: "badge warn", text: "已停用" }),
          row.enabled && !row.uninstalled && row.current && detail.status?.registered ? h("span", { class: "badge accent", text: "Worker 已注册" }) : null),
        h("div", { class: "small muted pi-version-meta" },
          `产物摘要 ${row.digest ? `${row.digest.slice(0, 16)}…` : "—"} · 安装于 ${formatTime(row.installedAtMs)}${row.installedAtMs ? "" : "（未知）"} · 渠道 ${row.installKind === "upload" ? "浏览器离线导入" : row.installKind === "directory" ? "本地目录" : row.installKind === "archive" ? "本地 tar" : "未记录"}${row.uninstalledAtMs ? ` · 卸载于 ${formatTime(row.uninstalledAtMs)}` : ""}`),
        row.digest ? h("div", { class: "small mono muted pi-version-digest", text: `固定摘要 ${row.digest}` }) : null),
      h("div", { class: "pi-version-actions" },
        admin && !row.uninstalled && !row.enabled ? h("button", { type: "button", class: "btn small", "data-testid": `plugin-version-enable-${row.version}`, disabled: Boolean(busy), onClick: () => pluginVersionAction("enable", row.version) }, icon(busy === `enable:${row.version}` ? "refresh" : "play", 14), "启用") : null,
        admin && !row.uninstalled && row.enabled ? h("button", { type: "button", class: "btn small", "data-testid": `plugin-version-disable-${row.version}`, disabled: Boolean(busy), onClick: () => pluginVersionAction("disable", row.version) }, icon(busy === `disable:${row.version}` ? "refresh" : "pause", 14), "停用") : null,
        switchAllowed ? h("button", { type: "button", class: "btn small", "data-testid": `plugin-switch-to-${row.version}`, disabled: Boolean(busy), title: direction === "upgrade" ? "升级：把目标版本设为可调度，保留旧版" : "回退：把旧版设为可调度，保留新版本", onClick: () => pluginVersionAction("switch", row.version) }, icon(busy === `switch:${row.version}` ? "refresh" : "git-compare", 14), direction === "upgrade" ? "升级到此版本" : "回退到此版本") : null,
        admin && !row.uninstalled ? h("button", { type: "button", class: "btn small danger", "data-testid": `plugin-uninstall-${row.version}`, disabled: Boolean(busy), title: "卸载前会检查作业/计划/同步/连接与依赖引用", onClick: () => pluginVersionAction("uninstall", row.version) }, icon(busy === `uninstall:${row.version}` ? "refresh" : "delete", 14), "卸载") : null,
        admin && row.uninstalled ? h("a", { class: "btn small ghost", href: pluginImportHref(currentHash), "data-testid": `plugin-version-reimport-${row.version}` }, icon("upload", 14), "导入同版恢复") : null));
  });
  panel.appendChild(rows.length ? h("div", { class: "pi-version-list" }, ...rows) : h("p", { class: "small muted", text: "当前没有已登记的版本。" }));
  const dependencies = detail.dependencies || [];
  const dependents = detail.dependents || [];
  const dependencyRow = (item, testId) => h("div", { class: "pi-dep-row", "data-testid": testId },
    icon("link", 14), h("span", { class: "mono", text: `${item.id}@${item.version || "*"}` }),
    h("span", { class: `badge ${item.satisfied ? "ok" : "danger"}`, text: item.satisfied ? "依赖已满足" : item.state === "disabled" ? "依赖已停用" : item.state === "uninstalled" ? "依赖已卸载" : "缺少依赖" }),
    item.resolvedVersion ? h("span", { class: "small muted", text: `解析为 ${item.resolvedVersion}（${item.requiredBy || "—"} 声明）` }) : h("span", { class: "small muted", text: item.message || `约束 ${item.constraint}` }));
  panel.appendChild(h("div", { class: "pi-dep-grid" },
    h("div", { class: "pi-dep-block", "data-testid": "plugin-dependencies" },
      h("h4", { text: "声明的离线依赖（已安装目录解析）" }),
      dependencies.length ? h("div", { class: "pi-dep-list" }, ...dependencies.map((item, index) => dependencyRow(item, `plugin-dependency-${index}`))) : h("p", { class: "small muted", text: "该版本没有声明依赖。" })),
    h("div", { class: "pi-dep-block", "data-testid": "plugin-dependents" },
      h("h4", { text: "依赖本版本的其它已安装插件" }),
      dependents.length ? h("div", { class: "pi-dep-list" }, ...dependents.map((item, index) => h("div", { class: "pi-dep-row", "data-testid": `plugin-dependent-${index}` },
        icon("plug", 14), h("a", { class: "mono", href: pluginDetailHref(item, currentHash), text: `${item.id}@${item.version}` }), h("span", { class: `badge ${item.enabled ? "ok" : "muted"}`, text: item.enabled ? "已启用" : "已停用" })))) : h("p", { class: "small muted", text: "没有其它已安装插件声明依赖该版本。" }))));
  return panel;
}

async function pluginVersionAction(action, targetVersion) {
  const detail = state.pluginDetail;
  if (!detail || state.pluginVersionBusy) return;
  const key = `${detail.id}@${targetVersion}`;
  const direction = semverCompare(targetVersion, detail.version) > 0 ? "upgrade" : "rollback";
  const labels = {
    enable: ["启用插件版本？", `启用 ${key} 后新任务可选择该版本；不会自动让 Worker 加载或替换运行中任务，Worker 需重载目录更新注册快照。`, "确认启用", "primary"],
    disable: ["停用插件版本？", `停用 ${key} 后新任务准备和执行前复核会被阻止；不删除历史、旧制品与已发布任务。已发布任务仍固定原版本与摘要，不会静默改用其它版本。`, "确认停用", "danger"],
    uninstall: ["卸载插件版本？", `卸载 ${key} 前会检查调度作业、已发布计划、同步任务、数据连接与其它插件的依赖引用；存在任何引用或依赖会拒绝并列出对象。未被引用时只把该版本移出可调度目录（已卸载/停用），历史记录、固定摘要与制品对象全部保留，resources get 仍可解析；同版同摘要重新导入可恢复。`, "确认卸载", "danger"],
    switch: [`${direction === "upgrade" ? "升级" : "回退"}到 ${targetVersion}？`, `将 ${detail.id} 的可调度版本从 ${detail.version} 切换到 ${targetVersion}：目标版本启用，同一 id 的其它已启用版本（含 ${detail.version}）停用。旧版记录、制品对象与固定摘要全部保留；已发布任务固定原版本与摘要，不会改变；Worker 需重载目录后更新注册快照。`, direction === "upgrade" ? "确认升级" : "确认回退", "primary"],
  }[action];
  if (!labels) return;
  const confirmed = await confirmDialog({
    title: labels[0], description: labels[1], confirmLabel: labels[2], cancelLabel: "取消",
    tone: labels[3], testId: `plugin-version-${action}-dialog`,
  });
  if (!confirmed) return;
  state.pluginVersionBusy = `${action}:${targetVersion}`;
  state.pluginVersionError = null;
  if (action === "switch") state.pluginActionError = null;
  render();
  try {
    const requestId = `t11-${action}-${detail.id}-${targetVersion}-${randomHex(4)}`;
    if (action === "switch") {
      await api.pluginSwitch({ id: detail.id, fromVersion: detail.version, toVersion: targetVersion, direction, requestId });
      setToast(`已将可调度版本切换到 ${detail.id}@${targetVersion}`, "ok");
    } else if (action === "uninstall") {
      await api.pluginUninstall(key, requestId);
      setToast(`已卸载 ${key}（历史记录与固定摘要保留）`, "ok");
    } else {
      await api.pluginAction(key, action, requestId);
      setToast(`${action === "enable" ? "已启用" : "已停用"} ${key}`, "ok");
    }
    await Promise.allSettled([
      loadPluginCatalogData(routeGeneration, { force: true }),
      state.pluginDetailKey === key ? loadPluginDetailData(routeGeneration, { force: true }) : Promise.resolve(),
    ]);
    if (action === "switch" && state.route.view === "plugin") {
      state.pluginDetail = null; state.pluginDetailKey = null;
      go("plugin", { pluginId: detail.id, pluginVersion: targetVersion, back: state.route.back }, true);
      return;
    }
  } catch (error) {
    if (state.expired) return;
    state.pluginVersionError = error;
  } finally {
    state.pluginVersionBusy = null;
    if (state.route.view === "plugin") render();
  }
}

function renderPluginDetail() {
  const id = state.route.pluginId;
  const version = state.route.pluginVersion;
  const backHref = pluginBackHref();
  if (!id || !version) {
    viewEl.appendChild(h("div", { class: "stack" },
      h("div", { class: "row" }, backLink("#/plugins", "plugin-back", "返回插件目录")),
      h("div", { class: "card empty-state", "data-testid": "plugin-missing-id" },
        h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("plug", 22)),
        h("h2", { text: "未指定插件版本" }),
        h("p", { text: "版本详情链接需要同时包含插件 id 与 version，例如 #/plugin?id=org.flowra.example.normalize&version=0.1.0。请从插件目录进入。" }),
        h("div", { class: "actions" }, h("a", { class: "btn primary", href: "#/plugins", "data-testid": "plugin-missing-id-back", text: "打开插件中心" })))));
    return;
  }
  const key = `${id}@${version}`;
  if (state.pluginDetailError) {
    const error = state.pluginDetailError;
    const entry = pluginCatalogEntryFor(key);
    if ((error.code === "resource_not_found" || error.status === 404) && entry) {
      viewEl.appendChild(renderPluginNotInstalled(entry));
      return;
    }
    viewEl.appendChild(h("div", { class: "stack" },
      h("div", { class: "row" }, backLink(backHref, "plugin-back", pluginBackLabel())),
      errorNotice(error, {
        title: error.code === "resource_not_found" ? "插件版本不存在" : "读取插件版本详情失败",
        testId: "plugin-detail-error",
        object: `插件 ${key}`,
        impact: "未显示版本详情；插件目录、已发布任务和工作区保持不变。",
        next: error.code === "resource_not_found" ? "返回插件目录核对 ID 与版本；未安装的已知包只展示职责与安装边界。" : "确认 Coordinator 可用后重试；如仍失败请核对错误码与对象。",
        retry: async () => {
          state.pluginDetailError = null;
          await loadPluginDetailData(routeGeneration, { force: true });
          if (state.route.view === "plugin") render();
        },
      }),
      h("div", { class: "row" }, h("a", { class: "btn", href: "#/plugins", "data-testid": "plugin-error-back", text: "返回插件目录" }))));
    return;
  }
  if (!state.pluginDetail || state.pluginDetailKey !== key) {
    viewEl.appendChild(h("div", { class: "stack" },
      h("div", { class: "row" }, backLink(backHref, "plugin-back", pluginBackLabel())),
      state.pluginDetailSkeletonVisible ? renderPluginDetailSkeleton() : h("div", { class: "card card-pad muted", "data-testid": "plugin-detail-loading", text: "正在读取插件版本详情、引用与摘要…" })));
    return;
  }
  const detail = state.pluginDetail;
  const currentHash = location.hash || pluginDetailHref(detail);
  const service = state.pluginActionBusy;
  const page = h("div", { class: "stack pc-detail", "data-testid": "plugin-detail", "data-plugin-key": key });
  page.appendChild(h("div", { class: "row pc-detail-back" }, backLink(backHref, "plugin-back", pluginBackLabel())));
  page.appendChild(h("div", { class: "pc-detail-head" },
    h("div", { class: "pc-detail-heading" },
      h("div", { class: "row pc-title-row" },
        h("span", { class: "pc-avatar pc-avatar-lg", "aria-hidden": "true" }, icon("plug", 22)),
        h("h1", { "data-testid": "plugin-title", text: detail.name || detail.id }),
        ...pluginStatusBadges(detail)),
      h("p", { class: "pc-subtitle small muted", "data-testid": "plugin-subtitle", text: `${key} · ${pluginTypeLabel(detail.type)} · ${pluginCapabilityText(detail)} · 目录修订 ${detail.revision ?? "—"}` })),
    h("div", { class: "pc-head-actions row" },
      pluginCopyButton(key, "复制机器 ID", "plugin-copy-id", "已复制插件 ID"),
      detail.digest ? pluginCopyButton(detail.digest, "复制摘要", "plugin-copy-digest", "已复制插件摘要") : null,
      h("button", { class: "btn small", type: "button", "data-testid": "plugin-detail-refresh",
        onClick: async () => { await loadPluginDetailData(routeGeneration, { force: true }); if (state.route.view === "plugin") render(); } }, icon("refresh", 14), "刷新"))));
  if (detail.deprecation?.deprecated) {
    page.appendChild(notice("warn", "历史 / 已弃用版本", `该版本标记为弃用${detail.deprecation.replacement ? `，替代为 ${detail.deprecation.replacement}` : ""}。旧任务保持固定版本与摘要；不得静默升级。${detail.deprecation.note || ""}`, { testId: "plugin-deprecated-notice" }));
  }
  const refs = detail.references || {};
  const status = detail.status || {};
  const runtime = detail.runtime || {};
  const runtimeText = runtime.available
    ? (runtime.state === "loaded"
      ? `${runtime.loadedWorkerCount ?? 0} 台 Worker 加载 ${runtime.loadedArtifactCount ?? 0} 个制品 · ${runtime.activeProcesses ?? 0} 个原生进程`
      : runtime.state === "releasing"
        ? "最后一个引用已释放，处于宽限期"
        : runtime.state === "idle"
          ? "当前未加载（在线 Worker 空闲）"
          : runtime.state === "offline" ? "Worker 离线，无法确认" : "暂无数据")
    : "暂无数据（无在线 Worker 快照）";
  const statusPanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-status-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("check", 18), "状态与运行时边界"), h("span", { class: "badge muted", text: detail.deprecation?.deprecated ? "历史" : "当前" })),
    h("div", { class: "pc-status-grid" },
      h("div", { class: "pc-status-item" }, h("span", { text: "安装状态" }), h("strong", { "data-testid": "plugin-status-installed", text: status.installed ? "已安装到当前目录" : "未安装" })),
      h("div", { class: "pc-status-item" }, h("span", { text: "启用状态" }), h("strong", { "data-testid": "plugin-status-enabled", text: status.uninstalled ? "已卸载（历史记录与固定摘要保留）" : status.enabled ? "已启用" : "已停用" })),
      h("div", { class: "pc-status-item" }, h("span", { text: "可调度 / 已注册" }), h("strong", { "data-testid": "plugin-status-schedulable", text: status.schedulable ? `可调度（${status.onlineWorkerCount ?? 0} 台 Worker 已注册）` : status.registered ? "已注册但未启用，不可调度" : "无在线 Worker 注册" })),
      h("div", { class: "pc-status-item" }, h("span", { text: "运行时加载 / 实例化" }), h("strong", { "data-testid": "plugin-status-runtime", text: runtimeText }))),
    notice("info", "注册目录 ≠ 运行时已加载", runtime.available
      ? `${runtime.note || ""} 本页运行时数据来自在线 Worker 的真实心跳快照；为空只表示当前未加载，不表示未注册或未安装。`
      : (detail.runtimeBoundary?.note || "尚未收到在线 Worker 的运行时快照；注册与启用仍不等于已加载。"), { testId: "plugin-runtime-boundary" }),
    h("p", { class: "small muted", text: `兼容性：${detail.compatibility?.note || "未登记"} 已安装 Worker：${(refs.workers?.online || []).map((worker) => worker.id).join("、") || "无"}。` }));
  const pluginRuntimePanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-runtime-panel" },
    h("div", { class: "section-title" },
      h("h2", {}, icon("activity", 18), "运行时边界：哪些 Worker 加载/运行"),
      h("div", { class: "row" },
        runtime.available ? runtimeStateBadge(runtime.state) : h("span", { class: "badge muted", text: "暂无数据" }),
        h("button", { class: "btn small", type: "button", "data-testid": "plugin-runtime-refresh", disabled: state.pluginDetailLoading,
          onClick: async () => { await loadPluginDetailData(routeGeneration, { force: true }); if (state.route.view === "plugin") render(); } }, icon("refresh", 14), state.pluginDetailLoading ? "刷新中…" : "刷新运行时"))),
    h("p", { class: "small muted", text: runtime.available ? `${runtime.note || ""} 生成于 ${formatTime(runtime.generatedAtMs)}。` : (runtime.note || "尚未收到在线 Worker 的运行时快照；可稍后刷新，或到 Worker 详情查看离线/未配置原因。") }));
  if (runtime.available) {
    const workers = runtime.workers || [];
    if (workers.length) {
      pluginRuntimePanel.appendChild(h("div", { class: "runtime-workers", "data-testid": "plugin-runtime-workers" },
        ...workers.map((worker) => runtimeWorkerRow(worker))));
    }
    const artifacts = runtime.artifacts || [];
    if (artifacts.length) {
      pluginRuntimePanel.appendChild(h("div", { class: "stack runtime-artifacts", "data-testid": "plugin-runtime-artifacts" },
        ...artifacts.map((artifact) => runtimeArtifactNode(artifact, { showWorker: true }))));
    } else {
      pluginRuntimePanel.appendChild(h("div", { class: "empty-state runtime-empty", "data-testid": "plugin-runtime-empty" },
        h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("plug", 20)),
        h("div", {},
          h("strong", { text: "当前没有 Worker 加载该插件版本" }),
          h("div", { class: "small muted", text: "该版本可能已注册/启用但尚未被任务调度，或任务已释放；已释放记录见下方。" }))));
    }
    const releases = runtime.releases || [];
    if (releases.length) {
      pluginRuntimePanel.appendChild(h("details", { class: "runtime-releases", open: artifacts.length === 0, "data-testid": "plugin-runtime-releases" },
        disclosureSummary({ text: `最近释放记录（${releases.length} 条）` }),
        h("div", { class: "stack runtime-release-list" }, ...releases.map((release) => runtimeReleaseNode(release)))));
    }
  }
  const responsibilityPanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-responsibility-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("plug", 18), "职责、输入输出与事件语义"), h("span", { class: "badge accent", text: pluginCapabilityText(detail) })),
    pcKv([
      ["方向 / 类型", `${pluginTypeLabel(detail.type)} · ${detail.direction || detail.type}`],
      ["输入", (detail.inputs || []).join("；") || "未登记"],
      ["输出", (detail.outputs || []).join("；") || "未登记"],
      ["格式", (detail.formats || []).join("；") || "未登记"],
      ["交付保证", pluginDeliveryText(detail)],
      ["事件语义", detail.eventSemantics || "未登记"],
      ["能力边界", detail.boundary || "未登记"],
      ["包入口", h("span", { class: "mono", text: `${detail.entry?.package || "未登记"} · ${detail.entry?.execution || "—"}` })],
      ["支持操作", h("span", { class: "mono", text: (detail.entry?.operations || []).join(" / ") || "未登记" })],
      ["安装渠道", detail.entry?.installChannel || "未登记"],
    ]));
  const formFields = detail.form?.fields || [];
  const formPanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-form-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("file-text", 18), "字段 / 表单 schema"), h("span", { class: "badge muted", text: `${formFields.length} 个字段` })),
    pluginFieldRows(formFields),
    h("p", { class: "small muted", text: `节点库提示：${detail.io?.inputDescription || "—"} → ${detail.io?.outputDescription || "—"} · 预览：${detail.io?.previewable ? "可预览" : "不预览（写入目标仅在同步/原生作业执行）"} · 逻辑计划节点：${detail.io?.planNode ? "可发布" : "暂不支持（T24/T29）"}。` }));
  const compatibilityPanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-compatibility-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("shield", 18), "权限、依赖与兼容性"), h("span", { class: "badge muted", text: detail.compatibility?.productionEligible ? "可进入生产路径（按授权）" : "非生产 / 示例 / 历史" })),
    pcKv([
      ["权限", (detail.permissions || []).length ? h("div", { class: "row" }, ...detail.permissions.map((permission) => h("span", { class: "badge warn mono", text: permission }))) : h("span", { class: "muted", text: "无额外权限" })],
      ["SDK", `v${detail.sdkVersion ?? detail.compatibility?.sdkVersion ?? "—"}`],
      ["执行方式", detail.entry?.execution === "native" ? "Rust 原生常驻进程（native-v1）" : detail.entry?.execution === "python" ? "历史受信 Python 进程（仅开发/历史）" : "WASM 沙箱（wasmi）"],
      ["控制协议", `v${detail.compatibility?.controlProtocol ?? "—"} · Worker 注册目录快照`],
      ["Worker 原生策略", detail.compatibility?.requiresNativePolicy ? "需要按固定摘要授权（rust-source-v1 / rust-sink-v1）" : "不需要"],
      ["依赖/兼容说明", detail.compatibility?.note || "未登记"],
    ]));
  const signaturePanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-signature-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("key", 18), "产物摘要、签名与安装来源"), h("span", { class: "badge muted", text: "摘要固定版本" })),
    h("div", { class: "pc-copy-row" }, h("span", { class: "small muted", text: "产物摘要（SHA-256）" }),
      h("code", { class: "mono", "data-testid": "plugin-digest", text: detail.digest || "未安装无摘要" }),
      detail.digest ? pluginCopyButton(detail.digest, "复制摘要", "plugin-copy-digest-inline", "已复制插件摘要") : null),
    pcKv([
      ["摘要范围", detail.signature?.digestScope || "可执行产物字节的 SHA-256"],
      ["签名", h("span", { "data-testid": "plugin-signature-state", text: detail.signature?.signed ? "已签名" : "未签名/无独立签名元数据（不伪造）" })],
      ["签名说明", detail.signature?.note || "目录仅记录摘要；签名校验/策略由宿主侧另行核验。"],
      ["安装来源", h("span", { "data-testid": "plugin-install-source", text: `${detail.installSource?.label || "未记录"} · 安装于 ${formatTime(detail.installSource?.installedAtMs || detail.installedAtMs)}` })],
      ["来源路径", detail.installSource?.note || "目录不持久化来源路径；离线导入由 T11 交付。"],
    ]));
  const deprecationPanel = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-deprecation-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("git-compare", 18), "替代、弃用与版本策略"), h("span", { class: "badge muted", text: detail.deprecation?.deprecated ? "已弃用" : "当前版本" })),
    pcKv([
      ["替代关系", detail.deprecation?.replacement ? h("span", {}, h("span", { class: "muted", text: detail.deprecation?.deprecated ? "由 " : "取代 " }), h("a", { class: "mono", href: pluginDetailHref(parsePluginRef(detail.deprecation.replacement)), "data-testid": "plugin-replacement-link", text: detail.deprecation.replacement })) : h("span", { class: "muted", text: "当前无替代/弃用指向" })],
      ["迁移说明", detail.deprecation?.note || "无；已发布任务保持原版本与摘要。"],
      ["家族策略", detail.family?.policy || "按固定版本与摘要管理。"],
    ]),
    notice("warn", "版本切换与离线导入边界", "本页不提供静默版本切换：升级/回退需管理员在上方版本面板显式确认，旧版记录、制品与已发布任务固定摘要全部保留。浏览器离线导入/版本管理已由 T11 交付；按任务运行时加载/卸载已由 T12 交付，运行时清单只展示真实任务引用与释放状态。", { testId: "plugin-version-boundary" }));
  page.append(
    h("div", { class: "pc-panels" }, statusPanel, pluginRuntimePanel),
    h("div", { class: "pc-panels" }, responsibilityPanel, compatibilityPanel),
    h("div", { class: "pc-panels" }, formPanel, signaturePanel),
    h("div", { class: "pc-panels" }, deprecationPanel),
    renderPluginVersions(detail, currentHash),
    renderPluginReferences(detail, currentHash));

  const actions = detail.actions || {};
  const actionCard = h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-actions-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("tune", 18), "启停与操作边界"), h("span", { class: "badge muted", text: state.boot?.caller?.role === "admin" ? "管理员" : "只读身份" })));
  if (state.pluginActionError) actionCard.appendChild(errorNotice(state.pluginActionError, {
    title: "插件操作未完成", testId: "plugin-action-error",
    object: `插件 ${key}`, impact: "启停状态未按本次请求改变；已发布任务、连接与 Worker 状态不被改写。",
    next: "确认管理员权限和服务可用后重试；如状态未知，刷新详情核对当前启用状态。",
  }));
  if (state.boot?.caller?.role !== "admin") {
    actionCard.appendChild(notice("info", "当前身份只读", "启停插件版本仅管理员可执行；你仍可查看字段、权限、摘要、关联引用与迁移边界。页面按钮禁用只是提示，服务端仍按同一身份拒绝越权调用。", { testId: "plugin-readonly" }));
  }
  actionCard.appendChild(h("div", { class: "row pc-action-row" },
    h("button", { class: "btn primary", type: "button", "data-testid": "plugin-enable", disabled: !actions.enable?.allowed || Boolean(service),
      title: actions.enable?.allowed ? "启用固定版本；需确认" : (actions.enable?.reason || "不可用"),
      onClick: () => togglePluginVersion("enable") }, icon(service === "enable" ? "refresh" : "play", 15), service === "enable" ? "正在启用…" : "启用版本"),
    h("button", { class: "btn danger", type: "button", "data-testid": "plugin-disable", disabled: !actions.disable?.allowed || Boolean(service),
      title: actions.disable?.allowed ? "停用固定版本；需确认" : (actions.disable?.reason || "不可用"),
      onClick: () => togglePluginVersion("disable") }, icon(service === "disable" ? "refresh" : "pause", 15), service === "disable" ? "正在停用…" : "停用版本"),
    state.boot?.caller?.role === "admin" ? h("a", { class: "btn", href: pluginImportHref(currentHash), "data-testid": "plugin-detail-import" }, icon("upload", 15), "导入新版本") : null,
    h("a", { class: "btn ghost", href: "#/plugins", "data-testid": "plugin-actions-back", text: "返回插件目录" })));
  actionCard.appendChild(notice("info", "启用/停用不会做这些事", "不会升级或替换已发布任务版本，也不会直接结束正在运行的任务或删除旧产物/账本。运行时加载由真实任务触发：停用只阻止新任务准备和执行前复核，已开始的调用按其引用/释放时限收尾；不会把启用写成已加载。升级/回退、卸载与浏览器离线导入在上方“版本与可调度状态”面板操作（T11，均需管理员确认并留审计）。", { testId: "plugin-toggle-boundary" }));
  page.appendChild(actionCard);
  viewEl.appendChild(page);
}

function renderPluginDetailSkeleton() {
  return h("div", { class: "stack pc-detail", "data-testid": "plugin-detail-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载插件版本详情" }),
    h("div", { class: "pc-detail-head", "aria-hidden": "true" },
      h("div", { class: "pc-detail-heading" }, h("div", { class: "skeleton-block sk-w-30 skeleton-line" }), h("div", { class: "skeleton-block sk-w-55 skeleton-line-sm" })),
      h("div", { class: "skeleton-block sk-w-25 skeleton-line-sm" })),
    h("div", { class: "pc-panels", "aria-hidden": "true" },
      [0, 1].map(() => h("div", { class: "card card-pad pc-panel pc-skeleton-panel" },
        h("div", { class: "skeleton-block sk-w-30 skeleton-line" }),
        h("div", { class: "skeleton-block sk-w-85 skeleton-line-sm" }),
        h("div", { class: "skeleton-block sk-w-70 skeleton-line-sm" }),
        h("div", { class: "skeleton-block sk-w-55 skeleton-line-sm" })))));
}

function renderPluginNotInstalled(entry) {
  const key = `${entry.id}@${entry.version}`;
  const backHref = pluginBackHref();
  const page = h("div", { class: "stack pc-detail", "data-testid": "plugin-not-installed", "data-plugin-key": key });
  page.appendChild(h("div", { class: "row" }, backLink(backHref, "plugin-back", pluginBackLabel())));
  page.appendChild(h("div", { class: "pc-detail-head" },
    h("div", { class: "pc-detail-heading" },
      h("div", { class: "row pc-title-row" }, h("span", { class: "pc-avatar pc-avatar-lg", "aria-hidden": "true" }, icon("plug", 22)), h("h1", { "data-testid": "plugin-title", text: entry.name || entry.id }), h("span", { class: "badge warn", text: "未安装到当前目录" })),
      h("p", { class: "pc-subtitle small muted", text: `${key} · ${pluginTypeLabel(entry.type)} · ${pluginCapabilityText(entry)}` })),
    h("div", { class: "row" },
      state.boot?.caller?.role === "admin" ? h("a", { class: "btn small primary", href: pluginImportHref(location.hash), "data-testid": "plugin-not-installed-import" }, icon("upload", 14), "离线导入该包") : null,
      h("a", { class: "btn small", href: "#/plugins", "data-testid": "plugin-not-installed-back", text: "返回插件目录" }))));
  page.appendChild(notice("warn", "该版本未安装到当前目录", "这里只显示内置职责清单中的职责与边界说明；摘要、安装来源、权限、字段与真实关联引用必须等版本安装后才能读取。本页不执行安装、不调用 plugins.install、不启动插件代码。离线导入与版本管理已由 T11 交付：管理员可在插件中心“导入插件包”分阶段上传 .tar、预览清单并确认后登记，不执行插件代码、不联网；既有 plugins.install CLI/API 渠道仍保持兼容（本地目录或 tar）。", { testId: "plugin-not-installed-notice" }));
  page.appendChild(h("section", { class: "card card-pad stack pc-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("plug", 18), "职责与边界"), h("span", { class: "badge accent", text: pluginCapabilityText(entry) })),
    h("dl", { class: "pc-kv" },
      h("dt", { text: "输入" }), h("dd", { text: (entry.inputs || []).join("；") || "未登记" }),
      h("dt", { text: "输出" }), h("dd", { text: (entry.outputs || []).join("；") || "未登记" }),
      h("dt", { text: "格式" }), h("dd", { text: (entry.formats || []).join("；") || "未登记" }),
      h("dt", { text: "交付保证" }), h("dd", { text: pluginDeliveryText(entry) }),
      h("dt", { text: "事件语义" }), h("dd", { text: entry.eventSemantics || "未登记" }),
      h("dt", { text: "能力边界" }), h("dd", { text: entry.boundary || "未登记" }),
      h("dt", { text: "包入口" }), h("dd", { class: "mono", text: entry.entry?.package || "未登记" }),
      h("dt", { text: "兼容性" }), h("dd", { text: entry.compatibility?.note || "未登记" }),
      h("dt", { text: "替代/弃用" }), h("dd", { text: entry.deprecation?.replacement ? `${entry.deprecation.replacement} · ${entry.deprecation.note || ""}` : (entry.deprecation?.note || "无") }))));
  page.appendChild(h("section", { class: "card card-pad stack pc-panel" },
    h("div", { class: "section-title" }, h("h2", {}, icon("info", 18), "安装后可见内容")),
    h("ul", { class: "pc-plain-list" },
      h("li", { text: "固定产物摘要（SHA-256）、签名元数据边界与本地安装渠道（目录/归档）。" }),
      h("li", { text: "表单字段 schema、权限、SDK/控制协议与 Worker 原生策略依赖。" }),
      h("li", { text: "真实关联的 Worker 注册、调度作业、同步任务、数据连接与已发布计划引用。" }),
      h("li", { text: "管理员启用/停用入口；版本切换与离线导入按 T11，运行时加载/释放按 T12 真实任务边界处理。" }))));
  return page;
}

async function loadPluginDetailData(generation, { force = false } = {}) {
  const id = state.route.pluginId;
  const version = state.route.pluginVersion;
  const key = id && version ? `${id}@${version}` : null;
  if (!key) {
    state.pluginDetail = null; state.pluginDetailKey = null; state.pluginDetailError = null;
    state.pluginDetailLoading = false; state.pluginDetailSkeletonVisible = false;
    return;
  }
  if (!force && state.pluginDetailKey === key && state.pluginDetail) return;
  const token = ++state.pluginDetailToken;
  state.pluginDetailLoading = true;
  state.pluginDetailError = null;
  state.pluginDetailSkeletonVisible = false;
  state.pluginActionError = null;
  state.pluginVersionError = null;
  if (state.pluginDetailTimer) clearTimeout(state.pluginDetailTimer);
  state.pluginDetailTimer = setTimeout(() => {
    state.pluginDetailTimer = null;
    if (token === state.pluginDetailToken && state.pluginDetailLoading && generation === routeGeneration) {
      state.pluginDetailSkeletonVisible = true;
      if (state.route.view === "plugin") render();
    }
  }, SKELETON_DELAY_MS);
  try {
    const detailPromise = api.plugin(id, version);
    const catalogPromise = state.pluginCatalog ? Promise.resolve({ result: state.pluginCatalog }) : api.pluginCatalog({ pageSize: 200 });
    const [detailResult, catalogResult] = await Promise.allSettled([detailPromise, catalogPromise]);
    if (token !== state.pluginDetailToken || generation !== routeGeneration) return;
    if (catalogResult.status === "fulfilled") {
      state.pluginCatalog = catalogResult.value.result;
      state.catalogRevision = catalogResult.value.result.catalogRevision;
    }
    if (detailResult.status === "fulfilled") {
      state.pluginDetail = detailResult.value.result.resource;
      state.pluginDetailKey = key;
      state.pluginDetailError = null;
      state.pluginDetails.set(key, state.pluginDetail);
    } else {
      state.pluginDetail = null;
      state.pluginDetailKey = key;
      state.pluginDetailError = detailResult.reason;
    }
  } finally {
    if (state.pluginDetailTimer) { clearTimeout(state.pluginDetailTimer); state.pluginDetailTimer = null; }
    if (token === state.pluginDetailToken) {
      state.pluginDetailLoading = false;
      state.pluginDetailSkeletonVisible = false;
    }
  }
}

async function loadPluginRoute(generation, options = {}) {
  await loadPluginDetailData(generation, options);
}

/* --------------------- T11 offline import page --------------------- */

const PLUGIN_IMPORT_LIMIT = 36 * 1024 * 1024;
const PLUGIN_IMPORT_CHUNK = 128 * 1024;

function pluginImportInitial() {
  return {
    phase: "idle", fileName: null, fileSize: 0, fileSha: null, uploadId: null, chunkSize: 0, chunkCount: 0,
    received: [], missing: [], complete: false, expiresAtMs: null, preview: null, error: null, notice: null,
    progress: 0, resumeInfo: null, busy: false, cancelRequested: false, attempt: 0, result: null,
    selectedFile: null, restoring: false, restoredOnce: true,
  };
}

function pluginImportStorageKey() {
  return `flowra-studio-import:${state.boot?.caller?.identity || state.boot?.target?.identity || "anonymous"}`;
}

function pluginImportPersist() {
  const imp = state.pluginImport;
  if (!imp.uploadId) return;
  try {
    sessionStorage.setItem(pluginImportStorageKey(), JSON.stringify({
      uploadId: imp.uploadId, fileName: imp.fileName, size: imp.fileSize, sha256: imp.fileSha,
      chunkSize: imp.chunkSize, chunkCount: imp.chunkCount, received: imp.received, missing: imp.missing,
      allUploaded: !imp.missing.length, expiresAtMs: imp.expiresAtMs,
    }));
  } catch { /* session only */ }
}

function pluginImportReadPersisted() {
  try {
    const raw = sessionStorage.getItem(pluginImportStorageKey());
    if (!raw) return null;
    const value = JSON.parse(raw);
    return value && typeof value.uploadId === "string" ? value : null;
  } catch { return null; }
}

function pluginImportClearPersisted() {
  try { sessionStorage.removeItem(pluginImportStorageKey()); } catch { /* session only */ }
}

function pluginImportHex(bytes) {
  const digits = "0123456789abcdef";
  let out = "";
  for (let index = 0; index < bytes.length; index += 1) {
    out += digits[bytes[index] >> 4] + digits[bytes[index] & 15];
  }
  return out;
}

async function pluginImportSha256(buffer) {
  if (!globalThis.crypto?.subtle) return null;
  try {
    const digest = await crypto.subtle.digest("SHA-256", buffer);
    return pluginImportHex(new Uint8Array(digest));
  } catch { return null; }
}

function pluginImportFileLabel(imp) {
  const size = imp.fileSize >= 1048576 ? `${(imp.fileSize / 1048576).toFixed(2)} MiB` : `${Math.max(1, Math.round(imp.fileSize / 1024))} KiB`;
  return `${imp.fileName || "未命名包"} · ${size}${imp.fileSha ? ` · SHA-256 ${imp.fileSha.slice(0, 16)}…` : ""}`;
}

function pluginImportPreviewConflictText(preview) {
  const stateName = preview?.conflict?.state;
  return {
    new: "尚未登记：将新增一个不可变版本。",
    idempotent: "同版同摘要已登记：确认是幂等的，不会新建或改写记录。",
    restore: "同版同摘要此前已卸载：确认会恢复为已启用，不新建第二份制品。",
    version_conflict: "同版异摘要冲突：拒绝覆盖，需提升版本号。",
  }[stateName] || (preview?.conflict?.message || "—");
}

function pluginImportErrorNode(error) {
  const imp = state.pluginImport;
  const code = error?.code || "";
  const object = `离线导入包${imp.fileName ? ` ${imp.fileName}` : ""}`;
  let impact = "未登记任何插件版本；已有插件、制品与已发布任务不受影响。";
  let next = "按错误提示修正后重试；不会自动重试、不会自动联网。";
  if (code === "upload_chunk_conflict" || code === "preview_mismatch") next = "点击“重新预览”或“继续上传”核对缺失/不一致分块；若包已变化，先取消并清理，再重新选择文件。";
  else if (code === "studio_unreachable") next = "确认 Studio 服务与本地网络可用后点击“重试”；已上传的分块与上传会话会保留，不会登记任何版本。";
  else if (code === "upload_expired" || code === "upload_not_found") next = "暂存会话已失效或被清理；重新选择包开始新的上传（旧会话不会留下可见版本）。";
  else if (code === "upload_incomplete") next = `按缺失分块续传：${(imp.missing || []).join("、") || "刷新状态"}，完成后再预览。`;
  else if (["untrusted_package", "unsupported_package_format", "unexpected_package_entry", "unsafe_package_entry", "invalid_package", "package_too_large", "invalid_native_artifact", "import_denied"].includes(code)) next = "这是被拒绝的包：不会登记、不会执行。请按提示修正包结构/大小/类型，或改用既有受控 plugins.install 渠道处理历史 Python 包。";
  else if (code === "version_conflict") next = "同 id@version 已登记不同摘要；提升 manifest 版本号后重新打包导入，或取消本次上传。";
  else if (["dependency_missing", "dependency_disabled", "dependency_uninstalled"].includes(code)) next = "先离线导入并启用满足版本约束的依赖版本，再重新预览/确认。";
  else if (code === "invalid_chunk_size" || code === "chunk_size_too_small") next = "按页面默认分块（128 KiB）重新开始上传；不要手工拼接分块。";
  return errorNotice(error, { title: "离线导入未完成", testId: "plugin-import-error", object, impact, next });
}

async function pluginImportSelectFile(file) {
  const imp = state.pluginImport;
  if (!file || imp.busy) return;
  imp.error = null; imp.notice = null; imp.preview = null; imp.result = null; imp.phase = "idle";
  imp.selectedFile = null; imp.fileName = file.name; imp.fileSize = file.size; imp.fileSha = null;
  if (!file.size || file.size > PLUGIN_IMPORT_LIMIT) {
    imp.error = new ApiError({ code: "package_too_large", kind: "invalid", retryable: false, message: `包大小必须在 1 字节到 36 MiB 之间（当前 ${file.size} 字节）。` });
    render();
    return;
  }
  if (!/\.tar$/i.test(file.name)) {
    imp.error = new ApiError({ code: "unsupported_package_format", kind: "invalid", retryable: false, message: "浏览器离线导入只接受未压缩的 .tar 包；请将 plugin.toml、schema.json 与 plugin.wasm（或 plugin.bin）放在归档根目录打包为 .tar（不支持 zip/gzip）。" });
    render();
    return;
  }
  let sha = null;
  try { const buffer = await file.arrayBuffer(); sha = await pluginImportSha256(buffer); } catch { sha = null; }
  imp.selectedFile = file; imp.fileSha = sha;
  const saved = pluginImportReadPersisted();
  if (saved?.uploadId && saved.size === file.size && (!saved.sha256 || !sha || saved.sha256 === sha)) {
    imp.uploadId = saved.uploadId; imp.chunkSize = saved.chunkSize || 0; imp.chunkCount = saved.chunkCount || 0;
    imp.received = saved.received || []; imp.missing = saved.missing || []; imp.resumeInfo = true;
    imp.complete = !imp.missing.length; imp.allUploaded = imp.complete;
    imp.progress = imp.chunkCount ? Math.round((imp.received.length / imp.chunkCount) * 100) : 0;
    imp.notice = imp.complete
      ? `检测到已完整上传但未确认的会话（${saved.fileName || file.name}）；点击“载入预览”查看清单，或“取消并清理”放弃。`
      : `检测到未完成的上传会话（${saved.fileName || file.name}，已收到 ${imp.received.length}/${imp.chunkCount} 块）；点击“继续上传”续传剩余块，或“取消并清理”放弃。`;
  } else if (saved?.uploadId) {
    imp.uploadId = null; imp.resumeInfo = null; imp.chunkSize = 0; imp.chunkCount = 0; imp.received = []; imp.missing = [];
    imp.notice = "上次未完成的会话与当前选择的文件不一致；点击“开始上传”会作为新的上传开始（旧会话将在到期后被清理，也可先“取消并清理”）。";
  }
  render();
}

async function pluginImportPreviewNow() {
  const imp = state.pluginImport;
  if (!imp.uploadId || imp.busy) return;
  imp.busy = true; imp.error = null; imp.phase = "previewing"; imp.preview = null; render();
  try {
    const response = await api.pluginImportPreview(imp.uploadId);
    imp.preview = response.result; imp.phase = "preview"; imp.notice = null;
    imp.missing = []; imp.received = Array.from({ length: imp.chunkCount }, (_, index) => index);
    imp.progress = 100; imp.allUploaded = true;
    pluginImportPersist();
  } catch (error) {
    if (state.expired) return;
    imp.error = error; imp.phase = imp.missing.length ? "idle" : "error";
    if (error.code === "upload_not_found" || error.code === "upload_expired") { pluginImportClearPersisted(); imp.uploadId = null; imp.resumeInfo = null; }
  } finally {
    imp.busy = false;
    if (state.route.view === "plugin-import") render();
  }
}

async function restorePluginImportSession() {
  const imp = state.pluginImport;
  if (imp.restoredOnce || imp.busy || imp.uploadId || imp.preview || imp.phase === "done") return;
  const saved = pluginImportReadPersisted();
  if (!saved?.uploadId) return;
  imp.restoredOnce = true; imp.restoring = true; render();
  try {
    const status = (await api.pluginImportStatus(saved.uploadId)).result;
    if (status.committed || status.status === "committed") {
      const committed = status.committed || {};
      pluginImportClearPersisted();
      imp.uploadId = null; imp.resumeInfo = null; imp.missing = []; imp.received = []; imp.preview = null;
      imp.phase = "idle"; imp.progress = 0; imp.complete = true; imp.allUploaded = false;
      imp.notice = `上次上传已确认登记（${committed.id || "?"}@${committed.version || "?"}），无需再次确认；可返回插件目录查看版本详情。`;
      return;
    }
    imp.uploadId = saved.uploadId; imp.fileName = saved.fileName || status.fileName || null;
    imp.fileSize = status.size; imp.fileSha = saved.sha256 || null; imp.chunkSize = status.chunkSize;
    imp.chunkCount = status.chunkCount; imp.received = status.received || []; imp.missing = status.missing || [];
    imp.complete = Boolean(status.complete); imp.expiresAtMs = status.expiresAtMs; imp.allUploaded = imp.complete;
    imp.resumeInfo = !imp.complete;
    imp.progress = imp.chunkCount ? Math.round((imp.received.length / imp.chunkCount) * 100) : 0;
    imp.notice = imp.complete
      ? `检测到已完整上传但未确认的会话（${imp.fileName || "包文件"}），正在读取静态预览…`
      : `检测到未完成的上传：${imp.fileName || "包文件"}（已收到 ${imp.received.length}/${imp.chunkCount} 块）。重新选择同一个文件后可继续上传剩余块。`;
    imp.phase = imp.complete ? "previewing" : "idle";
    render();
    if (imp.complete) {
      imp.busy = true;
      try {
        const response = await api.pluginImportPreview(imp.uploadId);
        imp.preview = response.result; imp.phase = "preview"; imp.notice = null;
      } catch (error) {
        imp.error = error; imp.phase = "idle";
        if (error.code === "upload_not_found" || error.code === "upload_expired") { pluginImportClearPersisted(); imp.uploadId = null; }
      } finally { imp.busy = false; }
    } else {
      pluginImportPersist();
    }
  } catch (error) {
    if (["upload_not_found", "upload_expired"].includes(error?.code)) {
      pluginImportClearPersisted(); imp.uploadId = null; imp.resumeInfo = null; imp.missing = []; imp.received = [];
      imp.notice = "上次未完成的上传已过期或被清理；请重新选择包开始上传。";
    } else {
      imp.error = error; imp.phase = "idle";
    }
  } finally {
    imp.restoring = false; imp.restoredOnce = true;
    if (state.route.view === "plugin-import") render();
  }
}

async function pluginImportStart() {
  const imp = state.pluginImport;
  const file = imp.selectedFile;
  if (!file || imp.busy) return;
  imp.busy = true; imp.error = null; imp.notice = null; imp.cancelRequested = false; imp.phase = "uploading";
  imp.preview = null;
  render();
  try {
    let info = null;
    if (imp.uploadId && imp.resumeInfo) {
      try {
        info = (await api.pluginImportStatus(imp.uploadId)).result;
        if (info?.committed || info?.status === "committed") {
          const committed = info.committed || {};
          pluginImportClearPersisted();
          imp.uploadId = null; imp.resumeInfo = null; imp.missing = []; imp.received = []; imp.preview = null;
          imp.phase = "idle"; imp.busy = false; imp.progress = 0;
          imp.notice = `上次上传已确认登记（${committed.id || "?"}@${committed.version || "?"}），无需再次确认；可返回插件目录查看版本详情。`;
          render();
          return;
        }
      } catch (error) {
        if (!["upload_not_found", "upload_expired"].includes(error.code)) throw error;
        pluginImportClearPersisted(); imp.uploadId = null; imp.resumeInfo = null; imp.received = []; imp.missing = [];
      }
    }
    if (info) {
      imp.chunkSize = info.chunkSize; imp.chunkCount = info.chunkCount; imp.received = info.received || [];
      imp.missing = info.missing || []; imp.expiresAtMs = info.expiresAtMs;
    } else if (!imp.uploadId) {
      const body = { size: imp.fileSize, fileName: imp.fileName };
      if (imp.fileSha) body.sha256 = imp.fileSha;
      if (imp.fileSize > PLUGIN_IMPORT_CHUNK) body.chunkSize = PLUGIN_IMPORT_CHUNK;
      const begun = (await api.pluginImportBegin(body)).result;
      imp.uploadId = begun.uploadId; imp.chunkSize = begun.chunkSize; imp.chunkCount = begun.chunkCount;
      imp.received = begun.received || []; imp.missing = begun.missing || [];
      imp.expiresAtMs = begun.expiresAtMs; imp.resumeInfo = null;
    }
    imp.allUploaded = false; imp.complete = false;
    pluginImportPersist();
    imp.phase = "uploading";
    imp.progress = imp.chunkCount ? Math.round((imp.received.length / imp.chunkCount) * 100) : 0;
    render();
    while (imp.missing.length) {
      if (imp.cancelRequested) break;
      const index = imp.missing[0];
      const start = index * imp.chunkSize;
      const end = Math.min(imp.fileSize, start + imp.chunkSize);
      const buffer = await file.slice(start, end).arrayBuffer();
      const data = pluginImportHex(new Uint8Array(buffer));
      const requestId = `t11-chunk-${imp.uploadId}-${index}-${imp.attempt}`;
      const ack = (await api.pluginImportChunk({ uploadId: imp.uploadId, index, data, requestId })).result;
      imp.missing = imp.missing.filter((item) => item !== index);
      imp.received = Array.from(new Set([...imp.received, index])).sort((left, right) => left - right);
      imp.progress = Math.round((imp.received.length / imp.chunkCount) * 100);
      imp.allUploaded = ack.complete || !imp.missing.length;
      pluginImportPersist();
      render();
    }
    if (imp.cancelRequested) {
      imp.busy = false; imp.cancelRequested = false;
      await pluginImportAbort({ silent: true });
      return;
    }
    imp.complete = true; imp.progress = 100; imp.phase = "previewing"; imp.busy = false;
    render();
    await pluginImportPreviewNow();
  } catch (error) {
    if (state.expired) return;
    imp.error = error; imp.phase = "error"; imp.attempt += 1;
    if (imp.uploadId) imp.resumeInfo = true;
    if (imp.missing.length) pluginImportPersist();
    imp.busy = false;
    if (state.route.view === "plugin-import") render();
  }
}

async function pluginImportCancel() {
  const imp = state.pluginImport;
  if (imp.busy && imp.phase === "uploading") {
    imp.cancelRequested = true; imp.notice = "正在取消上传并清理暂存；当前分块结束后停止。"; render();
    return;
  }
  if (!imp.busy) await pluginImportAbort({ silent: false });
}

async function pluginImportAbort({ silent = false } = {}) {
  const imp = state.pluginImport;
  const uploadId = imp.uploadId;
  if (uploadId) {
    try {
      await api.pluginImportAbort(uploadId, `t11-abort-${uploadId}-${randomHex(4)}`);
    } catch (error) {
      if (!silent && !["upload_not_found", "upload_expired"].includes(error.code)) { imp.error = error; render(); return; }
    }
  }
  pluginImportClearPersisted();
  const keepNotice = imp.notice;
  state.pluginImport = pluginImportInitial();
  state.pluginImport.restoredOnce = true;
  state.pluginImport.notice = silent ? null : (keepNotice ? "已取消本次导入并清理暂存；未登记任何版本。" : "已取消本次导入并清理暂存；未登记任何版本。");
  if (!silent) setToast("已取消导入并清理暂存；未登记任何版本", "ok");
  if (state.route.view === "plugin-import") render();
}

async function pluginImportConfirm() {
  const imp = state.pluginImport;
  const preview = imp.preview;
  if (!preview || !preview.canCommit || imp.busy) return;
  const confirmed = await confirmDialog({
    title: "确认登记该插件版本？",
    description: `将原子登记 ${preview.id}@${preview.version}（产物摘要 ${String(preview.digest).slice(0, 16)}…）。${pluginImportPreviewConflictText(preview)} 只写目录与制品对象：不执行插件代码、不启动进程/WASM、不联网；Worker 需重载目录后才会注册该版本（运行时加载由 T12 负责）。旧版本、历史制品与已发布任务固定摘要保持不变。`,
    confirmLabel: "确认并登记", cancelLabel: "取消", tone: "primary", testId: "plugin-import-confirm-dialog",
  });
  if (!confirmed) return;
  imp.busy = true; imp.error = null; imp.phase = "committing"; render();
  try {
    const result = (await api.pluginImportCommit({
      uploadId: imp.uploadId, expectedDigest: preview.digest, expectedArchiveSha256: preview.archiveSha256,
      requestId: `t11-commit-${imp.uploadId}-${randomHex(4)}`,
    })).result;
    imp.result = result; imp.phase = "done"; imp.preview = null; imp.allUploaded = false; imp.resumeInfo = null;
    pluginImportClearPersisted();
    state.pluginCatalog = null; state.pluginCatalogError = null; state.pluginDetail = null; state.pluginDetailKey = null;
    setToast(result.created ? `已登记 ${result.plugin.id}@${result.plugin.version}` : result.restored ? `已恢复 ${result.plugin.id}@${result.plugin.version}` : `已确认（幂等）${result.plugin.id}@${result.plugin.version}`, "ok");
    await Promise.allSettled([loadPluginCatalogData(routeGeneration, { force: true })]);
  } catch (error) {
    if (state.expired) return;
    imp.error = error; imp.phase = "preview";
    if (["upload_not_found", "upload_expired"].includes(error.code)) { pluginImportClearPersisted(); imp.uploadId = null; imp.resumeInfo = null; }
  } finally {
    imp.busy = false;
    if (state.route.view === "plugin-import") render();
  }
}

function pluginImportPreviewNode(preview, imp) {
  const conflictState = preview.conflict?.state || "new";
  const conflictBadge = { new: ["accent", "新版本"], idempotent: ["muted", "同版同摘要 · 幂等"], restore: ["warn", "同版同摘要 · 可恢复"], version_conflict: ["danger", "同版异摘要冲突"] }[conflictState] || ["muted", conflictState];
  const trust = preview.trust || {};
  const panel = h("section", { class: "card card-pad stack pc-panel pi-preview", "data-testid": "plugin-import-preview", "data-conflict-state": conflictState, "data-can-commit": String(Boolean(preview.canCommit)) },
    h("div", { class: "section-title" },
      h("h2", {}, icon("file-text", 18), "2. 预览清单与冲突检查（尚未登记）"),
      h("div", { class: "row" },
        h("span", { class: "badge accent", text: `${preview.id}@${preview.version}` }),
        h("span", { class: `badge ${conflictBadge[0]}`, "data-testid": "plugin-import-conflict-badge", text: conflictBadge[1] }),
        preview.canCommit ? h("span", { class: "badge ok", "data-testid": "plugin-import-can-commit", text: "可确认" }) : h("span", { class: "badge danger", "data-testid": "plugin-import-blocked", text: "存在阻塞，不可确认" }))),
    notice(preview.canCommit ? "info" : "warn", preview.canCommit ? "静态预览完成：确认前不会登记" : "静态预览发现阻塞项",
      "预览只做静态解析、目录比对与离线依赖解析：未写目录、未写制品对象、未执行插件代码、未联网、未提交作业。确认时会按同一摘要重新校验并原子登记。",
      { testId: "plugin-import-preview-note" }),
    h("div", { class: "pi-preview-grid" },
      h("div", { class: "pi-preview-block", "data-testid": "plugin-import-manifest" },
        h("h4", { text: "清单、表单与固定摘要" }),
        pcKv([
          ["名称 / 类型", `${preview.name || preview.id} · ${pluginTypeLabel(preview.type)}`],
          ["分类", preview.category || "—"],
          ["说明", preview.description || "—"],
          ["SDK / 执行方式", `v${preview.sdkVersion ?? "—"} · ${preview.execution === "native" ? "Rust 原生可执行（plugin.bin）" : "WASM 沙箱（plugin.wasm）"}`],
          ["权限", (preview.permissions || []).length ? h("div", { class: "row" }, ...preview.permissions.map((permission) => h("span", { class: "badge warn mono", text: permission }))) : h("span", { class: "muted", text: "无额外权限" })],
          ["产物摘要（SHA-256）", h("code", { class: "mono pi-break", "data-testid": "plugin-import-digest", text: preview.digest })],
          ["归档摘要（SHA-256）", h("code", { class: "mono pi-break", "data-testid": "plugin-import-archive-sha", text: preview.archiveSha256 })],
          ["归档大小", `${preview.archiveBytes} 字节`],
          ["字段数", `${preview.form?.fields?.length || 0} 个声明字段`],
          ["安装渠道", preview.source?.label || "浏览器离线导入"],
        ])),
      h("div", { class: "pi-preview-block", "data-testid": "plugin-import-trust" },
        h("h4", { text: "信任、签名与来源" }),
        pcKv([
          ["信任状态", h("span", { "data-testid": "plugin-import-trust-state", text: `${trust.state || "—"} · ${trust.packageVerified ? "包已静态校验" : "未校验"}` })],
          ["原生策略", trust.requiresWorkerPolicy ? "需要 Worker 签名 flowra.native.v1 策略按固定摘要授权" : "不需要 Worker 原生策略"],
          ["信任说明", trust.note || "—"],
          ["签名", h("span", { "data-testid": "plugin-import-signature-state", text: preview.signature?.signed ? "已签名" : "未签名（目录不伪造签名）" })],
          ["签名说明", preview.signature?.note || preview.signatureNote || "—"],
          ["来源路径", preview.source?.note || "不持久化本机来源路径"],
        ]),
        h("h4", { class: "pi-subhead", text: "冲突检查" }),
        h("div", { class: `notice ${conflictState === "version_conflict" ? "warn" : "info"} pi-conflict-notice`, "data-testid": "plugin-import-conflict", role: "status" },
          icon(conflictState === "version_conflict" ? "warning" : "info", 16),
          h("div", { class: "grow" },
            h("strong", { text: pluginImportPreviewConflictText(preview) }),
            preview.conflict?.existingDigest ? h("div", { class: "small mono", text: `已登记摘要 ${preview.conflict.existingDigest}` }) : null))),
      h("div", { class: "pi-preview-block", "data-testid": "plugin-import-dependencies" },
        h("h4", { text: `离线依赖解析（${preview.dependencies?.length || 0} 项，只在已安装目录解析）` }),
        (preview.dependencies || []).length
          ? h("div", { class: "pi-dep-list" }, ...preview.dependencies.map((dependency, index) => h("div", { class: "pi-dep-row", "data-testid": `plugin-import-dependency-${index}` },
            icon("link", 14), h("span", { class: "mono", text: `${dependency.id}@${dependency.constraint}` }),
            h("span", { class: `badge ${dependency.satisfied ? "ok" : "danger"}`, text: dependency.satisfied ? `已满足 → ${dependency.resolvedVersion}` : dependency.state === "disabled" ? "依赖已停用" : dependency.state === "uninstalled" ? "依赖已卸载" : "缺少依赖" }),
            h("span", { class: "small muted", text: dependency.message || "" }))))
          : h("p", { class: "small muted", text: "该包没有声明依赖；不会自动联网下载任何内容。" })),
      h("div", { class: "pi-preview-block", "data-testid": "plugin-import-blocking" },
        h("h4", { text: "阻塞项与提醒" }),
        (preview.blocking || []).length
          ? h("ul", { class: "pi-plain-list danger-list" }, ...preview.blocking.map((item) => h("li", { "data-testid": `plugin-import-blocker-${item.code}` }, h("strong", { class: "mono", text: item.code }), ` ${item.message || ""}`)))
          : h("p", { class: "small muted", text: "没有阻塞项。" }),
        (preview.warnings || []).length
          ? h("ul", { class: "pi-plain-list warn-list" }, ...preview.warnings.map((item) => h("li", { "data-testid": `plugin-import-warning-${item.code}` }, h("strong", { class: "mono", text: item.code }), ` ${item.message || ""}`)))
          : null)),
    h("div", { class: "row pi-preview-actions" },
      h("button", { type: "button", class: "btn primary", "data-testid": "plugin-import-confirm", disabled: !preview.canCommit || imp.busy,
        title: preview.canCommit ? "确认后原子登记；需再次确认" : "存在阻塞项，先按提示处理后再预览", onClick: () => pluginImportConfirm() },
        icon(imp.busy && imp.phase === "committing" ? "refresh" : "check", 15), imp.busy && imp.phase === "committing" ? "正在登记…" : preview.canCommit ? "确认并登记" : "存在阻塞，不可确认"),
      h("button", { type: "button", class: "btn", "data-testid": "plugin-import-repreview", disabled: imp.busy, onClick: () => pluginImportPreviewNow() }, icon("refresh", 14), "重新预览"),
      h("button", { type: "button", class: "btn ghost", "data-testid": "plugin-import-abort", disabled: imp.busy, onClick: () => pluginImportCancel() }, icon("close", 14), "取消并清理暂存"),
      h("span", { class: "small muted", text: `确认会重新核对归档摘要、产物摘要、依赖与版本冲突；目录修订 ${preview.catalogRevision ?? "—"}。` })));
  return panel;
}

function renderPluginImport() {
  const imp = state.pluginImport;
  const backHref = (() => {
    const back = state.route.back || "";
    return back && back.startsWith("#/") && !back.startsWith("#/plugin-import") ? back : "#/plugins";
  })();
  const page = h("div", { class: "stack pi-page", "data-testid": "plugin-import-page" });
  page.appendChild(h("div", { class: "row pc-detail-back" }, backLink(backHref, "plugin-import-back", backHref === "#/plugins" ? "返回插件目录" : "返回上一页")));
  if (state.boot?.caller?.role !== "admin") {
    page.appendChild(pageHead("离线导入插件包", "该页面仅管理员可用。"));
    page.appendChild(h("div", { class: "card empty-state", "data-testid": "plugin-import-admin-only" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("shield", 22)),
      h("h2", { text: "仅管理员可导入插件包" }),
      h("p", { text: "当前身份只读，不能上传、预览确认或登记插件版本；页面不显示文件选择与上传入口，服务端也会按同一身份拒绝调用（permission_denied）。你仍可在插件中心查看职责、版本详情与真实引用。" }),
      h("div", { class: "actions" }, h("a", { class: "btn primary", href: "#/plugins", "data-testid": "plugin-import-admin-only-back", text: "返回插件中心" }))));
    viewEl.appendChild(page);
    return;
  }
  page.appendChild(pageHead("离线导入插件包", "管理员离线导入：选择未压缩 .tar → 分阶段上传（可断传续传）→ 静态预览清单/冲突/依赖 → 确认后原子登记。全程不执行插件代码、不启动进程或 WASM 实例、不联网；Worker 需重载目录后注册，运行时加载由 T12 负责。", [
    h("a", { class: "btn", href: "#/plugins", "data-testid": "plugin-import-catalog-link" }, icon("plug", 15), "插件中心"),
  ]));
  page.appendChild(notice("info", "包结构与安全边界", "仅接受未压缩 .tar：归档根目录只允许 plugin.toml、schema.json 与 plugin.wasm（SDK v1 WASM）或 plugin.bin（原生，仍需 Worker 签名策略授权）三个文件。上限：归档 36 MiB、64 条目、64 MiB 解压声明、512 块；拒绝 zip/gzip、绝对路径、../ 越界、符号链接/硬链接、重复或未知条目与安装脚本（不会执行任何包内脚本）。历史 Python 进程包请使用既有受控 plugins.install 渠道（浏览器导入返回 untrusted_package）。", { testId: "plugin-import-boundary" }));
  if (imp.restoring) {
    page.appendChild(h("div", { class: "card card-pad stack", "data-testid": "plugin-import-restoring", "aria-busy": "true" },
      h("span", { class: "sr-only", text: "正在恢复上次未完成的上传会话" }),
      ...[0, 1, 2].map(() => h("div", { class: "skeleton-block sk-w-55 skeleton-line", "aria-hidden": "true" }))));
  }
  if (imp.error) {
    page.appendChild(pluginImportErrorNode(imp.error));
    if (imp.uploadId && imp.selectedFile && !imp.busy) {
      page.appendChild(h("div", { class: "row" }, h("button", { type: "button", class: "btn primary", "data-testid": "plugin-import-retry", onClick: () => { state.pluginImport.error = null; state.pluginImport.phase = "idle"; pluginImportStart(); } }, icon("refresh", 14), "重试上传/续传剩余分块")));
    } else if (imp.uploadId && !imp.busy) {
      page.appendChild(h("div", { class: "row" }, h("button", { type: "button", class: "btn primary", "data-testid": "plugin-import-retry", onClick: () => { state.pluginImport.error = null; state.pluginImport.phase = "idle"; pluginImportPreviewNow(); } }, icon("refresh", 14), "重新读取预览")));
    }
  }
  if (imp.notice && !imp.error) page.appendChild(notice("info", "上传会话提示", imp.notice, { testId: "plugin-import-notice" }));

  if (imp.phase === "done" && imp.result) {
    const result = imp.result;
    const kind = result.created ? "已登记新的不可变版本" : result.restored ? "已恢复此前卸载的同版同摘要" : "同版同摘要已存在（幂等确认）";
    page.appendChild(h("section", { class: "card card-pad stack pc-panel", "data-testid": "plugin-import-result" },
      h("div", { class: "section-title" }, h("h2", {}, icon("check", 18), "3. 导入结果"), h("span", { class: "badge ok", "data-testid": "plugin-import-result-kind", text: result.created ? "created" : result.restored ? "restored" : "idempotent" })),
      notice("ok", kind, result.note || "已原子登记并清理暂存；不会执行插件代码。", { testId: "plugin-import-result-notice" }),
      pcKv([
        ["插件版本", h("span", { class: "mono", "data-testid": "plugin-import-result-version", text: `${result.plugin?.id || result.manifest?.id}@${result.plugin?.version || result.manifest?.version}` })],
        ["产物摘要（SHA-256）", h("code", { class: "mono pi-break", "data-testid": "plugin-import-result-digest", text: result.digest || "—" })],
        ["归档摘要（SHA-256）", h("code", { class: "mono pi-break", text: result.archiveSha256 || "—" })],
        ["目录修订", `${result.revision ?? "—"}`],
        ["可调度状态", "已登记到目录；Worker 需重载目录并重新注册后才会出现在可调度快照中（注册 ≠ 运行时已加载，T12）"],
        ["确认结果", result.created ? "新建" : result.restored ? "恢复已卸载版本（未新建第二份制品）" : "幂等：未改写目录记录，仅清理暂存"],
      ]),
      h("div", { class: "row" },
        h("a", { class: "btn primary", href: pluginDetailHref({ id: result.plugin?.id || result.manifest?.id, version: result.plugin?.version || result.manifest?.version }, "#/plugins"), "data-testid": "plugin-import-result-open" }, icon("article", 14), "查看版本详情"),
        h("a", { class: "btn", href: "#/plugins", "data-testid": "plugin-import-result-catalog" }, icon("plug", 14), "返回插件中心"),
        h("button", { type: "button", class: "btn ghost", "data-testid": "plugin-import-another", onClick: () => { state.pluginImport = pluginImportInitial(); render(); } }, icon("upload", 14), "继续导入另一个包"))));
    viewEl.appendChild(page);
    return;
  }

  const busy = imp.busy;
  const step1 = h("section", { class: "card card-pad stack pc-panel pi-step", "data-testid": "plugin-import-step-select" },
    h("div", { class: "section-title" }, h("h2", {}, icon("upload", 18), "1. 选择本地包并分阶段上传"), h("span", { class: "badge muted", text: "未压缩 .tar · ≤36 MiB" })),
    h("div", {
      class: `pi-drop${imp.selectedFile ? " has-file" : ""}`, "data-testid": "plugin-import-drop", role: "group", "aria-label": "拖放或选择本地插件包",
      onDragover: (event) => { event.preventDefault(); event.currentTarget.classList.add("over"); },
      onDragleave: (event) => { event.currentTarget.classList.remove("over"); },
      onDrop: (event) => { event.preventDefault(); event.currentTarget.classList.remove("over"); const file = event.dataTransfer?.files?.[0]; if (file) pluginImportSelectFile(file); },
    },
      h("span", { class: "pi-drop-icon", "aria-hidden": "true" }, icon("upload", 22)),
      h("div", { class: "pi-drop-copy" },
        h("strong", { text: imp.selectedFile ? "已选择包，可开始/继续上传" : "把插件包 .tar 拖到这里，或从本机选择文件" }),
        h("span", { class: "small muted", text: "浏览器只读取你选择的文件；上传经同源 Studio/Coordinator 管理接口写入暂存，不联网抓取任何内容，也不执行包内代码或脚本。" })),
      h("label", { class: "btn primary pi-file-button", for: "plugin-import-file-input" }, icon("file-text", 15), imp.selectedFile ? "重新选择文件" : "选择本地包"),
      h("input", { id: "plugin-import-file-input", type: "file", accept: ".tar,application/x-tar", class: "sr-only", "aria-label": "选择本地插件包 .tar 文件", "data-testid": "plugin-import-file", disabled: busy,
        onChange: (event) => { const file = event.target.files?.[0]; event.target.value = ""; if (file) pluginImportSelectFile(file); } })),
    imp.selectedFile ? h("div", { class: "pi-file-info", "data-testid": "plugin-import-file-info" },
      icon("file-text", 15), h("span", { class: "mono", "data-testid": "plugin-import-file-name", text: pluginImportFileLabel(imp) }),
      imp.uploadId ? h("span", { class: "badge muted", text: `上传会话 ${String(imp.uploadId).slice(0, 8)}…` }) : null,
      imp.uploadId ? h("span", { class: `badge ${imp.missing.length ? "warn" : "ok"}`, "data-testid": "plugin-import-file-received", text: `已收到 ${imp.received.length}/${imp.chunkCount} 块${imp.missing.length ? ` · 缺 ${imp.missing.length} 块` : ""}` }) : null) : null,
    (busy || imp.uploadId) ? h("div", { class: "pi-progress-row" },
      h("progress", { class: "pi-progress", max: "100", value: String(Math.max(0, Math.min(100, imp.progress || 0))), "aria-label": "上传进度", "data-testid": "plugin-import-progress" }),
      h("span", { class: "small muted", "data-testid": "plugin-import-progress-text", text: `${imp.phase === "previewing" ? "正在读取静态预览…" : imp.phase === "committing" ? "正在原子登记…" : `已上传 ${imp.received.length}/${imp.chunkCount} 块 · ${imp.progress || 0}%${imp.missing.length ? ` · 剩余 ${imp.missing.length} 块` : ""}`}` })) : null,
    h("div", { class: "row pi-upload-actions" },
      h("button", { type: "button", class: "btn primary", "data-testid": "plugin-import-start", disabled: !imp.selectedFile || busy,
        onClick: () => { if (imp.allUploaded && imp.resumeInfo && !imp.preview) pluginImportPreviewNow(); else pluginImportStart(); } },
        icon(busy && imp.phase === "uploading" ? "refresh" : "upload", 15), busy && imp.phase === "uploading" ? "正在上传…" : imp.allUploaded && imp.resumeInfo ? "载入预览" : imp.resumeInfo ? "继续上传剩余分块" : "开始上传"),
      imp.phase === "uploading" && busy ? h("button", { type: "button", class: "btn ghost", "data-testid": "plugin-import-cancel", onClick: () => pluginImportCancel() }, icon("close", 14), "取消上传") : null,
      imp.uploadId && !imp.busy ? h("button", { type: "button", class: "btn ghost", "data-testid": "plugin-import-abort-inline", onClick: () => pluginImportAbort({ silent: false }) }, icon("close", 14), "取消并清理暂存") : null,
      h("span", { class: "small muted", text: "上传中断后可刷新/重开本页，再选择同一个文件继续上传剩余分块；已收到的块不会重复发送。" })));
  page.appendChild(step1);
  if (imp.preview) page.appendChild(pluginImportPreviewNode(imp.preview, imp));
  else if (!busy && imp.phase !== "error") page.appendChild(h("div", { class: "card card-pad muted", "data-testid": "plugin-import-preview-pending", text: "上传完成后将在这里显示静态预览清单、冲突检查、离线依赖与确认按钮；预览前不会登记任何版本。" }));
  viewEl.appendChild(page);
}

async function togglePluginVersion(action) {
  const detail = state.pluginDetail;
  if (!detail || state.pluginActionBusy) return;
  const enabling = action === "enable";
  const key = `${detail.id}@${detail.version}`;
  const confirmed = await confirmDialog({
    title: enabling ? "启用插件版本？" : "停用插件版本？",
    description: enabling
      ? `启用 ${key} 后，新任务可选择该版本；已发布任务仍固定原版本与摘要。不会自动让 Worker 加载该插件，也不会替换运行中的版本；Worker 需重载目录以更新注册快照。`
      : `停用 ${key} 后，新任务准备和执行前复核会被阻止；不删除历史、旧产物、账本或已发布任务。已发布任务仍固定原版本与摘要，不会静默改用其它版本。运行时驻留代码的卸载由 T12 管理，本操作不声称已卸载。`,
    confirmLabel: enabling ? "确认启用" : "确认停用",
    cancelLabel: "取消",
    tone: enabling ? "primary" : "danger",
    testId: "plugin-toggle-dialog",
  });
  if (!confirmed) return;
  state.pluginActionBusy = action;
  state.pluginActionError = null;
  render();
  try {
    const requestId = `t10-${action}-${detail.id}-${detail.version}-${randomHex(4)}`;
    await api.pluginAction(key, action, requestId);
    setToast(enabling ? `已启用 ${key}` : `已停用 ${key}`, "ok");
    await Promise.allSettled([
      loadPluginDetailData(routeGeneration, { force: true }),
      loadPluginCatalogData(routeGeneration, { force: true }),
    ]);
  } catch (error) {
    if (state.expired) return;
    state.pluginActionError = error;
  } finally {
    state.pluginActionBusy = null;
    if (state.route.view === "plugin") render();
  }
}

/* --------------------- T08 workbench, alerts, events --------------------- */

const T08_PAGE_SIZE = 20;
const T08_RANGES = [
  ["15m", "最近 15 分钟", 15 * 60 * 1000],
  ["1h", "最近 1 小时", 60 * 60 * 1000],
  ["24h", "最近 24 小时", 24 * 60 * 60 * 1000],
  ["7d", "最近 7 天", 7 * 24 * 60 * 60 * 1000],
  ["all", "全部时间", null],
];
const T08_ALERT_KIND_LABELS = {
  node_offline: "节点离线", node_slow: "慢节点/高负载", node_draining: "节点排空中",
  capacity_pressure: "容量/背压等待", drain_pinned_waiting: "严格指定节点等待",
  job_failed: "作业失败", sync_failed: "同步失败", pending_output: "输出待确认",
  sync_lag: "同步延迟/积压", sync_staging_capacity: "暂存容量预警",
};
const T08_SEVERITIES = [["critical", "严重"], ["warning", "警告"], ["info", "提示"]];
const T08_OUTCOMES = [["ok", "成功"], ["error", "错误"], ["denied", "拒绝"], ["replayed", "幂等重放"], ["dry_run", "预检"]];
const T08_OBJECT_TYPES = [["node", "Worker 节点"], ["job", "作业"], ["sync", "同步任务"]];
const T08_RESOURCE_TYPES = ["node", "job", "sync", "connection", "plugin", "draft", "plan", "event", "operation", "checkpoint", "security", "process"];

function t08Now() { return Date.now(); }

function rangeQuery() {
  const out = {};
  if (state.route.from !== null && state.route.from !== undefined) out.from = state.route.from;
  if (state.route.to !== null && state.route.to !== undefined) out.to = state.route.to;
  return out;
}

function rangePresetId() {
  const from = state.route.from;
  const to = state.route.to;
  if (from === null && to === null) return "24h";
  if (from === "0") return "all";
  const diff = Number(to || Date.now()) - Number(from);
  const match = T08_RANGES.find(([, , ms]) => ms !== null && Math.abs(diff - ms) <= 180000);
  return match ? match[0] : "custom";
}

function rangePresetTarget(id) {
  if (id === "all") return { from: "0", to: String(t08Now()) };
  const preset = T08_RANGES.find(([key]) => key === id);
  if (!preset || preset[2] === null) return { from: null, to: null };
  const to = t08Now();
  return { from: String(to - preset[2]), to: String(to) };
}

function t08ViewOptions(overrides = {}) {
  const r = state.route;
  const base = { from: r.from, to: r.to };
  if (r.view === "alerts") Object.assign(base, {
    severity: r.severity, kind: r.kind, objectType: r.objectType, objectId: r.objectId, alertId: r.alertId,
  });
  if (r.view === "events") Object.assign(base, {
    identity: r.identity, operation: r.operation, outcome: r.outcome,
    resourceType: r.resourceType, resourceId: r.resourceId, requestId: r.requestId,
    eventSeq: r.eventSeq, page: r.page || 1,
  });
  return { ...base, ...overrides };
}

function reloadT08Route() {
  state.route = parseRoute();
  state.currentHash = location.hash || "#/";
  updateNav();
  onRoute();
}

function navigateT08(overrides = {}) {
  const target = routeHash(state.route.view, t08ViewOptions(overrides));
  if (location.hash === target) { reloadT08Route(); return; }
  replaceHash(target);
  reloadT08Route();
}

function rerenderPreservingView() {
  const focusId = document.activeElement?.dataset?.testid || null;
  const scrollY = window.scrollY;
  render();
  window.scrollTo(0, scrollY);
  if (focusId) {
    const target = viewEl.querySelector(`[data-testid="${CSS.escape(focusId)}"]`);
    if (target && typeof target.focus === "function" && !target.disabled) target.focus({ preventScroll: true });
  }
}

function armT08Skeleton({ visibleKey, timerKey, shouldShow }) {
  if (state[timerKey]) { clearTimeout(state[timerKey]); state[timerKey] = null; }
  state[visibleKey] = false;
  state[timerKey] = setTimeout(() => {
    state[timerKey] = null;
    if (shouldShow()) { state[visibleKey] = true; render(); }
  }, SKELETON_DELAY_MS);
}

function clearT08Skeleton(visibleKey, timerKey) {
  if (state[timerKey]) { clearTimeout(state[timerKey]); state[timerKey] = null; }
  state[visibleKey] = false;
}

function t08RangeControl(prefix) {
  const active = rangePresetId();
  return h("div", { class: "t08-range", role: "group", "aria-label": "时间范围", "data-testid": `${prefix}-range` },
    ...T08_RANGES.map(([id, label]) => h("button", {
      type: "button", class: `btn small ${active === id ? "primary" : ""}`, "data-testid": `${prefix}-range-${id}`,
      "aria-pressed": active === id ? "true" : "false",
      onClick: () => {
        const target = rangePresetTarget(id);
        navigateT08({ from: target.from, to: target.to, page: 1, alertId: null, eventSeq: null });
      },
    }, label)),
    active === "custom" ? h("span", { class: "badge muted", "data-testid": `${prefix}-range-custom`, text: "自定义范围" }) : null);
}

function severityBadge(severity) {
  const label = (T08_SEVERITIES.find(([key]) => key === severity) || [severity, severity || "未知"])[1];
  const tone = severity === "critical" ? "danger" : severity === "warning" ? "warn" : "accent";
  return h("span", { class: `badge ${tone}`, "data-testid": `severity-${severity || "unknown"}`, text: label });
}

function outcomeBadge(outcome) {
  const tone = outcome === "ok" ? "ok" : outcome === "error" ? "danger" : outcome === "denied" ? "warn" : outcome === "replayed" ? "accent" : "muted";
  const label = (T08_OUTCOMES.find(([key]) => key === outcome) || [outcome, outcome || "未知"])[1];
  return h("span", { class: `badge ${tone}`, text: label });
}

function t08ObjectHref(objectType, objectId, back) {
  const backValue = back || location.hash || "#/home";
  if (!objectId) return null;
  if (objectType === "node") return routeHash("node", { workerId: objectId, back: backValue });
  if (objectType === "job") return routeHash("job", { jobId: objectId, back: backValue });
  if (objectType === "sync") return routeHash("sync", { syncId: objectId, back: backValue });
  return null;
}

function alertDetailHref(alert, window) {
  const route = state.route;
  const onAlerts = route.view === "alerts";
  return routeHash("alerts", {
    alertId: alert.id, from: String(window.fromMs), to: String(window.toMs), back: location.hash || "#/home",
    severity: onAlerts ? route.severity : null, kind: onAlerts ? route.kind : null,
    objectType: onAlerts ? route.objectType : null, objectId: onAlerts ? route.objectId : null,
    page: onAlerts ? (route.page || 1) : 1,
  });
}

function eventsHref(query = {}) {
  return routeHash("events", { from: state.route.from, to: state.route.to, ...query });
}

function alertRow(alert, { window, compact = false, back = null } = {}) {
  const href = alertDetailHref(alert, window);
  const objectHref = t08ObjectHref(alert.objectType, alert.objectId, back || location.hash || "#/home");
  return h("article", { class: "t08-alert-row", "data-testid": `alert-row-${alert.id}` },
    h("div", { class: "t08-alert-main" },
      h("div", { class: "row t08-alert-title-row" },
        severityBadge(alert.severity),
        h("a", { class: "t08-alert-title", href, "data-testid": `alert-open-${alert.kind}-${alert.objectId}`, text: alert.title }),
        h("span", { class: "badge muted", text: T08_ALERT_KIND_LABELS[alert.kind] || alert.kind })),
      h("p", { class: "small muted t08-alert-message", text: alert.message }),
      h("div", { class: "row small muted t08-alert-meta" },
        h("span", { class: "mono", text: `${alert.objectType}:${alert.objectId}` }),
        h("span", { text: `${formatTime(alert.occurredAtMs)}（${formatRelative(alert.occurredAtMs)}）` }),
        objectHref ? h("a", { href: objectHref, "data-testid": `alert-object-${alert.kind}-${alert.objectId}`, text: "打开对象" }) : null,
        h("a", { href, "data-testid": `alert-detail-${alert.kind}-${alert.objectId}`, text: "告警详情" }))),
    compact ? null : h("div", { class: "t08-alert-action small muted", text: alert.actionHint }));
}

async function refreshHome({ silent = false } = {}) {
  const token = ++state.homeLoadToken;
  state.homeLoading = true;
  if (!silent) state.homeError = null;
  try {
    const { result } = await api.workbench(rangeQuery());
    if (token !== state.homeLoadToken) return;
    state.home = result;
    state.homeError = null;
    state.homePollError = null;
  } catch (error) {
    if (token !== state.homeLoadToken) return;
    if (state.home) state.homePollError = error; else state.homeError = error;
  } finally {
    if (token === state.homeLoadToken) { state.homeLoading = false; state.homeSkeletonVisible = false; clearT08Skeleton("homeSkeletonVisible", "homeSkeletonTimer"); }
  }
}

async function loadHomeRoute(generation) {
  const key = JSON.stringify(rangeQuery());
  if (state.homeKey !== key) { state.home = null; state.homeError = null; state.homeKey = key; }
  const token = ++state.homeLoadToken;
  state.homeLoading = true;
  state.homeError = null;
  state.homePollError = null;
  if (!state.home) {
    armT08Skeleton({
      visibleKey: "homeSkeletonVisible", timerKey: "homeSkeletonTimer",
      shouldShow: () => token === state.homeLoadToken && state.route.view === "home" && state.homeLoading,
    });
  }
  try {
    const { result } = await api.workbench(rangeQuery());
    if (token !== state.homeLoadToken || generation !== routeGeneration) return;
    state.home = result;
    state.homeError = null;
  } catch (error) {
    if (token !== state.homeLoadToken || generation !== routeGeneration) return;
    if (state.home) state.homePollError = error; else state.homeError = error;
  } finally {
    if (token === state.homeLoadToken && generation === routeGeneration) {
      state.homeLoading = false;
      clearT08Skeleton("homeSkeletonVisible", "homeSkeletonTimer");
    }
  }
}

function stopHomePoll() {
  if (state.homePollTimer) { clearTimeout(state.homePollTimer); state.homePollTimer = null; }
}

function scheduleHomePoll() {
  stopHomePoll();
  if (state.route.view !== "home") return;
  state.homePollTimer = setTimeout(async () => {
    state.homePollTimer = null;
    if (state.route.view !== "home" || state.expired) return;
    if (!document.hidden && !document.querySelector("dialog[open]")) {
      const before = state.home ? JSON.stringify(state.home) : null;
      await refreshHome({ silent: true });
      if (state.route.view !== "home") return;
      const after = state.home ? JSON.stringify(state.home) : null;
      if (before !== after || state.homePollError) rerenderPreservingView();
    }
    scheduleHomePoll();
  }, 8000);
}

function renderHomeSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line-sm ${width}`, "aria-hidden": "true" });
  const block = (width) => h("span", { class: `skeleton-block skeleton-line ${width}`, "aria-hidden": "true" });
  return h("div", { class: "stack t08-page t08-skeleton", "data-testid": "home-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载运维工作台" }),
    h("div", { class: "detail-head t08-skeleton-head", "aria-hidden": "true" },
      h("div", { class: "stack" }, block("sk-w-40"), line("sk-w-70")),
      h("div", { class: "row" }, h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }), h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }))),
    h("div", { class: "home-stats", "data-testid": "home-skeleton-stats", "aria-hidden": "true" },
      ...Array.from({ length: 4 }, () => h("div", { class: "card card-pad home-stat home-skeleton-stat" }, line("sk-w-40"), block("sk-w-55"), line("sk-w-70")))),
    h("div", { class: "home-grid", "aria-hidden": "true" },
      h("div", { class: "card card-pad stack t08-skeleton-panel" }, line("sk-w-30"),
        ...Array.from({ length: 4 }, () => h("div", { class: "t08-skeleton-row" }, line("sk-w-65"), line("sk-w-30")))),
      h("div", { class: "card card-pad stack t08-skeleton-panel" }, line("sk-w-30"),
        ...Array.from({ length: 5 }, () => h("div", { class: "t08-skeleton-row" }, line("sk-w-55"), line("sk-w-25"))))));
}

function homeStatCard({ testId, label, value, hint, href, tone = "" }) {
  return h("a", { class: `card card-pad home-stat ${tone}`.trim(), href, "data-testid": testId },
    h("span", { class: "small muted home-stat-label", text: label }),
    h("strong", { class: "home-stat-value", "data-testid": `${testId}-value`, text: value }),
    h("span", { class: "small muted home-stat-hint", text: hint }),
    h("span", { class: "home-stat-go small", text: "下钻 →" }));
}

function renderHome() {
  const data = state.home;
  if (!data) {
    if (state.homeError) {
      const error = state.homeError;
      viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "home-error" },
        h("div", { class: "row" }, icon("activity", 22), h("h1", { text: "运维工作台暂时不可用" })),
        errorNotice(error, {
          title: "读取工作台失败", testId: "home-error-notice", object: "运维工作台总览",
          impact: "当前未显示告警、节点与任务摘要；不会影响作业提交、调度与同步。",
          next: "确认 Coordinator 与管理接口可用后重试；告警/工作台不可用不影响提交与派发。",
          retry: async () => { await loadHomeRoute(routeGeneration); render(); },
        })));
      return;
    }
    if (state.homeSkeletonVisible) { viewEl.appendChild(renderHomeSkeleton()); return; }
    viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "home-loading" },
      h("div", { class: "row" }, icon("activity", 22), h("h1", { text: "正在读取运维工作台" })),
      h("p", { class: "muted", text: "读取需处理的任务、节点容量、告警与最近事件…" })));
    return;
  }
  const window = data.window || { fromMs: Number(state.route.from || t08Now() - 86400000), toMs: Number(state.route.to || t08Now()) };
  const from = String(window.fromMs);
  const to = String(window.toMs);
  const alerts = data.alerts || {};
  const attention = data.attention || {};
  const tasks = data.tasks || {};
  const nodes = data.nodes || {};
  const summary = nodes.summary || {};
  const syncs = data.syncs || {};
  const events = data.events || {};
  const back = location.hash || "#/home";
  const refresh = h("button", {
    type: "button", class: "btn small", "data-testid": "home-refresh", disabled: state.homeLoading,
    onClick: async () => { await loadHomeRoute(routeGeneration); rerenderPreservingView(); },
  }, icon("refresh", 14), state.homeLoading ? "刷新中…" : "刷新");
  const head = pageHead("运维工作台", "优先呈现需处理的任务、延迟与容量异常；所有卡片与告警按时间范围下钻，返回保留筛选上下文。", [
    refresh,
    h("a", { class: "btn small", href: routeHash("alerts", { from, to, back }), "data-testid": "home-open-alerts" }, icon("warning", 14), "全部告警"),
    h("a", { class: "btn small", href: routeHash("events", { from, to, back }), "data-testid": "home-open-events" }, icon("list", 14), "事件检索"),
  ], "home-head");
  const toolbar = h("div", { class: "t08-toolbar row between" },
    t08RangeControl("home"),
    h("span", { class: "small muted", "data-testid": "home-window", text: `时间范围：${formatTime(window.fromMs)} 至 ${formatTime(window.toMs)}（事件与失败作业按发生/入队时间；当前状态告警不隐藏）` }));
  const parts = [head, toolbar];
  if (state.homePollError) {
    parts.push(notice("warn", "自动刷新暂时失败", `保留上一次成功读取的内容；${state.homePollError.message || state.homePollError.code || ""}`, {
      testId: "home-poll-error",
      action: h("button", { type: "button", class: "btn small", "data-testid": "home-poll-retry", onClick: async () => { await refreshHome(); rerenderPreservingView(); } }, "重试"),
    }));
  }
  const failedCount = tasks.failed?.count ?? 0;
  const pendingCount = tasks.pending?.count ?? 0;
  parts.push(h("div", { class: "home-stats", "data-testid": "home-stats" },
    homeStatCard({
      testId: "home-stat-alerts", label: "需处理", value: String(attention.total ?? alerts.total ?? 0),
      hint: `严重 ${attention.critical ?? 0} · 警告 ${attention.warning ?? 0} · 提示 ${attention.info ?? 0}`,
      href: routeHash("alerts", { from, to, back }), tone: Number(attention.critical || 0) > 0 ? "attention-critical" : "",
    }),
    homeStatCard({
      testId: "home-stat-tasks", label: "任务", value: String(pendingCount + failedCount),
      hint: `等待 ${pendingCount} · 时间窗失败 ${failedCount} · 运行中 ${tasks.running?.count ?? 0}`,
      href: routeHash("job", { from, to, back }), tone: failedCount > 0 ? "attention-warning" : "",
    }),
    homeStatCard({
      testId: "home-stat-nodes", label: "节点", value: `${summary.online ?? 0}/${summary.total ?? 0}`,
      hint: `离线 ${summary.offline ?? 0} · 排空 ${summary.draining ?? 0} · 慢节点 ${summary.slow ?? 0}`,
      href: routeHash("alerts", { from, to, kind: "node_offline", back }), tone: Number(summary.offline || 0) > 0 || Number(summary.slow || 0) > 0 ? "attention-warning" : "",
    }),
    homeStatCard({
      testId: "home-stat-events", label: "时间窗事件",
      value: events.available ? String((events.errors ?? 0) + (events.denied ?? 0)) : "—",
      hint: events.available ? `错误 ${events.errors ?? 0} · 拒绝 ${events.denied ?? 0} · 全部 ${events.total ?? "—"}` : "当前身份无权读取审计事件",
      href: routeHash("events", { from, to, outcome: "error", back }), tone: Number(events.errors || 0) > 0 ? "attention-warning" : "",
    })));

  const alertItems = alerts.items || [];
  const alertPanel = h("section", { class: "card card-pad stack home-panel", "data-testid": "home-alerts-panel" },
    h("div", { class: "row between" },
      h("h2", { class: "t08-panel-title" }, icon("warning", 16), "优先处理"),
      h("a", { class: "btn ghost small", href: routeHash("alerts", { from, to, back }), "data-testid": "home-alerts-all-link", text: `全部告警（${attention.total ?? 0}）` })),
    alerts.available === false
      ? notice("warn", "告警暂不可用", alerts.reason || "告警数据来源当前不可读；作业提交与派发不依赖该区域。", { testId: "home-alerts-unavailable" })
      : alertItems.length
        ? h("div", { class: "stack t08-alert-list", "data-testid": "home-alert-list" }, ...alertItems.map((alert) => alertRow(alert, { window, compact: true, back })))
        : h("div", { class: "t08-empty", "data-testid": "home-alerts-empty" },
            icon("check", 20), h("strong", { text: "当前没有需要处理的告警" }),
            h("span", { class: "small muted", text: "没有慢节点、离线、排空、容量等待、失败作业/同步或待确认输出；新异常会在下次刷新出现。" })));

  const nodeItems = nodes.items || [];
  const nodePanel = h("section", { class: "card card-pad stack home-panel", "data-testid": "home-nodes-panel" },
    h("div", { class: "row between" },
      h("h2", { class: "t08-panel-title" }, icon("server", 16), "容量与节点"),
      h("a", { class: "btn ghost small", href: "#/nodes", "data-testid": "home-nodes-all-link", text: "全部节点" })),
    summary.samplingUnavailable?.length
      ? h("p", { class: "small muted", "data-testid": "home-nodes-no-samples", text: `暂无宿主采样：${summary.samplingUnavailable.join("、")}（未伪造 0；资源占用与容量仍以调度快照为准）` })
      : null,
    summary.available === false
      ? notice("warn", "节点数据暂不可用", summary.reason || "当前身份或进程无法读取 Worker 目录。", { testId: "home-nodes-unavailable" })
      : nodeItems.length
        ? h("div", { class: "stack t08-node-list", "data-testid": "home-node-list" }, ...nodeItems.map((node) => h("article", { class: `t08-node-row${node.alerting ? " attention" : ""}`, "data-testid": `home-node-${node.id}` },
            h("div", { class: "row between" },
              h("div", { class: "row" },
                h("a", { class: "mono t08-node-id", href: routeHash("node", { workerId: node.id, back }), "data-testid": `home-node-link-${node.id}`, text: node.id }),
                h("span", { class: `badge ${node.online ? "ok" : "danger"}`, text: node.online ? "在线" : "离线" }),
                node.draining ? h("span", { class: "badge warn", text: "排空中" }) : null,
                node.alerting ? h("span", { class: "badge danger", text: "需处理" }) : null),
              h("a", { class: "btn ghost small", href: routeHash("node", { workerId: node.id, tab: "resources", back }), "data-testid": `home-node-resources-${node.id}`, text: "资源趋势" })),
            h("div", { class: "t08-node-metrics small" },
              h("span", { text: `CPU ${node.cpuPercent === null || node.cpuPercent === undefined ? "暂无数据" : `${Number(node.cpuPercent).toFixed(1)}%`}` }),
              h("span", { text: `内存 ${node.memoryPercent === null || node.memoryPercent === undefined ? "暂无数据" : `${Number(node.memoryPercent).toFixed(1)}%`}` }),
              h("span", { text: `空闲槽 ${node.free?.slots ?? "暂无数据"}` }),
              h("span", { text: `运行任务 ${node.runningJobs ?? 0}` }),
              h("span", { text: `租约剩余 ${node.leaseRemainingMs ?? "—"} ms` }),
              node.lastSeenAtMs ? h("span", { class: "muted", text: `最后更新 ${formatTime(node.lastSeenAtMs)}` }) : null),
            (node.strains || []).length
              ? h("div", { class: "row t08-strains" }, ...(node.strains || []).map((strain) => h("span", { class: "badge warn", text: `${strain.metric} ${Number(strain.value).toFixed ? Number(strain.value).toFixed(1) : strain.value}` })))
              : null)))
        : h("div", { class: "t08-empty", "data-testid": "home-nodes-empty" }, icon("server", 20), h("strong", { text: "暂无节点数据" }),
            h("span", { class: "small muted", text: "尚未有 Worker 注册或目录已淘汰离线记录。" })));

  const jobRow = (job, kind) => h("article", { class: "t08-task-row", "data-testid": `home-${kind}-${job.job_id}` },
    h("div", { class: "row between" },
      h("div", { class: "row" },
        h("a", { class: "mono", href: routeHash("job", { jobId: job.job_id, back }), "data-testid": `home-job-link-${job.job_id}`, text: job.job_id }),
        jobStateBadge(job.state),
        job.sync_id ? h("a", { class: "small", href: routeHash("sync", { syncId: job.sync_id, back }), text: `同步 ${job.sync_id}` }) : null),
      h("span", { class: "small muted", text: kind === "pending" ? `等待 ${formatElapsedMs(job.waitedMs || 0)}${job.reason ? ` · ${job.reason}` : ""}` : job.error?.code ? `失败码 ${job.error.code}` : formatTime(job.enqueuedAtMs) })),
    kind === "failed"
      ? h("p", { class: "small muted", text: `能力 ${job.capability || "—"} · 入队 ${formatTime(job.enqueuedAtMs)}；打开作业详情查看诊断与恢复入口。` })
      : kind === "pending"
        ? h("p", { class: "small muted", text: `能力 ${job.capability || "—"} · 优先级 ${job.priority || "normal"} · ${job.units ?? 1} 单元；${job.reason === "node_draining" ? "等待的节点排空中，恢复调度后按原规则派发。" : "容量或匹配条件满足后由调度器按原规则派发。"}` })
        : h("p", { class: "small muted", text: `状态 ${jobStateLabel(job.state)} · 能力 ${job.capability || "—"} · ${(job.assignments || []).map((item) => item.worker).join("、") || "尚未绑定节点"}` }));
  const taskPanel = h("section", { class: "card card-pad stack home-panel", "data-testid": "home-tasks-panel" },
    h("div", { class: "row between" },
      h("h2", { class: "t08-panel-title" }, icon("list", 16), "任务"),
      h("a", { class: "btn ghost small", href: routeHash("job", { from, to, back }), "data-testid": "home-tasks-all-link", text: "运行记录" })),
    tasks.available === false
      ? notice("warn", "任务数据暂不可用", tasks.reason || "当前身份或调度器无法读取任务。", { testId: "home-tasks-unavailable" })
      : h("div", { class: "stack t08-task-groups" },
          (tasks.pending?.items || []).length
            ? h("div", { class: "stack" }, h("h3", { class: "t08-sub-title", text: `等待调度（${tasks.pending.count}）` }), ...tasks.pending.items.map((job) => jobRow(job, "pending")))
            : null,
          (tasks.failed?.items || []).length
            ? h("div", { class: "stack" }, h("h3", { class: "t08-sub-title", text: `时间窗内失败（${tasks.failed.count}）` }), ...tasks.failed.items.map((job) => jobRow(job, "failed")))
            : null,
          (tasks.running?.items || []).length
            ? h("div", { class: "stack" }, h("h3", { class: "t08-sub-title", text: `进行中（${tasks.running.count}）` }), ...tasks.running.items.map((job) => jobRow(job, "running")))
            : null,
          !(tasks.pending?.items || []).length && !(tasks.failed?.items || []).length && !(tasks.running?.items || []).length
            ? h("div", { class: "t08-empty", "data-testid": "home-tasks-empty" }, icon("check", 20), h("strong", { text: "当前没有等待、运行中或时间窗内失败的作业" }))
            : null));

  const syncPanel = h("section", { class: "card card-pad stack home-panel", "data-testid": "home-syncs-panel" },
    h("div", { class: "row between" },
      h("h2", { class: "t08-panel-title" }, icon("sync", 16), "同步任务"),
      h("a", { class: "btn ghost small", href: "#/syncs", "data-testid": "home-syncs-all-link", text: "全部同步" })),
    syncs.available === false
      ? notice("info", "同步数据不可用", syncs.reason === "permission_denied" ? "当前身份无权读取同步任务；作业与节点告警仍按权限显示。" : (syncs.reason || "同步记录暂不可读。"), { testId: "home-syncs-unavailable" })
      : (syncs.items || []).length
        ? h("div", { class: "stack" }, ...syncs.items.map((sync) => h("article", { class: "t08-task-row", "data-testid": `home-sync-${sync.id}` },
            h("div", { class: "row between" },
              h("div", { class: "row" },
                h("a", { class: "mono", href: routeHash("sync", { syncId: sync.id, back }), "data-testid": `home-sync-link-${sync.id}`, text: sync.name || sync.id }),
                h("span", { class: `badge ${sync.status === "failed" ? "danger" : sync.status === "running" ? "accent" : "muted"}`, text: sync.status || "—" }),
                sync.pendingOutput ? h("span", { class: "badge warn", text: "输出待确认" }) : null),
              h("span", { class: "small muted", text: formatTime(sync.updatedAtMs) })),
            h("p", { class: "small muted", text: `${sync.id}${sync.table ? ` · 表 ${sync.table}` : ""} · 积压 ${sync.lag?.backlogChanges ?? "—"} · 延迟 ${sync.lag?.endToEndLagMs ?? "—"} ms${sync.lastErrorCode ? ` · 错误 ${sync.lastErrorCode}` : ""}` }))))
        : h("div", { class: "t08-empty", "data-testid": "home-syncs-empty" }, icon("check", 20), h("strong", { text: "没有失败、待确认输出或积压的同步任务" })));

  const eventItems = events.items || [];
  const eventPanel = h("section", { class: "card card-pad stack home-panel", "data-testid": "home-events-panel" },
    h("div", { class: "row between" },
      h("h2", { class: "t08-panel-title" }, icon("clock", 16), "最近事件（错误与拒绝）"),
      h("a", { class: "btn ghost small", href: routeHash("events", { from, to, back }), "data-testid": "home-events-all-link", text: "打开事件检索" })),
    events.available === false
      ? notice("info", "审计事件不可用", events.reason === "permission_denied" ? "当前身份无权读取审计事件（管理员与未受限只读身份可读）；仍可查看节点、任务与同步摘要。" : (events.note || "审计存储暂不可读；不影响提交与派发。"), { testId: "home-events-restricted" })
      : eventItems.length
        ? h("div", { class: "stack t08-event-list" }, ...eventItems.map((event) => h("article", { class: "t08-event-row", "data-testid": `home-event-${event.seq}` },
            h("div", { class: "row between" },
              h("div", { class: "row" },
                outcomeBadge(event.outcome),
                h("a", { class: "mono", href: routeHash("events", { eventSeq: event.seq, from, to, back }), "data-testid": `home-event-link-${event.seq}`, text: event.operation }),
                h("span", { class: "small muted", text: `${event.identity}${event.resourceType ? ` · ${event.resourceType}:${event.resourceId ?? "—"}` : ""}` })),
              h("span", { class: "small muted mono", text: formatTime(event.timestampMs) })),
            event.requestId ? h("p", { class: "small muted mono", text: `请求号 ${event.requestId}${event.detail ? ` · ${event.detail}` : ""}` }) : (event.detail ? h("p", { class: "small muted", text: `详情 ${event.detail}` }) : null))))
        : h("div", { class: "t08-empty", "data-testid": "home-events-empty" }, icon("check", 20), h("strong", { text: "该时间范围内没有错误或拒绝事件" })));

  parts.push(h("div", { class: "home-grid", "data-testid": "home-grid" },
    h("div", { class: "stack" }, alertPanel, taskPanel),
    h("div", { class: "stack" }, nodePanel, syncPanel, eventPanel)));
  parts.push(h("p", { class: "small muted t08-note", "data-testid": "home-note", text: data.note || "只读工作台：告警由真实数据进行有界推导，不写入调度或业务状态；告警/工作台不可用不影响作业提交与派发。" }));
  viewEl.append(...parts);
}

function t08Select(name, options, current, testId) {
  return h("select", { name, "data-testid": testId },
    ...options.map(([value, label]) => h("option", { value, selected: String(current ?? "") === String(value), text: label })));
}

function alertsQuery() {
  return {
    from: state.route.from, to: state.route.to, severity: state.route.severity, kind: state.route.kind,
    objectType: state.route.objectType, objectId: state.route.objectId, page: state.route.page || 1, limit: T08_PAGE_SIZE,
  };
}

function alertsKey() {
  return JSON.stringify({ ...alertsQuery(), alertId: state.route.alertId || "" });
}

async function loadAlertsRoute(generation) {
  const key = alertsKey();
  const token = ++state.alertsLoadToken;
  state.alertsLoading = true;
  state.alertsError = null;
  if (!state.alertsData || state.alertsData.key !== key) {
    state.alertsData = null;
    armT08Skeleton({
      visibleKey: "alertsSkeletonVisible", timerKey: "alertsSkeletonTimer",
      shouldShow: () => token === state.alertsLoadToken && state.route.view === "alerts" && state.alertsLoading,
    });
  }
  try {
    const { result } = await api.alerts(alertsQuery());
    if (token !== state.alertsLoadToken || generation !== routeGeneration) return;
    let detail = null; let detailError = null;
    const alertId = state.route.alertId;
    if (alertId) {
      const parts = String(alertId).split("~");
      if (parts.length >= 3) {
        const [kind, objectType, ...rest] = parts;
        const objectId = rest.join("~");
        try {
          const found = await api.alerts({ kind, objectType, objectId, from: state.route.from, to: state.route.to, limit: 20 });
          detail = (found.result.items || []).find((item) => item.id === alertId) || null;
        } catch (error) { detailError = error; }
      }
    }
    if (token !== state.alertsLoadToken || generation !== routeGeneration) return;
    state.alertsData = { key, result, detail, detailId: alertId || null, detailError };
  } catch (error) {
    if (token !== state.alertsLoadToken || generation !== routeGeneration) return;
    state.alertsError = error;
    state.alertsData = null;
  } finally {
    if (token === state.alertsLoadToken && generation === routeGeneration) {
      state.alertsLoading = false;
      clearT08Skeleton("alertsSkeletonVisible", "alertsSkeletonTimer");
    }
  }
}

function renderAlertsSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line-sm ${width}`, "aria-hidden": "true" });
  const block = (width) => h("span", { class: `skeleton-block skeleton-line ${width}`, "aria-hidden": "true" });
  return h("div", { class: "stack t08-page t08-skeleton", "data-testid": "alerts-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载告警与异常" }),
    h("div", { class: "detail-head", "aria-hidden": "true" }, h("div", { class: "stack" }, block("sk-w-40"), line("sk-w-70"))),
    h("div", { class: "card card-pad row t08-skeleton-row", "aria-hidden": "true" }, line("sk-w-20"), line("sk-w-20"), line("sk-w-20"), line("sk-w-15")),
    h("div", { class: "stack", "aria-hidden": "true" }, ...Array.from({ length: 4 }, () => h("div", { class: "card card-pad stack t08-skeleton-panel" }, line("sk-w-60"), line("sk-w-85"), line("sk-w-45")))));
}

function alertDetailCard(alert, data, window) {
  const related = alert.related || {};
  const back = location.hash || "#/alerts";
  const listHref = routeHash("alerts", t08ViewOptions({ alertId: null }));
  const objectHref = t08ObjectHref(alert.objectType, alert.objectId, back);
  const jobHref = related.jobId ? routeHash("job", { jobId: related.jobId, back }) : null;
  const eventQuery = { from: String(window.fromMs), to: String(window.toMs) };
  if (alert.objectType === "node") { eventQuery.resourceType = "node"; eventQuery.resourceId = alert.objectId; }
  if (alert.objectType === "job") { eventQuery.resourceType = "job"; eventQuery.resourceId = alert.objectId; }
  if (alert.objectType === "sync") { eventQuery.resourceType = "sync"; eventQuery.resourceId = alert.objectId; }
  return h("section", { class: "card card-pad stack t08-alert-detail", "data-testid": "alert-detail" },
    h("div", { class: "row between" },
      h("div", { class: "row" }, backLink(listHref, "alert-detail-back", "返回告警列表"), severityBadge(alert.severity), h("span", { class: "badge muted", text: T08_ALERT_KIND_LABELS[alert.kind] || alert.kind })),
      h("span", { class: "small muted mono", "data-testid": "alert-detail-id", text: alert.id })),
    h("h2", { class: "t08-detail-title", "data-testid": "alert-detail-title", text: alert.title }),
    h("p", { class: "t08-detail-message", "data-testid": "alert-detail-message", text: alert.message }),
    h("dl", { class: "t08-facts" },
      h("dt", { text: "发生 / 观察时间" }), h("dd", { text: `${formatTime(alert.occurredAtMs)}（${formatRelative(alert.occurredAtMs)}） · 观察于 ${formatTime(alert.observedAtMs)}` }),
      h("dt", { text: "对象" }), h("dd", {}, h("span", { class: "mono", text: `${alert.objectType}:${alert.objectId}` }), objectHref ? h("a", { class: "t08-inline-link", href: objectHref, "data-testid": "alert-detail-object", text: "打开对象详情" }) : null, jobHref && alert.objectType !== "job" ? h("a", { class: "t08-inline-link", href: jobHref, "data-testid": "alert-detail-job", text: `打开相关作业 ${related.jobId}` }) : null),
      h("dt", { text: "来源 / 状态" }), h("dd", { text: `${alert.source || "—"} · ${alert.state === "active" ? "当前状态" : "时间窗内近期"} · 证据来自真实观测数据` }),
      h("dt", { text: "处理建议" }), h("dd", { "data-testid": "alert-detail-hint", text: alert.actionHint || "—" })),
    h("div", { class: "stack" },
      h("h3", { class: "t08-sub-title", text: "证据（真实来源字段）" }),
      h("pre", { class: "t08-evidence mono", "data-testid": "alert-evidence", text: JSON.stringify(alert.evidence || {}, null, 2) })),
    h("div", { class: "row" },
      objectHref ? h("a", { class: "btn primary small", href: objectHref, "data-testid": "alert-detail-open-object", text: "打开对象详情" }) : null,
      h("a", { class: "btn small", href: routeHash("events", { ...eventQuery, back }), "data-testid": "alert-detail-events", text: "查看同对象/时间范围事件" }),
      h("a", { class: "btn ghost small", href: listHref, "data-testid": "alert-detail-return", text: "返回告警列表" })));
}

function renderAlerts() {
  const data = state.alertsData;
  if (!data) {
    if (state.alertsError) {
      const error = state.alertsError;
      viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "alerts-error" },
        h("div", { class: "row" }, icon("warning", 22), h("h1", { text: "告警与异常暂时不可用" })),
        errorNotice(error, {
          title: "读取告警失败", testId: "alerts-error-notice", object: "告警与异常",
          impact: "当前无法展示告警列表；作业提交、调度与同步不受影响。",
          next: "确认 Coordinator 可用后重试；也可以直接打开 Worker、作业与同步页面排查。",
          retry: async () => { await loadAlertsRoute(routeGeneration); render(); },
        }),
        h("div", { class: "row" }, h("a", { class: "btn", href: "#/home", text: "返回工作台" }))));
      return;
    }
    if (state.alertsSkeletonVisible) { viewEl.appendChild(renderAlertsSkeleton()); return; }
    viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "alerts-loading" },
      h("div", { class: "row" }, icon("warning", 22), h("h1", { text: "正在读取告警与异常" })),
      h("p", { class: "muted", text: "由真实节点、调度、同步与审计数据推导…" })));
    return;
  }
  const result = data.result || {};
  const window = result.window || { fromMs: Number(state.route.from || t08Now() - 86400000), toMs: Number(state.route.to || t08Now()) };
  const from = String(window.fromMs); const to = String(window.toMs);
  const back = location.hash || "#/alerts";
  const items = result.items || [];
  const refresh = h("button", {
    type: "button", class: "btn small", "data-testid": "alerts-refresh", disabled: state.alertsLoading,
    onClick: async () => { await loadAlertsRoute(routeGeneration); rerenderPreservingView(); },
  }, icon("refresh", 14), state.alertsLoading ? "刷新中…" : "刷新");
  const parts = [pageHead("告警与异常", "由真实节点目录/宿主采样、调度作业、同步记录、共享暂存与审计推导；状态类告警反映当前问题，失败作业按时间窗筛选。", [
    refresh,
    h("a", { class: "btn small", href: routeHash("events", { from, to, back }), "data-testid": "alerts-open-events" }, icon("list", 14), "事件检索"),
    h("a", { class: "btn ghost small", href: routeHash("home", { from, to, back }), "data-testid": "alerts-open-home" }, icon("activity", 14), "工作台"),
  ], "alerts-head")];
  if (state.alertsError) parts.push(notice("warn", "刷新失败，保留上一次结果", state.alertsError.message || state.alertsError.code || "", { testId: "alerts-refresh-error" }));
  if (result.available === false) parts.push(notice("warn", "告警暂不可用", result.reason || "告警数据来源当前不可读；不影响提交与派发。", { testId: "alerts-unavailable" }));
  const counts = result.counts || {};
  const form = h("form", {
    class: "card card-pad t08-filter-form", "data-testid": "alerts-filters",
    onSubmit: (event) => {
      event.preventDefault();
      const values = new FormData(event.currentTarget);
      const pick = (key) => { const value = String(values.get(key) || "").trim(); return value && value !== "all" ? value : null; };
      navigateT08({
        severity: pick("severity"), kind: pick("kind"), objectType: pick("objectType"),
        objectId: pick("objectId"), alertId: null, page: 1,
      });
    },
  },
    h("label", { class: "t08-field" }, h("span", { text: "严重级别" }), t08Select("severity", [["all", "全部级别"], ...T08_SEVERITIES], state.route.severity || "all", "alerts-filter-severity")),
    h("label", { class: "t08-field" }, h("span", { text: "告警类型" }), t08Select("kind", [["all", "全部类型"], ...Object.entries(T08_ALERT_KIND_LABELS)], state.route.kind || "all", "alerts-filter-kind")),
    h("label", { class: "t08-field" }, h("span", { text: "对象类型" }), t08Select("objectType", [["all", "全部对象"], ...T08_OBJECT_TYPES], state.route.objectType || "all", "alerts-filter-object-type")),
    h("label", { class: "t08-field grow" }, h("span", { text: "对象 ID" }), h("input", { type: "text", name: "objectId", value: state.route.objectId || "", maxlength: "128", placeholder: "如 worker-a、作业 ID", "data-testid": "alerts-filter-object-id" })),
    h("div", { class: "t08-filter-actions row" },
      h("button", { type: "submit", class: "btn primary small", "data-testid": "alerts-filter-apply" }, icon("search", 14), "筛选"),
      h("button", { type: "button", class: "btn small", "data-testid": "alerts-filter-reset", onClick: () => navigateT08({ severity: null, kind: null, objectType: null, objectId: null, alertId: null, page: 1 }) }, "清除筛选")));
  parts.push(h("div", { class: "t08-toolbar row between" },
    t08RangeControl("alerts"),
    h("div", { class: "row t08-counts", "data-testid": "alerts-counts" },
      h("span", { class: "badge danger", text: `严重 ${counts.critical ?? 0}` }),
      h("span", { class: "badge warn", text: `警告 ${counts.warning ?? 0}` }),
      h("span", { class: "badge accent", text: `提示 ${counts.info ?? 0}` }),
      h("span", { class: "small muted", "data-testid": "alerts-total", text: `共 ${result.total ?? 0} 项 · 第 ${result.page ?? 1} 页` }))));
  parts.push(form);
  if (state.route.alertId) {
    if (data.detail) parts.push(alertDetailCard(data.detail, data, window));
    else if (data.detailError) parts.push(h("section", { class: "card card-pad stack", "data-testid": "alert-detail-error" },
      h("div", { class: "row" }, backLink(routeHash("alerts", t08ViewOptions({ alertId: null })), "alert-detail-back", "返回告警列表")),
      errorNotice(data.detailError, { title: "读取告警详情失败", testId: "alert-detail-error-notice", object: state.route.alertId, impact: "仅影响告警详情；告警列表与对象未被修改。", next: "确认 Coordinator 可用后重试或返回告警列表。", retry: async () => { await loadAlertsRoute(routeGeneration); rerenderPreservingView(); } })));
    else parts.push(h("section", { class: "card card-pad stack", "data-testid": "alert-detail-missing" },
      notice("warn", "告警已解除或不在当前窗口/筛选范围", `告警 ${state.route.alertId} 当前不可见；它可能已恢复（例如节点已恢复调度、作业已重试成功）或不在所选时间范围内。`, {
        testId: "alert-detail-missing-notice",
        action: h("div", { class: "row" }, h("a", { class: "btn small", href: routeHash("alerts", t08ViewOptions({ alertId: null })), "data-testid": "alert-detail-back-list", text: "返回告警列表" }), h("a", { class: "btn ghost small", href: routeHash("alerts", { from, to, back }), text: "查看全部告警" })),
      })));
  }
  if (!items.length) {
    parts.push(h("section", { class: "card card-pad stack t08-empty-card", "data-testid": "alerts-empty" },
      icon("check", 26), h("h2", { text: "当前筛选与时间范围内没有告警/异常" }),
      h("p", { class: "muted", text: "没有匹配的慢节点、离线、排空、容量等待、失败作业/同步、待确认输出或延迟积压；可清除筛选或扩大时间范围。" }),
      h("div", { class: "row" }, h("button", { type: "button", class: "btn small", "data-testid": "alerts-empty-reset", onClick: () => navigateT08({ severity: null, kind: null, objectType: null, objectId: null, alertId: null, page: 1 }) }, "清除筛选"), h("a", { class: "btn ghost small", href: routeHash("alerts", { from: "0", to: String(t08Now()), back }), "data-testid": "alerts-empty-all-time", text: "查看全部时间" }))));
  } else {
    parts.push(h("div", { class: "stack t08-alert-list", "data-testid": "alerts-list" }, ...items.map((alert) => h("section", { class: "card card-pad", "data-testid": `alert-card-${alert.id}` },
      alertRow(alert, { window, back })))));
    if (result.total !== null && result.total !== undefined) {
      const alertPager = pager({ page: result.page || 1, total: result.total || 0, pageSize: result.pageSize || T08_PAGE_SIZE, label: "告警分页", onPage: (page) => navigateT08({ page, alertId: null }) });
      if (alertPager) parts.push(alertPager);
    } else if (result.hasMore) {
      parts.push(h("div", { class: "row between" }, h("span", { class: "small muted", text: "还有更多告警" }), h("button", { type: "button", class: "btn small", "data-testid": "alerts-next", onClick: () => navigateT08({ page: (result.page || 1) + 1, alertId: null }) }, "下一页")));
    }
  }
  if ((result.notes || []).length) parts.push(h("p", { class: "small muted", text: result.notes.join("；") }));
  parts.push(h("p", { class: "small muted t08-note", "data-testid": "alerts-note", text: result.note || "告警为读取时从真实数据推导的当前/近期异常，不持久化；告警读取失败不影响提交与派发。" }));
  viewEl.append(...parts);
}

function eventsQuery(page = state.route.page || 1) {
  const outcome = state.route.outcome;
  return {
    identity: state.route.identity, operation: state.route.operation,
    outcome: outcome && outcome !== "all" ? outcome : null,
    resourceType: state.route.resourceType && state.route.resourceType !== "all" ? state.route.resourceType : null,
    resourceId: state.route.resourceId, requestId: state.route.requestId,
    from: state.route.from, to: state.route.to, page, limit: T08_PAGE_SIZE,
  };
}

function eventsKey() {
  return JSON.stringify({ ...eventsQuery(), eventSeq: state.route.eventSeq || "" });
}

async function loadEventsRoute(generation) {
  const key = eventsKey();
  const token = ++state.eventsLoadToken;
  state.eventsLoading = true;
  state.eventsError = null;
  if (!state.eventsData || state.eventsData.key !== key) {
    state.eventsData = null;
    armT08Skeleton({
      visibleKey: "eventsSkeletonVisible", timerKey: "eventsSkeletonTimer",
      shouldShow: () => token === state.eventsLoadToken && state.route.view === "events" && state.eventsLoading,
    });
  }
  try {
    const { result } = await api.eventsSearch(eventsQuery());
    if (token !== state.eventsLoadToken || generation !== routeGeneration) return;
    let detail = null; let detailError = null;
    const seq = state.route.eventSeq;
    if (seq) {
      detail = (result.items || []).find((item) => String(item.seq) === String(seq)) || null;
      if (!detail) {
        try { detail = (await api.event(seq)).result.resource; } catch (error) { detailError = error; }
      }
    }
    if (token !== state.eventsLoadToken || generation !== routeGeneration) return;
    state.eventsData = { key, result, detail, detailSeq: seq || null, detailError };
  } catch (error) {
    if (token !== state.eventsLoadToken || generation !== routeGeneration) return;
    state.eventsError = error;
    state.eventsData = null;
  } finally {
    if (token === state.eventsLoadToken && generation === routeGeneration) {
      state.eventsLoading = false;
      clearT08Skeleton("eventsSkeletonVisible", "eventsSkeletonTimer");
    }
  }
}

function renderEventsSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line-sm ${width}`, "aria-hidden": "true" });
  const block = (width) => h("span", { class: `skeleton-block skeleton-line ${width}`, "aria-hidden": "true" });
  return h("div", { class: "stack t08-page t08-skeleton", "data-testid": "events-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载事件检索" }),
    h("div", { class: "detail-head", "aria-hidden": "true" }, h("div", { class: "stack" }, block("sk-w-40"), line("sk-w-70"))),
    h("div", { class: "card card-pad row t08-skeleton-row", "aria-hidden": "true" }, line("sk-w-20"), line("sk-w-20"), line("sk-w-20"), line("sk-w-15")),
    h("div", { class: "card card-pad stack", "aria-hidden": "true" }, ...Array.from({ length: 6 }, () => h("div", { class: "t08-skeleton-row" }, line("sk-w-25"), line("sk-w-55"), line("sk-w-15"), line("sk-w-20")))));
}

function retentionText(retention) {
  if (!retention || retention.available === false) return "暂无可检索的审计事件记录（保留范围不可用）";
  const oldest = retention.oldestAtMs ? formatTime(retention.oldestAtMs) : "—";
  const newest = retention.newestAtMs ? formatTime(retention.newestAtMs) : "—";
  const counts = retention.archived
    ? `共 ${retention.events} 条（热区 ${retention.hot} · 已归档 ${retention.archived}${retention.capacity ? ` · 容量 ${retention.capacity}` : ""}）`
    : `共 ${retention.events} 条`;
  return `保留范围：最早 ${oldest} · 最新 ${newest} · ${counts}`;
}

function eventDetailCard(event, result, data) {
  const window = result.window || { fromMs: Number(state.route.from || 0), toMs: Number(state.route.to || t08Now()) };
  const back = location.hash || "#/events";
  const clearHref = routeHash("events", t08ViewOptions({ eventSeq: null }));
  const objectHref = t08ObjectHref(event.resourceType, event.resourceId, back);
  return h("section", { class: "card card-pad stack t08-event-detail", "data-testid": "event-detail" },
    h("div", { class: "row between" },
      h("div", { class: "row" }, backLink(clearHref, "event-detail-back", "返回事件列表"), outcomeBadge(event.outcome), h("span", { class: "mono small", "data-testid": "event-detail-seq", text: `#${event.seq}` })),
      h("a", { class: "btn ghost small", href: routeHash("events", t08ViewOptions({ eventSeq: null, resourceType: event.resourceType, resourceId: event.resourceId, page: 1 })), "data-testid": "event-detail-same-object", text: "查看同对象全部事件" })),
    h("h2", { class: "t08-detail-title", "data-testid": "event-detail-title", text: `${event.operation} · ${event.identity}` }),
    h("dl", { class: "t08-facts" },
      h("dt", { text: "时间" }), h("dd", { text: `${formatTime(event.timestampMs)}（${formatRelative(event.timestampMs)}）` }),
      h("dt", { text: "操作人" }), h("dd", { class: "mono", "data-testid": "event-detail-identity", text: event.identity }),
      h("dt", { text: "操作" }), h("dd", { class: "mono", "data-testid": "event-detail-operation", text: event.operation }),
      h("dt", { text: "结果" }), h("dd", { "data-testid": "event-detail-outcome", text: `${(T08_OUTCOMES.find(([key]) => key === event.outcome) || [event.outcome, event.outcome])[1]}${event.dryRun && event.outcome !== "dry_run" ? "（预检）" : ""}${event.detail ? ` · ${event.detail}` : ""}` }),
      h("dt", { text: "请求号" }), h("dd", { class: "mono", "data-testid": "event-detail-request", text: event.requestId || "未记录" }),
      h("dt", { text: "对象" }), h("dd", {}, h("span", { class: "mono", "data-testid": "event-detail-resource", text: `${event.resourceType || "—"}:${event.resourceId || "—"}` }),
        objectHref ? h("a", { class: "t08-inline-link", href: objectHref, "data-testid": "event-detail-object", text: "打开对象详情" }) : null),
      h("dt", { text: "序号 / 事件" }), h("dd", { class: "mono", text: `seq ${event.seq} · ${event.resourceType || "无对象"} · ${event.outcome}` })),
    h("div", { class: "row" },
      objectHref ? h("a", { class: "btn primary small", href: objectHref, "data-testid": "event-detail-open-object", text: "打开对象详情" }) : null,
      h("a", { class: "btn small", href: routeHash("events", { from: String(window.fromMs), to: String(window.toMs), resourceType: event.resourceType, resourceId: event.resourceId, back }), "data-testid": "event-detail-related", text: "按同对象与时间范围检索" }),
      h("button", { type: "button", class: "btn ghost small", "data-testid": "event-detail-clear", onClick: () => navigateT08({ eventSeq: null }) }, "清除事件详情")),
    data ? null : h("p", { class: "small muted", text: "该事件通过单条读取加载（不在当前分页结果中）。" }));
}

function renderEvents() {
  const data = state.eventsData;
  if (!data) {
    if (state.eventsError) {
      const error = state.eventsError;
      viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "events-error" },
        h("div", { class: "row" }, icon("list", 22), h("h1", { text: error.code === "permission_denied" ? "当前身份无权读取审计事件" : "事件检索暂时不可用" })),
        errorNotice(error, {
          title: error.code === "permission_denied" ? "无权读取审计事件" : "读取审计事件失败",
          testId: "events-error-notice", object: "管理审计事件",
          impact: error.code === "permission_denied" ? "设计者、运维与受限只读身份不能检索审计事件；服务端按同一身份拒绝，页面不泄露事件内容。" : "当前无法展示事件检索结果；不影响作业提交、调度与同步。",
          next: error.code === "permission_denied" ? `当前身份：${state.boot?.caller?.identity || "未知"}（${roleNames[state.boot?.caller?.role] || "未知"}）；可返回工作台查看当前身份可读的告警与节点。` : "确认 Coordinator 可用后重试，或返回工作台。",
          retry: error.code === "permission_denied" ? null : async () => { await loadEventsRoute(routeGeneration); render(); },
        }),
        h("div", { class: "row" },
          h("a", { class: "btn", href: "#/home", "data-testid": "events-error-home", text: "返回工作台" }),
          error.code === "permission_denied" ? h("a", { class: "btn ghost", href: "#/alerts", text: "查看告警与异常" }) : null)));
      return;
    }
    if (state.eventsSkeletonVisible) { viewEl.appendChild(renderEventsSkeleton()); return; }
    viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "events-loading" },
      h("div", { class: "row" }, icon("list", 22), h("h1", { text: "正在检索事件" })),
      h("p", { class: "muted", text: "读取管理审计流并应用筛选…" })));
    return;
  }
  const result = data.result || {};
  const window = result.window || { fromMs: Number(state.route.from || 0), toMs: Number(state.route.to || t08Now()) };
  const from = String(window.fromMs); const to = String(window.toMs);
  const back = location.hash || "#/events";
  const items = result.items || [];
  const retention = result.retention || {};
  const refresh = h("button", {
    type: "button", class: "btn small", "data-testid": "events-refresh", disabled: state.eventsLoading,
    onClick: async () => { await loadEventsRoute(routeGeneration); rerenderPreservingView(); },
  }, icon("refresh", 14), state.eventsLoading ? "检索中…" : "刷新");
  const parts = [pageHead("事件检索", "按操作人、对象、结果、操作、请求号与时间范围检索管理审计事件；按最新优先分页，并显示当前可检索的保留范围。", [
    refresh,
    h("a", { class: "btn small", href: routeHash("alerts", { from, to, back }), "data-testid": "events-open-alerts" }, icon("warning", 14), "告警与异常"),
    h("a", { class: "btn ghost small", href: routeHash("home", { from, to, back }), "data-testid": "events-open-home" }, icon("activity", 14), "工作台"),
  ], "events-head")];
  if (state.eventsError) parts.push(notice("warn", "刷新失败，保留上一次检索结果", state.eventsError.message || state.eventsError.code || "", { testId: "events-refresh-error" }));
  const retentionCard = h("div", { class: "card card-pad t08-retention", "data-testid": "events-retention" },
    h("div", { class: "row between" },
      h("div", { class: "row" }, icon("clock", 16), h("strong", { text: "可检索保留范围" }), retention.available === false ? h("span", { class: "badge muted", text: "暂无事件" }) : h("span", { class: "badge ok", text: "可检索" })),
      h("span", { class: "small muted", "data-testid": "events-retention-text", text: retentionText(retention) })),
    retention.warning ? h("p", { class: "small warn-text", text: "审计容量接近上限或热区超出策略，旧事件会归档/受容量策略约束；请按 T17/T38 治理。" }) : null,
    h("p", { class: "small muted", text: retention.note || "保留范围按当前可检索审计记录计算。" }),
    state.route.from && state.route.from !== "0" && retention.oldestAtMs && Number(state.route.from) < retention.oldestAtMs
      ? h("p", { class: "small warn-text", "data-testid": "events-retention-warning", text: `所选起始时间早于可检索的最早事件（${formatTime(retention.oldestAtMs)}）；更早记录不在当前保留范围。` })
      : null);
  const form = h("form", {
    class: "card card-pad t08-filter-form", "data-testid": "events-filters",
    onSubmit: (event) => {
      event.preventDefault();
      const values = new FormData(event.currentTarget);
      const value = (key) => String(values.get(key) || "").trim();
      const orNull = (key) => { const text = value(key); return text ? text : null; };
      const pick = (key) => { const text = value(key); return text && text !== "all" ? text : null; };
      navigateT08({
        identity: orNull("identity"), operation: orNull("operation"), outcome: pick("outcome"),
        resourceType: pick("resourceType"), resourceId: orNull("resourceId"), requestId: orNull("requestId"),
        page: 1, eventSeq: null,
      });
    },
  },
    h("label", { class: "t08-field" }, h("span", { text: "操作人" }), h("input", { type: "text", name: "identity", value: state.route.identity || "", maxlength: "128", placeholder: "如 admin", "data-testid": "events-filter-identity" })),
    h("label", { class: "t08-field" }, h("span", { text: "操作" }), h("input", { type: "text", name: "operation", value: state.route.operation || "", maxlength: "128", placeholder: "如 nodes.drain", "data-testid": "events-filter-operation" })),
    h("label", { class: "t08-field" }, h("span", { text: "结果" }), t08Select("outcome", [["all", "全部结果"], ...T08_OUTCOMES], state.route.outcome || "all", "events-filter-outcome")),
    h("label", { class: "t08-field" }, h("span", { text: "对象类型" }), t08Select("resourceType", [["all", "全部对象"], ...T08_RESOURCE_TYPES.map((type) => [type, type])], state.route.resourceType || "all", "events-filter-resource-type")),
    h("label", { class: "t08-field" }, h("span", { text: "对象 ID" }), h("input", { type: "text", name: "resourceId", value: state.route.resourceId || "", maxlength: "128", placeholder: "如 worker-a", "data-testid": "events-filter-resource-id" })),
    h("label", { class: "t08-field" }, h("span", { text: "请求号" }), h("input", { type: "text", name: "requestId", value: state.route.requestId || "", maxlength: "128", placeholder: "如 t08-drain-1", "data-testid": "events-filter-request-id" })),
    h("div", { class: "t08-filter-actions row" },
      h("button", { type: "submit", class: "btn primary small", "data-testid": "events-filter-apply" }, icon("search", 14), "检索"),
      h("button", { type: "button", class: "btn small", "data-testid": "events-filter-reset", onClick: () => navigateT08({ identity: null, operation: null, outcome: null, resourceType: null, resourceId: null, requestId: null, page: 1, eventSeq: null }) }, "清除筛选")));
  const custom = h("form", {
    class: "card card-pad row t08-custom-range", "data-testid": "events-custom-range",
    onSubmit: (event) => {
      event.preventDefault();
      const values = new FormData(event.currentTarget);
      const fromValue = String(values.get("from") || "");
      const toValue = String(values.get("to") || "");
      const fromMs = fromValue ? new Date(fromValue).getTime() : null;
      const toMs = toValue ? new Date(toValue).getTime() : null;
      if ((fromMs !== null && !Number.isFinite(fromMs)) || (toMs !== null && !Number.isFinite(toMs)) || (fromMs !== null && toMs !== null && fromMs > toMs)) {
        setToast("时间范围无效：请确保起始时间不晚于结束时间", "warn");
        return;
      }
      navigateT08({ from: fromMs === null ? null : String(Math.max(0, Math.floor(fromMs))), to: toMs === null ? null : String(Math.max(0, Math.floor(toMs))), page: 1, eventSeq: null });
    },
  },
    h("label", { class: "t08-field" }, h("span", { text: "自定义起始时间" }), h("input", { type: "datetime-local", name: "from", value: datetimeLocalValue(state.route.from), "data-testid": "events-custom-from" })),
    h("label", { class: "t08-field" }, h("span", { text: "自定义结束时间" }), h("input", { type: "datetime-local", name: "to", value: datetimeLocalValue(state.route.to), "data-testid": "events-custom-to" })),
    h("div", { class: "t08-filter-actions row" }, h("button", { type: "submit", class: "btn small", "data-testid": "events-custom-apply" }, icon("clock", 14), "应用自定义时间范围")));
  parts.push(h("div", { class: "t08-toolbar row between" },
    t08RangeControl("events"),
    h("div", { class: "row" },
      h("span", { class: "small muted", "data-testid": "events-count", text: result.total !== null && result.total !== undefined ? `匹配 ${result.total} 条 · 第 ${result.page ?? 1} 页 · 扫描 ${result.scanned ?? 0} 条` : `匹配总数因扫描上限未计算 · 第 ${result.page ?? 1} 页 · 已扫描 ${result.scanned ?? 0} 条${result.scanLimited ? "（达到上限）" : ""}` }),
      state.route.eventSeq ? h("span", { class: "badge accent", "data-testid": "events-detail-open-tag", text: `详情 #${state.route.eventSeq}` }) : null)));
  parts.push(retentionCard, custom, form);
  if (state.route.eventSeq) {
    if (data.detail) parts.push(eventDetailCard(data.detail, result, items.some((item) => String(item.seq) === String(state.route.eventSeq))));
    else if (data.detailError) parts.push(h("section", { class: "card card-pad stack", "data-testid": "event-detail-error" },
      h("div", { class: "row" }, backLink(routeHash("events", t08ViewOptions({ eventSeq: null })), "event-detail-back", "返回事件列表")),
      errorNotice(data.detailError, { title: "读取事件详情失败", testId: "event-detail-error-notice", object: `事件 #${state.route.eventSeq}`, impact: "仅影响事件详情；列表与其它筛选结果未受影响。", next: data.detailError?.code === "resource_not_found" ? "该事件序号不存在或已不在保留范围；返回列表按筛选条件检索。" : "确认 Coordinator 可用后重试或清除事件详情。", retry: async () => { await loadEventsRoute(routeGeneration); rerenderPreservingView(); } })));
    else parts.push(h("section", { class: "card card-pad stack", "data-testid": "event-detail-missing" },
      notice("warn", "未找到该事件", `事件 #${state.route.eventSeq} 不在当前保留范围或不存在；可返回事件列表继续检索。`, { testId: "event-detail-missing-notice", action: h("button", { type: "button", class: "btn small", "data-testid": "event-detail-missing-clear", onClick: () => navigateT08({ eventSeq: null }) }, "清除事件详情") })));
  }
  if (!items.length) {
    parts.push(h("section", { class: "card card-pad stack t08-empty-card", "data-testid": "events-empty" },
      icon("search", 26), h("h2", { text: "当前条件下没有匹配的审计事件" }),
      h("p", { class: "muted", text: "可清除筛选或扩大时间范围；审计保留范围见上方卡片。" }),
      h("div", { class: "row" }, h("button", { type: "button", class: "btn small", "data-testid": "events-empty-reset", onClick: () => navigateT08({ identity: null, operation: null, outcome: null, resourceType: null, resourceId: null, requestId: null, page: 1, eventSeq: null }) }, "清除筛选"), h("a", { class: "btn ghost small", href: routeHash("events", { from: "0", to: String(t08Now()), back }), "data-testid": "events-empty-all-time", text: "查看全部时间" }))));
  } else {
    parts.push(h("div", { class: "card t08-events-card" },
      h("div", { class: "data-table-wrap" },
        h("table", { class: "data-table t08-events-table", "data-testid": "events-table" },
          h("thead", {}, h("tr", {}, ...["时间", "序号", "操作人", "操作", "结果", "对象", "请求号", ""].map((label) => h("th", { text: label })))),
          h("tbody", {}, ...items.map((event) => {
            const detailHref = routeHash("events", t08ViewOptions({ eventSeq: event.seq, page: state.route.page || 1 }));
            const detailActive = String(state.route.eventSeq || "") === String(event.seq);
            const objectHref = t08ObjectHref(event.resourceType, event.resourceId, location.hash || "#/events");
            return h("tr", { class: detailActive ? "t08-event-active" : "", "data-testid": `event-row-${event.seq}` },
              h("td", { class: "small mono", text: formatTime(event.timestampMs) }),
              h("td", { class: "small mono", text: `#${event.seq}` }),
              h("td", { class: "small mono", text: event.identity }),
              h("td", { class: "small mono", text: event.operation }),
              h("td", {}, outcomeBadge(event.outcome), event.dryRun && event.outcome !== "dry_run" ? h("span", { class: "badge muted", text: "预检" }) : null),
              h("td", { class: "small mono" }, event.resourceType
                ? (objectHref
                  ? h("a", { href: objectHref, "data-testid": `event-object-${event.seq}`, text: `${event.resourceType}:${event.resourceId ?? "—"}` })
                  : `${event.resourceType}:${event.resourceId ?? "—"}`)
                : "—"),
              h("td", { class: "small mono", text: event.requestId || "—" }),
              h("td", {}, h("a", { class: "btn ghost small", href: detailHref, "data-testid": `event-open-${event.seq}`, text: detailActive ? "查看中" : "详情" })));
          }))))));
    if (result.total !== null && result.total !== undefined) {
      const eventPager = pager({ page: result.page || 1, total: result.total || 0, pageSize: result.pageSize || T08_PAGE_SIZE, label: "事件分页", onPage: (page) => navigateT08({ page, eventSeq: null }) });
      if (eventPager) parts.push(eventPager);
    } else {
      parts.push(h("div", { class: "row between" },
        h("button", { type: "button", class: "btn small", "data-testid": "events-prev", disabled: (result.page || 1) <= 1, onClick: () => navigateT08({ page: (result.page || 1) - 1, eventSeq: null }) }, "上一页"),
        h("span", { class: "small muted", text: `第 ${result.page ?? 1} 页${result.hasMore ? " · 还有更多" : ""}` }),
        h("button", { type: "button", class: "btn small", "data-testid": "events-next", disabled: !result.hasMore, onClick: () => navigateT08({ page: (result.page || 1) + 1, eventSeq: null }) }, "下一页")));
    }
  }
  parts.push(h("p", { class: "small muted t08-note", "data-testid": "events-note", text: result.note || "按 seq 倒序分页；共享存储最多回溯扫描 20000 条。" }));
  viewEl.append(...parts);
}

function datetimeLocalValue(value) {
  if (value === null || value === undefined || value === "") return "";
  const date = new Date(Number(value));
  if (!Number.isFinite(date.getTime())) return "";
  const pad = (number) => String(number).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

/* ------------------------- Job detail & run list ------------------------- */

const JOB_PAGE_SIZE = 20;
const JOB_POLL_MS = 1600;
const PIN_STORAGE_KEY = "flowra-studio-pins";
const JOB_STATUS_FILTERS = [
  ["all", "全部状态"], ["active", "进行中"], ["pending", "等待调度"], ["running", "运行中"],
  ["failed", "失败"], ["cancelled", "已取消"], ["completed", "已完成"], ["terminal", "已结束"],
];

function jobStateLabel(stateName) {
  return (NODE_JOB_STATES[stateName] || [stateName || "未知"])[0];
}

function jobStateBadge(stateName, attrs = {}) {
  const [label, tone] = NODE_JOB_STATES[stateName] || [stateName || "未知", "muted"];
  return h("span", { class: `badge ${tone}`, ...attrs, text: label });
}

function jobTerminal(stateName) {
  return ["Completed", "Failed", "Cancelled"].includes(stateName);
}

function jobTime(value) {
  return value === null || value === undefined || value === "" ? "暂无数据" : formatTime(Number(value));
}

function jobDuration(value) {
  return value === null || value === undefined ? "暂无数据" : formatDuration(Number(value));
}

function jobCount(value) {
  return value === null || value === undefined ? "暂无数据" : String(value);
}

function jobListQuery(page = 1) {
  const filters = state.jobFilters || {};
  const params = new URLSearchParams();
  params.set("page", String(page));
  params.set("limit", String(JOB_PAGE_SIZE));
  if (filters.status && filters.status !== "all") params.set("status", filters.status);
  if (filters.sync) params.set("sync", filters.sync);
  if (filters.worker && filters.worker.trim()) params.set("worker", filters.worker.trim());
  if (filters.from) params.set("from", String(filters.from));
  if (filters.to) params.set("to", String(filters.to));
  if (filters.q && filters.q.trim()) params.set("q", filters.q.trim());
  return params.toString();
}

function jobFilterCount() {
  const f = state.jobFilters || {};
  return [f.status && f.status !== "all", Boolean(f.sync), Boolean(f.worker && f.worker.trim()), Boolean(f.from), Boolean(f.to), Boolean(f.q && f.q.trim())]
    .filter(Boolean).length;
}

function jobListUrl(page = 1) {
  const f = state.jobFilters || {};
  return routeHash("job", {
    status: f.status && f.status !== "all" ? f.status : null,
    q: f.q && f.q.trim() ? f.q.trim() : "",
    page,
    syncFilter: f.sync || null,
    workerFilter: f.worker && f.worker.trim() ? f.worker.trim() : null,
    from: f.from || null,
    to: f.to || null,
  });
}

function jobListReturnHref() {
  if (state.route.view === "job" && state.route.jobId === null && state.route.runId === null && state.route.back?.startsWith("#/job")) {
    return state.route.back;
  }
  return jobListUrl(state.jobsPage || 1);
}

function jobListUrlWithContext(page = 1) {
  const href = jobListUrl(page);
  if (state.route.view === "job" && !state.route.jobId && !state.route.runId && state.route.back?.startsWith("#/")) {
    const separator = href.includes("?") ? "&" : "?";
    return `${href}${separator}back=${encodeURIComponent(state.route.back)}`;
  }
  return href;
}

function jobDetailHref(jobId, { back = null } = {}) {
  return routeHash("job", { jobId, back: back || jobListReturnHref() });
}

function jobSyncHref(syncId, { back = null } = {}) {
  return routeHash("sync", { syncId, back });
}

function toLocalDateTime(ms) {
  if (!ms) return "";
  const date = new Date(Number(ms));
  if (Number.isNaN(date.getTime())) return "";
  const pad = (value) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function fromLocalDateTime(value) {
  if (!value) return null;
  const ms = new Date(value).getTime();
  return Number.isFinite(ms) && ms >= 0 ? String(Math.trunc(ms)) : null;
}

function loadPins() {
  try {
    const parsed = JSON.parse(localStorage.getItem(PIN_STORAGE_KEY) || "[]");
    state.pins = Array.isArray(parsed)
      ? parsed.filter((item) => item && typeof item === "object"
        && ["job", "sync"].includes(item.kind)
        && typeof item.id === "string" && typeof item.identity === "string"
        && typeof item.href === "string" && item.href.startsWith("#/"))
        .slice(0, 40)
      : [];
  } catch {
    state.pins = [];
  }
}

function persistPins() {
  try {
    localStorage.setItem(PIN_STORAGE_KEY, JSON.stringify(state.pins.slice(0, 40)));
  } catch { /* storage unavailable: pins stay for this page only */ }
}

function pinIdentity() {
  return state.boot?.caller?.identity || "unknown";
}

function visiblePins() {
  const identity = pinIdentity();
  return state.pins
    .filter((pin) => pin.identity === identity)
    .sort((left, right) => (right.atMs || 0) - (left.atMs || 0));
}

function isPinned(kind, id) {
  const identity = pinIdentity();
  return state.pins.some((pin) => pin.identity === identity && pin.kind === kind && pin.id === id);
}

function togglePin(entry) {
  const identity = pinIdentity();
  const index = state.pins.findIndex((pin) => pin.identity === identity && pin.kind === entry.kind && pin.id === entry.id);
  if (index >= 0) {
    state.pins.splice(index, 1);
    persistPins();
    return false;
  }
  state.pins = [
    { identity, kind: entry.kind, id: entry.id, jobId: entry.jobId || null, label: entry.label, href: entry.href, atMs: Date.now() },
    ...state.pins.filter((pin) => !(pin.identity === identity && pin.kind === entry.kind && pin.id === entry.id)),
  ].slice(0, 40);
  persistPins();
  return true;
}

function jobPinEntry(job) {
  const trace = job?.trace || {};
  const table = trace.sync?.table;
  return {
    kind: "job",
    id: job.job_id,
    jobId: job.job_id,
    label: `作业 ${job.job_id}${table ? ` · ${table}` : ""}`,
    href: routeHash("job", { jobId: job.job_id }),
  };
}

function syncPinEntry(sync) {
  return {
    kind: "sync",
    id: sync.id,
    label: sync.name || sync.id,
    href: routeHash("sync", { syncId: sync.id }),
  };
}

function pinToggleButton(entry, { testId = "job-pin", small = false } = {}) {
  const pinned = isPinned(entry.kind, entry.id);
  return h("button", {
    class: `btn${small ? " small" : ""} ${pinned ? "outlined" : ""}`.trim(),
    type: "button",
    "data-testid": testId,
    "aria-pressed": String(pinned),
    title: pinned ? "取消固定这组深链" : "在当前浏览器固定这组深链",
    onClick: (event) => {
      event.preventDefault();
      event.stopPropagation();
      const nowPinned = togglePin(entry);
      setToast(nowPinned ? "已固定深链（保存在当前浏览器）" : "已取消固定", nowPinned ? "ok" : "");
      renderJobPreservingFocus();
    },
  }, icon("pin", 14), pinned ? "取消固定" : "固定深链");
}

function pinsBar({ testId = "job-pins" } = {}) {
  const pins = visiblePins();
  if (!pins.length) return null;
  return h("div", { class: "job-pins", "data-testid": testId },
    h("span", { class: "job-pins-label" }, icon("pin", 14), "固定深链"),
    h("div", { class: "job-pins-list" },
      ...pins.map((pin) => h("span", { class: "job-pin", "data-testid": `pinned-${pin.kind}-${pin.id}` },
        h("a", { href: pin.href, text: pin.label, title: "打开固定深链" }),
        h("button", {
          type: "button", class: "icon-button job-pin-remove", "aria-label": `取消固定 ${pin.label}`, title: "取消固定",
          onClick: () => {
            const index = state.pins.findIndex((item) => item.identity === pin.identity && item.kind === pin.kind && item.id === pin.id);
            if (index >= 0) { state.pins.splice(index, 1); persistPins(); }
            renderJobPreservingFocus();
          },
        }, icon("close", 12))))));
}

function stopJobPolling() {
  if (state.jobPollTimer) { clearTimeout(state.jobPollTimer); state.jobPollTimer = null; }
}

function jobSignature(job) {
  return JSON.stringify(job || {}, (key, value) => {
    if (key === "generatedAtMs" || key === "waitedMs" || key === "operationsScanned" || key === "operationsTruncated") return undefined;
    return value;
  });
}

function renderJobPreservingFocus() {
  if (state.route.view !== "job") return;
  const active = document.activeElement;
  const id = active?.id || null;
  const testid = active?.dataset?.testid || null;
  const selectionStart = typeof active?.selectionStart === "number" ? active.selectionStart : null;
  const selectionEnd = typeof active?.selectionEnd === "number" ? active.selectionEnd : null;
  const scrollY = window.scrollY;
  render();
  const target = (id && document.getElementById(id)) || (testid && viewEl.querySelector(`[data-testid="${CSS.escape(testid)}"]`));
  if (target) {
    target.focus({ preventScroll: true });
    if (selectionStart != null && typeof target.setSelectionRange === "function") target.setSelectionRange(selectionStart, selectionEnd ?? selectionStart);
  }
  window.scrollTo(0, scrollY);
}

async function loadJobSyncOptions() {
  if (state.jobsSyncOptions) return;
  try {
    const { result } = await api.syncs();
    state.jobsSyncOptions = (result.items || []).map((item) => ({ id: item.id, name: item.name || item.id, group: Boolean(item.group), tables: item.group?.total || 0 }));
    state.jobsSyncsError = null;
  } catch (error) {
    state.jobsSyncOptions = [];
    state.jobsSyncsError = error;
  }
}

async function loadJobsRoute(generation = routeGeneration) {
  const token = ++state.jobsLoadToken;
  if (state.jobsSkeletonTimer) { clearTimeout(state.jobsSkeletonTimer); state.jobsSkeletonTimer = null; }
  state.jobsLoading = true;
  state.jobsError = null;
  state.jobsSkeletonVisible = false;
  state.jobsSkeletonTimer = setTimeout(() => {
    state.jobsSkeletonTimer = null;
    if (token !== state.jobsLoadToken || state.expired || state.route.view !== "job" || state.route.jobId || state.route.runId) return;
    if (!state.jobsLoading) return;
    state.jobsSkeletonVisible = true;
    render();
  }, SKELETON_DELAY_MS);
  const query = jobListQuery(state.jobsPage || 1);
  try {
    const [, jobsResponse] = await Promise.all([loadJobSyncOptions(), api.jobs(query)]);
    if (token !== state.jobsLoadToken || generation !== routeGeneration || state.route.view !== "job") return;
    const result = jobsResponse.result || {};
    state.jobs = result.items || [];
    state.jobsTotal = Number(result.total ?? state.jobs.length);
    state.jobsPage = Number(result.page ?? state.jobsPage ?? 1);
    state.jobsScanLimited = Boolean(result.scanLimited);
    state.jobsSnapshotAtMs = result.snapshotAtMs || null;
    state.jobsLoaded = true;
    state.jobsError = null;
  } catch (error) {
    if (token !== state.jobsLoadToken || generation !== routeGeneration || state.route.view !== "job") return;
    if (state.expired) return;
    state.jobsError = error;
    state.jobs = [];
    state.jobsTotal = 0;
    state.jobsLoaded = false;
  } finally {
    if (token === state.jobsLoadToken) {
      state.jobsLoading = false;
      state.jobsSkeletonVisible = false;
      if (state.jobsSkeletonTimer) { clearTimeout(state.jobsSkeletonTimer); state.jobsSkeletonTimer = null; }
    }
  }
}

async function loadJobRoute(generation = routeGeneration) {
  const key = state.route.jobId || state.route.runId;
  if (!key) return;
  if (!/^[A-Za-z0-9_.:/-]{1,160}$/.test(key)) {
    state.jobId = key;
    state.job = null;
    state.jobError = new ApiError({ code: "invalid_job_id", kind: "invalid", message: "作业或运行 ID 格式无效。" });
    state.jobLoading = false;
    state.jobSkeletonVisible = false;
    return;
  }
  const same = state.job && state.jobId === key && !state.jobError;
  if (!same) {
    state.jobId = key;
    state.job = null;
    state.jobError = null;
    state.jobPollError = null;
    state.jobRenderedSignature = null;
    state.jobAction = null;
    state.jobActionUnknown = null;
    state.jobActionError = null;
    state.jobLoading = true;
    const token = ++state.jobLoadToken;
    if (state.jobSkeletonTimer) { clearTimeout(state.jobSkeletonTimer); state.jobSkeletonTimer = null; }
    state.jobSkeletonVisible = false;
    state.jobSkeletonTimer = setTimeout(() => {
      state.jobSkeletonTimer = null;
      if (token === state.jobLoadToken && state.jobLoading && !state.job && state.route.view === "job" && (state.route.jobId || state.route.runId) === key) {
        state.jobSkeletonVisible = true;
        render();
      }
    }, SKELETON_DELAY_MS);
    try {
      const { result } = await api.job(key);
      if (token !== state.jobLoadToken || generation !== routeGeneration || state.route.view !== "job") return;
      state.job = result.resource || result;
      state.jobError = null;
      state.jobPollError = null;
      state.jobRenderedSignature = null;
    } catch (error) {
      if (state.expired) return;
      if (token !== state.jobLoadToken || generation !== routeGeneration || state.route.view !== "job") return;
      state.jobError = error;
      state.job = null;
    } finally {
      if (token === state.jobLoadToken) {
        state.jobLoading = false;
        state.jobSkeletonVisible = false;
        if (state.jobSkeletonTimer) { clearTimeout(state.jobSkeletonTimer); state.jobSkeletonTimer = null; }
      }
    }
    return;
  }
  state.jobLoading = false;
  state.jobSkeletonVisible = false;
}

async function reloadJobState(key = null) {
  const target = key || state.job?.job_id || state.route.jobId || state.route.runId;
  if (!target) return;
  const { result } = await api.job(target);
  state.job = result.resource || result;
  state.jobError = null;
  state.jobPollError = null;
  state.jobId = target;
  state.jobRenderedSignature = null;
}

function updateJobPollErrorDom() {
  const slot = document.getElementById("job-poll-slot");
  if (!slot) return;
  slot.replaceChildren();
  if (!state.jobPollError) return;
  slot.appendChild(errorNotice(state.jobPollError, {
    title: "作业状态自动刷新失败",
    testId: "job-poll-error",
    object: `作业 ${state.job?.job_id || state.route.jobId || "—"}`,
    impact: "页面继续显示上次读取的状态；不会自动执行任何写操作，也不会回退筛选或定位。",
    next: "确认会话与 Coordinator 可用后重试；若刚提交过操作，请以“核对当前状态”的结果为准。",
    retry: () => { pollJobLive(); },
  }));
}

async function pollJobLive() {
  const key = state.route.jobId || state.route.runId;
  if (state.route.view !== "job" || !key || state.expired || state.bootError) return;
  if (state.jobAction) return;
  const generation = routeGeneration;
  try {
    const { result } = await api.job(key);
    if (generation !== routeGeneration || state.route.view !== "job" || (state.route.jobId || state.route.runId) !== key) return;
    const job = result.resource || result;
    state.job = job;
    state.jobPollError = null;
    if (jobSignature(job) !== state.jobRenderedSignature) {
      renderJobPreservingFocus();
    } else {
      updateJobPollErrorDom();
    }
  } catch (error) {
    if (generation !== routeGeneration || state.route.view !== "job" || state.expired) return;
    state.jobPollError = error;
    updateJobPollErrorDom();
  }
}

function scheduleJobPoll() {
  stopJobPolling();
  if (state.route.view !== "job" || !(state.route.jobId || state.route.runId) || state.expired || !state.job) return;
  state.jobPollTimer = setTimeout(async () => {
    state.jobPollTimer = null;
    await pollJobLive();
    if (state.route.view === "job" && (state.route.jobId || state.route.runId) && !state.expired && state.job) scheduleJobPoll();
  }, JOB_POLL_MS);
}

function jobSyncLabel(job) {
  const sync = job?.trace?.sync;
  if (!sync) return null;
  return sync.name || sync.id;
}

function jobBackInfo(job) {
  const back = state.route.back;
  if (back && back.startsWith("#/")) {
    if (back.startsWith("#/alerts")) return { href: back, label: "返回告警详情" };
    if (back.startsWith("#/events")) return { href: back, label: "返回事件检索" };
    if (back.startsWith("#/home")) return { href: back, label: "返回运维工作台" };
    if (back.startsWith("#/sync")) return { href: back, label: "返回同步任务" };
    if (back.startsWith("#/node")) return { href: back, label: "返回 Worker" };
    if (back.startsWith("#/job")) return { href: back, label: "返回运行记录" };
    if (back.startsWith("#/connection")) return { href: back, label: "返回数据连接" };
    return { href: back, label: "返回上一页" };
  }
  const syncId = job?.trace?.syncId || job?.trace?.sync?.id;
  if (syncId) return { href: routeHash("sync", { syncId }), label: "返回同步任务" };
  return { href: "#/job", label: "返回运行记录" };
}

function jobAttemptLabel(attempt) {
  if (!attempt) return "—";
  const parts = [];
  if (attempt.generation) parts.push(`代次 ${attempt.generation}`);
  if (attempt.attempt) parts.push(`尝试 ${attempt.attempt}`);
  if (attempt.step) parts.push(attempt.stepLabel || attempt.step);
  return parts.length ? parts.join(" · ") : "非同步作业";
}

function jobPluginLabel(plugin) {
  if (!plugin || !plugin.id) return "无插件";
  return `${plugin.id}@${plugin.version || "—"}`;
}

function jobWorkersText(job, trace = job?.trace) {
  const actual = trace?.topology?.actual;
  const current = actual?.workers || [];
  if (current.length) return current.join("、");
  const previous = actual?.previousWorkers || [];
  if (previous.length) return `曾于 ${previous.join("、")}`;
  return jobTerminal(job?.state) ? "未记录分配" : "尚未分配";
}

function jobPlacementText(placement) {
  if (!placement || typeof placement !== "object") return "暂无数据";
  const mode = placement.mode || "auto";
  const label = { auto: "自动选择", preferred: "优先指定", required: "严格指定" }[mode] || mode;
  const workers = Array.isArray(placement.workerIds) && placement.workerIds.length ? ` · ${placement.workerIds.join("、")}` : "";
  const labels = placement.labels && Object.keys(placement.labels).length
    ? ` · 标签 ${Object.entries(placement.labels).map(([key, value]) => `${key}=${value}`).join("、")}`
    : "";
  return `${label}${workers}${labels}`;
}

function jobPerUnitText(perUnit) {
  if (!perUnit || typeof perUnit !== "object") return "暂无数据";
  return `${perUnit.slots ?? "—"} 槽 · ${perUnit.cpuMillis ?? "—"} mCPU · ${perUnit.memoryMiB ?? "—"} MiB`;
}

function jobAssignmentText(binding) {
  const stages = { Requested: "已请求", Reserved: "已预留", Running: "运行中" };
  return `单元 ${binding.unit ?? "—"} · ${binding.worker || "—"} · ${stages[binding.stage] || binding.stage || "—"}${binding.session ? ` · 会话 ${shortId(binding.session, 10)}` : ""}${binding.fallback ? ` · 备用 ${binding.fallback}` : ""}`;
}

function jobActionTarget(action) {
  if (action.id === "cancel_job") return null;
  return action.targetSyncId || state.job?.trace?.sync?.id || null;
}

function jobActionAvailable(action) {
  if (!action) return { ok: false, reason: "未知操作。" };
  if (state.job?.trace?.attempt?.readOnly) return { ok: false, reason: "旧代次/旧尝试只读；请在当前同步任务或最新尝试上操作。" };
  if (!action.allowed) return { ok: false, reason: action.reason || "当前状态不满足前提。" };
  if (!permitted(action.requires)) return { ok: false, reason: `当前身份没有 ${action.requires} 权限。` };
  if (action.id === "cancel_job" && !state.job?.run_id) return { ok: false, reason: "该作业没有运行 ID，无法按运行取消。" };
  return { ok: true, reason: "" };
}

function jobActionButton(action, { primary = false, small = false, testId = null } = {}) {
  const availability = jobActionAvailable(action);
  const busy = Boolean(state.jobAction);
  return h("button", {
    class: `btn${primary ? " primary" : ""}${small ? " small" : ""} ${action.id === "stop" ? "outlined" : ""}`.trim(),
    type: "button",
    "data-testid": testId || `job-action-${action.id}`,
    disabled: busy || !availability.ok,
    title: availability.reason || action.effect,
    onClick: () => runJobAction(action),
  }, icon(actionIcon(action.id), 15), busy && state.jobAction?.id === action.id ? "处理中…" : action.label);
}

function actionIcon(id) {
  return { pause: "pause", resume: "play", stop: "wrench", cancel_job: "close" }[id] || "play";
}

function jobActionCard(action) {
  const availability = jobActionAvailable(action);
  return h("div", { class: `job-action-card${availability.ok ? "" : " unavailable"}`, "data-testid": `job-action-card-${action.id}` },
    h("div", { class: "job-action-head" },
      h("div", { class: "row" }, icon(actionIcon(action.id), 16), h("strong", { text: action.label })),
      state.jobAction?.id === action.id
        ? h("span", { class: "badge info", text: state.jobAction.phase === "confirming" ? "等待确认" : "提交中" })
        : availability.ok ? h("span", { class: "badge ok", text: "可执行" }) : h("span", { class: "badge muted", text: "不可用" })),
    h("dl", { class: "job-action-facts" },
      h("dt", { text: "前提" }), h("dd", { text: action.precondition || "—" }),
      h("dt", { text: "影响" }), h("dd", { text: action.effect || "—" }),
      !availability.ok ? [h("dt", { text: "当前不可用" }), h("dd", { class: "job-action-reason", text: availability.reason })] : null),
    h("div", { class: "job-action-foot" },
      h("span", { class: "small muted", text: `权限 ${action.requires} · ${action.confirmation === "confirm_token" ? "先预览范围再确认令牌" : "确认后提交"}` }),
      jobActionButton(action, { small: true, primary: action.id === "resume" })));
}

function jobFailureRecoveryAction() {
  const trace = state.job?.trace || {};
  const recovery = trace.failure?.recovery;
  if (!["retry", "resume"].includes(recovery)) return null;
  const resume = (trace.actions || []).find((action) => action.id === "resume");
  return resume || null;
}

function jobActionDialog(action) {
  const job = state.job || {};
  const trace = job.trace || {};
  return openModal({
    title: `确认${action.label}？`,
    testId: "job-action-dialog",
    trigger: document.activeElement,
    body: h("div", { class: "stack job-confirm" },
      h("dl", { class: "kv job-confirm-facts" },
        h("dt", { text: "对象" }), h("dd", { class: "mono", text: `${action.targetSyncId || job.job_id}${trace.sync?.table ? ` · 表 ${trace.sync.table}` : ""}` }),
        h("dt", { text: "前提" }), h("dd", { text: action.precondition }),
        h("dt", { text: "影响" }), h("dd", { text: action.effect })),
      notice("warn", "重复提交与结果未知", action.id === "stop"
        ? "确认后还会先读取排空范围与一次性确认令牌；只有确认后的请求才会真正停止任务。重复点击会被禁用，结果未知时请先核对状态。"
        : "确认后只发送一次请求；提交期间按钮禁用，同一个操作请求带有幂等键。若结果未知，页面会先重新读取当前状态，不会自动重发请求。", { testId: "job-action-dialog-note" })),
    actions: [
      { label: "取消", value: false, className: "btn ghost", testId: "job-action-cancel", initial: true },
      { label: `确认${action.label}`, value: true, className: "btn primary", testId: "job-action-confirm" },
    ],
  }).then((value) => value === true);
}

async function runJobAction(action) {
  if (!action || state.jobAction) return;
  const availability = jobActionAvailable(action);
  if (!availability.ok) {
    setToast(availability.reason || "当前不可执行该操作", "error");
    return;
  }
  if (action.id === "stop") {
    await performJobAction(action);
    return;
  }
  state.jobAction = { id: action.id, phase: "confirming", requestId: null };
  const confirmed = await jobActionDialog(action);
  state.jobAction = null;
  if (!confirmed) return;
  await performJobAction(action);
}

async function performJobAction(action, confirmation = null) {
  if (state.jobAction) return;
  const key = state.job?.job_id || state.route.jobId || state.route.runId;
  const requestId = syncRequestId(`job-${action.id}`);
  if (action.id === "stop" && !confirmation) {
    state.jobAction = { id: "stop", phase: "preview", requestId };
    state.jobActionError = null;
    state.jobActionUnknown = null;
    render();
    let preview;
    let token;
    let scopeDigest;
    let expiresAt = null;
    try {
      const response = await api.syncAction(action.targetSyncId, "stop", { dryRun: true, scopeDigest: action.scopeDigest });
      const result = response.result || {};
      preview = result.preview || result;
      token = result.confirmation?.token || result.token;
      expiresAt = result.confirmation?.expiresAtMs || null;
      scopeDigest = preview?.scopeDigest || action.scopeDigest;
    } catch (error) {
      state.jobAction = null;
      state.jobActionError = { id: "stop", code: error.code, message: error.message, path: error.path, status: error.status };
      try { await reloadJobState(key); } catch { /* keep last known */ }
      render();
      return;
    }
    state.jobAction = null;
    const ok = await openModal({
      title: "确认排空并停止？",
      testId: "job-stop-confirm-dialog",
      trigger: document.activeElement,
      body: h("div", { class: "stack" },
        notice("warn", "破坏性范围已冻结", "以下范围来自服务端 dry-run；确认后只提交一次。重复点击已禁用。", { testId: "job-stop-preview-note" }),
        h("dl", { class: "kv job-confirm-facts" },
          h("dt", { text: "任务范围" }), h("dd", { class: "mono", text: action.targetSyncId }),
          h("dt", { text: "受影响对象" }), h("dd", { text: (preview?.affected || []).map((item) => `${item.id}${item.table ? `（${item.table}）` : ""}`).join("、") || "—" }),
          h("dt", { text: "保留内容" }), h("dd", { text: (preview?.preserved || []).map((item) => ({ target: "目标数据", ledger: "目标账本", fence: "写入栅栏", checkpoints: "检查点", audit: "审计记录" }[item] || item)).join("、") || "—" }),
          h("dt", { text: "前提" }), h("dd", { text: action.precondition }),
          h("dt", { text: "影响" }), h("dd", { text: action.effect }),
          h("dt", { text: "确认令牌有效期" }), h("dd", { text: expiresAt ? formatTime(expiresAt) : "以服务端确认令牌为准" })),
        notice("info", "结果未知时", "确认后若未收到确定结果，页面会先重新读取任务与作业状态；不会自动重新提交，也不会重复使用一次性确认令牌。", { testId: "job-stop-unknown-note" })),
      actions: [
        { label: "取消", value: false, className: "btn ghost", testId: "job-stop-cancel", initial: true },
        { label: "确认排空并停止", value: true, className: "btn danger-solid", testId: "job-stop-confirm" },
      ],
    });
    if (!ok) return;
    confirmation = { token, scopeDigest };
  }
  state.jobAction = { id: action.id, phase: "submitting", requestId };
  state.jobActionError = null;
  state.jobActionUnknown = null;
  render();
  try {
    if (action.id === "cancel_job") {
      await api.cancelRun(state.job.run_id, requestId);
    } else if (action.id === "stop") {
      await api.syncAction(action.targetSyncId, "stop", { requestId, confirm: confirmation.token, scopeDigest: confirmation.scopeDigest });
    } else {
      await api.syncAction(action.targetSyncId, action.id, { requestId });
    }
    state.jobAction = null;
    try {
      await reloadJobState(key);
      state.jobRenderedSignature = null;
      setToast(`${action.label}请求已受理，已重新读取当前状态`, "ok");
    } catch (refreshError) {
      state.jobActionUnknown = {
        operation: action.id,
        requestId,
        message: "操作已提交，但重新读取当前状态失败；请先核对状态，不要盲目重复提交。",
        detail: refreshError.message || "状态读取失败",
      };
    }
  } catch (error) {
    state.jobAction = null;
    const unknown = !error.status || error.status >= 500 || error.kind === "unavailable";
    if (unknown) {
      state.jobActionUnknown = {
        operation: action.id,
        requestId,
        message: "提交后未收到确定结果。页面不会自动重发，正在先核对当前状态。",
        detail: error.message || "请求中断或超时",
      };
      await reconcileJobAfterUnknown();
      return;
    }
    state.jobActionError = { id: action.id, code: error.code || "request_failed", message: error.message || "", path: error.path, status: error.status };
    try { await reloadJobState(key); } catch { /* keep last known */ }
  }
  state.jobActionUnknown = null;
  state.jobRenderedSignature = null;
  renderJobPreservingFocus();
}

async function reconcileJobAfterUnknown() {
  const key = state.job?.job_id || state.route.jobId || state.route.runId;
  const unknown = state.jobActionUnknown;
  if (!key) return;
  render();
  try {
    await reloadJobState(key);
    state.jobAction = null;
    state.jobActionUnknown = null;
    state.jobRenderedSignature = null;
    setToast("已重新读取当前状态，未自动重发请求", "ok");
  } catch (error) {
    state.jobActionUnknown = {
      ...(unknown || {}),
      message: "结果仍未知，且重新读取当前状态失败；请继续核对状态，不要重复提交同一操作。",
      detail: error.message || "状态读取失败",
    };
  }
  render();
}

function renderJobActionNotices() {
  const nodes = [];
  if (state.jobActionUnknown) {
    nodes.push(notice("warn", "结果未知，已停止盲目重试", state.jobActionUnknown.message, {
      testId: "job-action-unknown",
      action: h("button", { class: "btn small", type: "button", "data-testid": "job-action-reconcile", onClick: () => reconcileJobAfterUnknown() }, icon("refresh", 14), "核对当前状态"),
    }));
  }
  if (state.jobActionError) {
    const error = state.jobActionError;
    nodes.push(errorNotice(error, {
      title: "操作被拒绝或未执行",
      testId: "job-action-error",
      object: `作业 ${state.job?.job_id || "—"}`,
      impact: "服务端返回了明确错误，页面已重新读取当前状态；不会自动重试。",
      next: "根据错误码修复前提后再操作；旧代次/旧尝试不能执行恢复。",
      retry: null,
    }));
  }
  if (state.jobAction?.phase === "submitting") {
    nodes.push(notice("info", "正在提交一次操作请求", `请求号 ${state.jobAction.requestId}；按钮已禁用，结果未知时先核对当前状态。`, { testId: "job-action-submitting" }));
  }
  return nodes;
}

function renderJobSkeleton() {
  const line = (width, small = false) => h("span", { class: `skeleton-block ${small ? "skeleton-line-sm" : "skeleton-line"} ${width}`, "aria-hidden": "true" });
  const panel = (widths, tall = false) => h("div", { class: `card card-pad job-skeleton-panel${tall ? " tall" : ""}`, "aria-hidden": "true" },
    h("div", { class: "skeleton-row row" }, h("span", { class: "skeleton-block skeleton-icon", "aria-hidden": "true" }), line("sk-w-30")),
    ...widths.map((width) => line(width, true)));
  return h("div", { class: "stack job-detail job-detail-skeleton", "data-testid": "job-detail-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载作业详情" }),
    h("div", { class: "job-skeleton-back", "aria-hidden": "true" }, line("sk-w-15", true)),
    h("div", { class: "detail-head job-detail-head", "aria-hidden": "true" },
      h("div", { class: "stack job-skeleton-title" },
        h("div", { class: "row" }, line("sk-w-40"), h("span", { class: "skeleton-block skeleton-chip", "aria-hidden": "true" })),
        line("sk-w-70", true)),
      h("div", { class: "row" }, h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }), h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }))),
    h("div", { class: "job-stat-strip", "data-testid": "job-skeleton-stats", "aria-hidden": "true" },
      ...Array.from({ length: 4 }, () => h("div", { class: "job-stat" }, line("sk-w-40", true), line("sk-w-70")))),
    h("div", { class: "job-grid" },
      panel(["sk-w-80", "sk-w-65", "sk-w-75"]),
      panel(["sk-w-70", "sk-w-85", "sk-w-55"], true),
      panel(["sk-w-60", "sk-w-75", "sk-w-80"]),
      panel(["sk-w-70", "sk-w-55", "sk-w-65"], true),
      panel(["sk-w-85", "sk-w-70", "sk-w-60", "sk-w-75"], true),
      panel(["sk-w-65", "sk-w-80", "sk-w-70"], true)));
}

function renderJobMissing() {
  const key = state.route.jobId || state.route.runId || "—";
  const back = state.route.back && state.route.back.startsWith("#/") ? state.route.back : "#/job";
  return h("section", { class: "card card-pad stack", "data-testid": "job-missing" },
    h("h1", { text: "无法打开作业详情" }),
    errorNotice(state.jobError || { code: "resource_not_found", message: "未找到该作业。" }, {
      title: "作业读取失败",
      testId: "job-missing-error",
      object: `作业/运行 ${key}`,
      impact: "没有修改调度状态、同步任务或目标数据。",
      next: ["resource_not_found", "run_not_found"].includes(state.jobError?.code)
        ? "核对作业或运行 ID，或返回运行记录按同步、Worker、状态与时间筛选。旧作业可能已按保留策略清理。"
        : "确认会话与 Coordinator 可用后重试，或返回运行记录。",
    }),
    h("div", { class: "row" },
      h("button", { class: "btn primary", type: "button", "data-testid": "job-missing-retry", onClick: async () => { await loadJobRoute(routeGeneration); render(); } }, icon("refresh", 14), "重试"),
      h("a", { class: "btn", href: back, "data-testid": "job-missing-back", text: "返回上一页" }),
      h("a", { class: "btn ghost", href: "#/job", text: "打开运行记录" })));
}

function renderJobsSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line-sm ${width}`, "aria-hidden": "true" });
  const rows = Array.from({ length: 6 }, () => h("tr", { "aria-hidden": "true" },
    h("td", {}, line("sk-w-85")),
    h("td", {}, line("sk-w-45")),
    h("td", {}, line("sk-w-70")),
    h("td", {}, line("sk-w-55")),
    h("td", {}, line("sk-w-65")),
    h("td", {}, line("sk-w-55")),
    h("td", {}, line("sk-w-70")),
    h("td", {}, line("sk-w-30"))));
  return h("div", { class: "job-runs-skeleton", "data-testid": "jobs-skeleton", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载运行记录" }),
    h("div", { class: "data-table-wrap", "aria-hidden": "true" },
      h("table", { class: "data-table job-runs-table" },
        h("thead", {}, h("tr", {}, ...["作业", "状态", "同步任务 / 表", "尝试", "执行节点", "入队时间", "插件", "固定"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...rows))),
    h("div", { class: "row between job-runs-skeleton-foot", "aria-hidden": "true" }, line("sk-w-20"), line("sk-w-25")));
}

function jobRunsRow(job, { back } = {}) {
  const trace = job.trace || {};
  const sync = job.sync || trace.sync || null;
  const jobId = job.job_id;
  const attempt = job.attempt || trace.attempt || null;
  const stateName = job.state || "Unknown";
  const href = jobDetailHref(jobId, { back: back || location.hash || "#/job" });
  const syncHref = sync?.id ? jobSyncHref(sync.id, { back: location.hash || "#/job" }) : null;
  const error = job.error || trace.failure;
  const pending = Boolean(sync?.pendingOutput);
  const workers = jobWorkersText(job, { topology: { actual: { workers: (job.assignments || []).map((item) => item.worker).filter(Boolean), previousWorkers: (job.previous || []).map((item) => item.worker).filter(Boolean) } } });
  const plugin = job.plugin;
  return h("tr", { "data-testid": `job-row-${jobId}`, "data-job-id": jobId, class: stateName === "Failed" || stateName === "Cancelled" ? "job-row-failed" : "" },
    h("td", {}, h("a", { class: "mono job-id-link", href, "data-testid": `job-open-${jobId}`, text: jobId }), sync?.id ? h("div", { class: "small muted mono", text: job.run_id ? `运行 ${shortId(job.run_id, 12)}` : "无运行 ID" }) : null),
    h("td", {}, h("div", { class: "row job-state-cell" }, jobStateBadge(stateName, { "data-testid": `job-row-state-${jobId}` }), pending ? h("span", { class: "badge warn", "data-testid": `job-row-pending-${jobId}`, text: "输出待确认" }) : null)),
    h("td", {}, sync?.id
      ? h("div", { class: "stack job-sync-cell" },
          h("a", { class: "job-sync-link", href: syncHref, "data-testid": `job-row-sync-${jobId}`, text: sync.name || sync.id }),
          h("span", { class: "small muted", text: [sync.table || "未选表", sync.groupParent ? `组 ${sync.groupName || sync.groupParent}` : (sync.isGroup ? "同步组" : "单表")].join(" · ") }))
      : h("span", { class: "small muted", text: trace.syncUnavailableReason || "非托管同步作业" })),
    h("td", {}, h("div", { class: "small" }, jobAttemptLabel(attempt)),
      attempt?.stale ? h("span", { class: "badge muted", text: "旧尝试只读" }) : attempt?.current ? h("span", { class: "badge accent", text: "当前" }) : null),
    h("td", { class: "mono small", text: workers }),
    h("td", { class: "small mono", text: jobTime(job.enqueuedAtMs) }),
    h("td", { class: "small mono", title: plugin ? jobPluginLabel(plugin) : "", text: plugin ? `${plugin.id}@${plugin.version || "—"}` : "—" }),
    h("td", {}, h("div", { class: "row" },
      error && (error.code || job.error) ? h("span", { class: "badge danger", "data-testid": `job-row-error-${jobId}`, text: job.error?.code || error.code || "失败" }) : null,
      pinToggleButton({ kind: "job", id: jobId, jobId, label: `作业 ${jobId}${sync?.table ? ` · ${sync.table}` : ""}`, href: routeHash("job", { jobId }) }, { testId: `job-row-pin-${jobId}`, small: true }))));
}

function jobFilterOptions(selected) {
  const options = (state.jobsSyncOptions || []).map((item) => h("option", {
    value: item.id, selected: item.id === selected,
    text: `${item.name || item.id}${item.group ? ` · ${item.tables} 张表` : " · 单表"}`,
  }));
  if (selected && !(state.jobsSyncOptions || []).some((item) => item.id === selected)) {
    options.unshift(h("option", { value: selected, selected: true, text: `${selected}（当前链接）` }));
  }
  return [h("option", { value: "", selected: !selected, text: "全部同步任务 / 同步组" }), ...options];
}

function renderJobsList() {
  const filters = state.jobFilters;
  const syncBack = filters.sync || null;
  const pages = Math.max(1, Math.ceil((state.jobsTotal || 0) / JOB_PAGE_SIZE));
  const page = Math.min(Math.max(1, state.jobsPage || 1), pages);
  const activeCount = jobFilterCount();
  const selectedSync = (state.jobsSyncOptions || []).find((item) => item.id === filters.sync);
  const header = h("div", { class: "page-head" },
    h("div", {},
      h("div", { class: "row" },
        h("h1", { text: "运行记录" }),
        h("span", { class: "badge muted", "data-testid": "jobs-total-badge", text: `${state.jobsTotal || 0} 条` })),
      h("p", { class: "page-subtitle", text: "按入队时间倒序展示调度作业与执行尝试；状态、同步/同步组、Worker、入队时间筛选与分页由服务端执行，链接可直接分享。" })),
    h("div", { class: "head-actions" },
      h("button", { class: "btn", type: "button", "data-testid": "jobs-refresh", disabled: state.jobsLoading, onClick: async () => { await loadJobsRoute(routeGeneration); renderJobPreservingFocus(); } }, icon("refresh", 16), state.jobsLoading ? "刷新中…" : "刷新"),
      h("a", { class: "btn ghost", href: "#/syncs", "data-testid": "jobs-syncs-link" }, icon("sync", 16), "同步任务")));
  viewEl.appendChild(header);
  const pins = pinsBar({ testId: "jobs-pins" });
  if (pins) viewEl.appendChild(pins);
  if (filters.sync) {
    const contextLabel = selectedSync ? `${selectedSync.name || selectedSync.id}${selectedSync.group ? `（同步组 · ${selectedSync.tables} 张表）` : "（单表）"}` : filters.sync;
    viewEl.appendChild(notice("info", "已按同步任务筛选", `当前仅显示 ${contextLabel} 的调度作业与尝试；筛选保留在地址中，刷新或分享后仍会生效。`, {
      testId: "jobs-sync-context",
      action: h("div", { class: "row" },
        h("a", { class: "btn small", href: routeHash("sync", { syncId: filters.sync }), "data-testid": "jobs-open-sync", text: "打开同步任务" }),
        h("button", { class: "btn small ghost", type: "button", "data-testid": "jobs-clear-sync", onClick: () => applyJobFilters({ sync: "" }) }, "清除同步筛选")),
    }));
  }
  if (state.jobsSyncsError) {
    viewEl.appendChild(notice("warn", "同步任务筛选选项读取失败", "仍可按状态、Worker、时间与关键词筛选；同步下拉选项暂不可用。", { testId: "jobs-sync-options-error" }));
  }
  const searchButton = h("button", { class: "btn", type: "submit", "data-testid": "job-filter-submit" }, icon("search", 14), "应用筛选");
  const form = h("form", { class: "card card-pad job-filter-form", "data-testid": "job-filter-form", onSubmit: (event) => { event.preventDefault(); applyJobFilters(); } },
    h("div", { class: "job-filter-grid" },
      h("label", { class: "field" }, h("span", { text: "状态" }),
        h("select", { class: "input", "data-testid": "job-filter-status", value: filters.status || "all",
          onChange: (event) => applyJobFilters({ status: event.target.value }) },
          ...JOB_STATUS_FILTERS.map(([value, label]) => h("option", { value, selected: (filters.status || "all") === value, text: label })))),
      h("label", { class: "field" }, h("span", { text: "同步任务 / 同步组" }),
        h("select", { class: "input", "data-testid": "job-filter-sync", value: filters.sync || "",
          onChange: (event) => applyJobFilters({ sync: event.target.value }) }, ...jobFilterOptions(filters.sync))),
      h("label", { class: "field" }, h("span", { text: "Worker" }),
        h("input", { class: "input mono", type: "text", placeholder: "全部 Worker，如 worker-a", value: filters.worker || "", "data-testid": "job-filter-worker", maxlength: 64,
          onInput: (event) => { state.jobFilters.worker = event.target.value; } })),
      h("label", { class: "field" }, h("span", { text: "入队时间从" }),
        h("input", { class: "input", type: "datetime-local", value: toLocalDateTime(filters.from), "data-testid": "job-filter-from",
          onChange: (event) => applyJobFilters({ from: fromLocalDateTime(event.target.value) || "" }) })),
      h("label", { class: "field" }, h("span", { text: "入队时间至" }),
        h("input", { class: "input", type: "datetime-local", value: toLocalDateTime(filters.to), "data-testid": "job-filter-to",
          onChange: (event) => applyJobFilters({ to: fromLocalDateTime(event.target.value) || "" }) })),
      h("label", { class: "field job-filter-query" }, h("span", { text: "搜索" }),
        h("input", { class: "input", type: "search", placeholder: "作业 ID、运行 ID、同步名称、表名、插件或 Worker", value: filters.q || "", "data-testid": "job-filter-q", maxlength: 80,
          onInput: (event) => { state.jobFilters.q = event.target.value; } }))),
    h("div", { class: "row between job-filter-actions" },
      h("div", { class: "row" },
        searchButton,
        h("button", { class: "btn ghost", type: "button", "data-testid": "job-filter-reset", disabled: !activeCount, onClick: () => applyJobFilters({ status: "all", sync: "", worker: "", from: "", to: "", q: "" }) }, "清除筛选")),
      h("span", { class: "small muted", text: "筛选与分页由服务端执行 · 单次最多扫描 4096 条作业" })));
  viewEl.appendChild(form);
  if (state.route.back && state.route.back.startsWith("#/sync")) {
    viewEl.appendChild(backLink(state.route.back, "job-list-back", "返回同步任务"));
  }
  const loading = state.jobsLoading;
  const region = h("div", { class: "job-runs-region", "data-testid": "jobs-region", "aria-busy": loading ? "true" : "false" });
  viewEl.appendChild(region);
  if (loading && state.jobsSkeletonVisible) {
    region.appendChild(renderJobsSkeleton());
    return;
  }
  if (state.jobsError) {
    region.appendChild(errorNotice(state.jobsError, {
      title: "读取运行记录失败",
      testId: "jobs-error",
      object: "作业运行记录",
      impact: "未显示筛选结果，未修改任何调度或同步状态；已保留当前地址中的筛选条件。",
      next: "确认会话与 Coordinator 可用后重试；若筛选值非法，请清除筛选。",
      retry: () => { loadJobsRoute(routeGeneration).then(() => renderJobPreservingFocus()); },
    }));
    return;
  }
  if (!state.jobs.length) {
    const filtered = activeCount > 0;
    region.appendChild(h("div", { class: "card empty-state job-empty", "data-testid": filtered ? "jobs-empty-filtered" : "jobs-empty" },
      h("div", { class: "empty-icon" }, icon("activity")),
      h("h2", { text: filtered ? "没有符合条件的运行记录" : "还没有运行记录" }),
      h("p", { text: filtered ? "当前筛选条件没有匹配的调度作业；可放宽时间范围、清除同步或 Worker 筛选后重试。" : "同步任务启动或提交插件作业后，调度作业与执行尝试会按入队时间出现在这里。" }),
      h("div", { class: "actions" },
        filtered ? h("button", { class: "btn primary", type: "button", "data-testid": "jobs-empty-clear", onClick: () => applyJobFilters({ status: "all", sync: "", worker: "", from: "", to: "", q: "" }) }, "清除筛选") : h("a", { class: "btn primary", href: "#/syncs", text: "前往同步任务" }))));
    return;
  }
  const rows = state.jobs.map((job) => jobRunsRow(job, { back: jobListUrlWithContext(page) }));
  region.appendChild(h("div", { class: "stack" },
    h("div", { class: "data-table-wrap" },
      h("table", { class: "data-table job-runs-table", "data-testid": "jobs-table" },
        h("thead", {}, h("tr", {}, ...["作业", "状态", "同步任务 / 表", "尝试", "执行节点", "入队时间", "插件", "固定"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...rows))),
    h("div", { class: "row between job-runs-foot" },
      h("span", { class: "small muted", "data-testid": "jobs-summary", text: `第 ${page} / ${pages} 页 · 共 ${state.jobsTotal} 条${state.jobsScanLimited ? " · 扫描达到上限，结果可能不完整" : ""}${state.jobsSnapshotAtMs ? ` · 快照 ${formatTime(state.jobsSnapshotAtMs)}` : ""}` }),
      h("div", { id: "job-pager", "data-testid": "job-pager" },
        h("nav", { class: "pager", "aria-label": "运行记录分页" },
          h("span", { class: "sr-only", text: `第 ${page} / ${pages} 页，共 ${state.jobsTotal} 项` }),
          h("div", { class: "pager-controls" },
            h("button", { class: "btn small", type: "button", "data-testid": "job-pager-prev", disabled: page <= 1 || loading, onClick: () => goJobPage(page - 1) }, "上一页"),
            h("button", { class: "btn small", type: "button", "data-testid": "job-pager-next", disabled: page >= pages || loading, onClick: () => goJobPage(page + 1) }, "下一页"))))),
    h("p", { class: "small muted", text: "旧代次/旧尝试以“旧尝试只读”标记；行内“固定”把脱敏深链保存在当前浏览器，不写入服务端。单表失败可打开对应同步成员或运行记录定位到表、批次与恢复入口。" })));
}

async function applyJobFilters(patch = {}) {
  state.jobFilters = { ...state.jobFilters, ...patch };
  state.jobsPage = 1;
  state.currentHash = jobListUrlWithContext(1);
  replaceHash(state.currentHash);
  state.route = parseRoute();
  updateNav();
  await loadJobsRoute(routeGeneration);
  renderJobPreservingFocus();
}

async function goJobPage(page) {
  const target = Math.max(1, Number(page) || 1);
  state.jobsPage = target;
  state.currentHash = jobListUrlWithContext(target);
  replaceHash(state.currentHash);
  state.route = parseRoute();
  updateNav();
  await loadJobsRoute(routeGeneration);
  renderJobPreservingFocus();
}

function renderJob() {
  if (!state.route.jobId && !state.route.runId) {
    renderJobsList();
    return;
  }
  if (!state.job) {
    if (state.jobError) {
      viewEl.appendChild(renderJobMissing());
      return;
    }
    viewEl.appendChild(h("div", { class: "stack job-detail" },
      h("div", { class: "row" }, backLink(state.route.back && state.route.back.startsWith("#/") ? state.route.back : "#/job", "job-loading-back", "返回")),
      state.jobSkeletonVisible ? renderJobSkeleton() : h("div", { class: "card card-pad muted", "data-testid": "job-loading", text: "正在读取作业与运行尝试…" })));
    return;
  }
  renderJobDetail(state.job);
}

const JOB_EVENT_LABELS = {
  created: "创建同步任务", connection_test_started: "开始连接检查", group_discovery_started: "开始整库发现",
  job_submitted: "提交子作业", source_batch_ready: "源批次就绪", base_applied: "基线已应用",
  incremental_applied: "增量已应用", sync_failed: "同步失败", pause_requested: "请求暂停",
  paused: "已暂停", resumed: "已恢复", completed: "已完成", job_enqueued: "进入调度队列",
  failure_recorded: "记录失败", "syncs.save": "保存同步", "syncs.test": "连接检查",
  "syncs.start": "启动同步", "syncs.pause": "暂停同步", "syncs.resume": "恢复/重试同步",
  "syncs.stop": "排空并停止", "syncs.calibrate": "校准", "syncs.diagnose": "诊断",
  "jobs.cancel": "取消作业", "jobs.submit": "提交作业", "jobs.preview": "预览",
};

function jobEventLabel(event) {
  return JOB_EVENT_LABELS[event] || event || "事件";
}

function jobPanel(title, iconName, children, { testId = null, wide = false, actions = null } = {}) {
  return h("section", { class: `card card-pad stack job-panel${wide ? " wide" : ""}`, ...(testId ? { "data-testid": testId } : {}) },
    h("div", { class: "job-panel-head" }, h("h2", {}, icon(iconName, 18), title), actions),
    children);
}

function jobPluginRef(plugin, workerId = null) {
  if (!plugin || !plugin.id) return h("span", { class: "small muted", text: "无插件（探测/交换作业）" });
  const key = `${plugin.id}@${plugin.version || "—"}`;
  const content = h("span", { class: "stack job-plugin-ref" },
    h("span", { class: "mono small", text: key }),
    h("span", { class: "mono small muted", title: plugin.digest || "", text: plugin.digest ? `摘要 ${plugin.digest.slice(0, 16)}…` : "摘要未记录" }));
  const center = h("a", { class: "btn ghost small", href: pluginDetailHref({ id: plugin.id, version: plugin.version }, location.hash || null), title: "在插件中心查看版本详情与真实引用", "data-testid": "job-plugin-center-link" }, icon("plug", 13), "插件中心");
  if (!workerId) return h("span", { class: "row" }, content, center);
  return h("span", { class: "row" },
    h("a", { class: "job-plugin-link", href: routeHash("node", { workerId, tab: "plugins", plugin: key }), title: "在 Worker 插件分区查看注册版本", "data-testid": "job-plugin-link" }, content),
    center);
}

function jobWorkerHref(worker, jobId) {
  return routeHash("node", { workerId: worker, tab: "tasks", jobId, back: routeHash("job", { jobId }) });
}

function jobWorkerLinks(workers = [], jobId = null) {
  if (!workers.length) return h("span", { class: "small muted", text: "未记录实际分配" });
  return h("div", { class: "row job-worker-links" }, ...workers.map((worker) => h("a", {
    class: "mono small", "data-testid": `job-worker-${worker}`,
    href: jobWorkerHref(worker, jobId),
    text: worker,
  })));
}

function jobTopologyPanel(job, trace) {
  const topology = trace.topology || {};
  const nodes = topology.nodes || [];
  const planned = topology.planned || {};
  const actual = topology.actual || {};
  const workers = actual.workers || [];
  const nodeCards = [];
  nodes.forEach((node, index) => {
    const pluginWorker = (node.actualWorkers || [])[0] || workers[0] || null;
    nodeCards.push(h("article", { class: `job-node-card${node.executedHere ? " executed" : ""}`, "data-testid": `job-node-${node.role}` },
      h("div", { class: "row between" },
        h("div", { class: "row" },
          h("span", { class: "job-node-icon" }, icon(node.role === "source" ? "database" : node.role === "target" ? "server" : "cpu", 18)),
          h("div", {}, h("strong", { text: node.label || node.role }), h("div", { class: "small muted", text: node.role === "source" ? "读取源表" : node.role === "target" ? "写入目标" : "独立执行" }))),
        node.executedHere ? h("span", { class: "badge accent", text: "本尝试执行" }) : h("span", { class: "badge muted", text: "计划路径" })),
      h("div", { class: "job-node-meta" },
        h("div", {}, h("span", { class: "small muted", text: "插件版本 " }), jobPluginRef(node.plugin, pluginWorker)),
        node.table ? h("div", { class: "small muted" }, "表 ", h("span", { class: "mono", text: node.table })) : null,
        h("div", { class: "small muted" }, "实际节点 ", node.executedHere
          ? jobWorkerLinks(node.actualWorkers || workers, job.job_id)
          : (node.actualWorkers || []).length ? jobWorkerLinks(node.actualWorkers, job.job_id) : h("span", { text: "本步骤未执行" })))));
    if (index < nodes.length - 1) {
      nodeCards.push(h("span", { class: "job-node-arrow", "aria-hidden": "true" }, icon("arrow-right", 20)));
    }
  });
  const assignments = actual.assignments || [];
  const previous = actual.previous || [];
  const rejected = actual.rejected || [];
  return jobPanel("运行拓扑与计划节点", "workflow", [
    h("p", { class: "small muted", text: "运行路径固定为源 → 目标或作业单元；计划节点来自发布/保存的调度策略，实际节点来自调度分配与历史绑定。两者不合并、不推断。" }),
    h("div", { class: "job-topology-flow", "data-testid": "job-topology-flow" }, ...nodeCards),
    h("div", { class: "job-two-col" },
      h("div", { class: "job-subpanel" },
        h("h3", { text: "计划" }),
        nodeKv([
          ["资源池", planned.pool || "—"],
          ["放置策略", jobPlacementText(planned.placement)],
          ["单元资源", jobPerUnitText(planned.perUnit)],
          ["优先级 / 生效", `${planned.priority || "—"} / ${planned.effectivePriority || "—"}`],
          ["调度算法", planned.algorithm ? `${planned.algorithm.id || "—"}@${planned.algorithm.version || "—"}` : "—"],
          ["单次插件时限", `${planned.timeoutMs ?? "—"} ms`],
        ])),
      h("div", { class: "job-subpanel" },
        h("h3", { text: "实际" }),
        nodeKv([
          ["当前分配", assignments.length ? assignments.map(jobAssignmentText).join("；") : "尚无分配"],
          ["历史绑定", previous.length ? previous.map(jobAssignmentText).join("；") : "无"],
          ["调度拒绝", rejected.length ? rejected.map((item) => Array.isArray(item) ? `${item[0]}：${item[1]}` : String(item)).join("；") : "无"],
          ["执行节点", workers.length ? jobWorkerLinks(workers, job.job_id) : "未记录分配"],
        ]))),
  ], { testId: "job-topology-panel", wide: true });
}

function jobTablesPanel(job, trace) {
  const tables = trace.tables || [];
  const group = trace.group || {};
  const body = [];
  if (!tables.length) {
    body.push(notice("info", "没有表级进度", "普通插件作业或独立预览不属于托管同步任务，因此没有每表检查点与表级进度。", { testId: "job-tables-empty" }));
  } else {
    const rows = tables.map((table) => {
      const current = Boolean(table.current);
      return h("tr", { class: current ? "focused-row" : "", "data-testid": `job-table-row-${table.id}`, "data-current": current ? "true" : null },
        h("td", {}, h("a", { class: "mono job-table-link", href: jobSyncHref(table.id, { back: `#/job?job=${encodeURIComponent(job.job_id)}` }), "data-testid": `job-table-link-${table.id}`, text: table.table || table.id }),
          current ? h("span", { class: "badge accent", text: "当前作业表" }) : null),
        h("td", {}, syncStatusBadgeFor(table.status), h("div", { class: "small muted", text: syncPhaseLabel(table.phase) })),
        h("td", { class: "mono small", text: `#${table.appliedSeq ?? 0}` }),
        h("td", {}, table.pendingOutput ? h("span", { class: "badge warn", text: "输出待确认" }) : h("span", { class: "small muted", text: "无" })),
        h("td", { class: "mono small", text: table.checkpointId ? `#${table.checkpointId}` : "—" }),
        h("td", { class: "mono small", text: table.workerId || "动态调度" }),
        h("td", {}, table.lastError?.code ? h("span", { class: "badge danger", text: table.lastError.code }) : h("span", { class: "small muted", text: "—" }),
          h("a", { class: "small job-table-attempts", href: routeHash("job", { syncFilter: table.id, back: routeHash("sync", { syncId: table.id }) }), "data-testid": `job-table-attempts-${table.id}`, text: "尝试" })));
    });
    body.push(h("div", { class: "table-wrap job-table-wrap" },
      h("table", { class: "data-table job-tables-table", "data-testid": "job-tables-table" },
        h("thead", {}, h("tr", {}, ...["表", "状态 / 阶段", "已应用序号", "待确认输出", "检查点", "Worker", "失败 / 尝试"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...rows))));
    body.push(h("p", { class: "small muted", text: group.available
      ? `同步组 ${group.name || group.id} · 共 ${group.total ?? tables.length} 张表。各表独立提交与推进；单表失败不会跳过该表的未确认批次。`
      : "单表同步：仅该表自己的目标批次、检查点与目标账本决定确认。" }));
  }
  return jobPanel("每表进度", "table", body, { testId: "job-tables-panel", wide: true });
}

function syncStatusBadgeFor(status) {
  return h("span", { class: `badge ${syncStatusTone(status)}`, text: syncStatusLabel(status) });
}

function jobLatencyMissingLabel(key) {
  return {
    sourceCommitAtMs: "源提交时间", sourceBatchFinishedAtMs: "源批次完成", targetConfirmedAtMs: "目标确认",
    sourceCommitToBatchMs: "源提交→批次完成", batchToConfirmMs: "批次→目标确认", sourceToAckMs: "源提交→目标确认",
  }[key] || key;
}

function jobLatencyPanel(job, trace) {
  const lag = trace.latency || {};
  const missing = (lag.missing || []).map(jobLatencyMissingLabel);
  const metric = (label, value, testId) => syncMetric(label, value, testId);
  return jobPanel("延迟分项", "gauge", [
    h("div", { class: "row between" },
      h("p", { class: "small muted", text: "缺失测值显示“暂无数据”，时钟倒退显示“时钟异常”；不填 0、不以当前时间顶替。" }),
      h("span", { class: `badge ${syncLagTone(lag.state)}`, "data-testid": "job-latency-state", text: syncLagLabel(lag.state) })),
    h("div", { class: "sync-metric-grid job-latency-grid" },
      metric("源提交时间", jobTime(lag.sourceCommitAtMs), "job-latency-source-commit"),
      metric("源批次完成", jobTime(lag.sourceBatchFinishedAtMs), "job-latency-batch-finished"),
      metric("目标确认", jobTime(lag.targetConfirmedAtMs), "job-latency-confirmed"),
      metric("源提交→批次完成", jobDuration(lag.sourceCommitToBatchMs), "job-latency-commit-batch"),
      metric("批次→目标确认", lag.clockInvalid ? "时钟异常" : jobDuration(lag.batchToConfirmMs), "job-latency-batch-ack"),
      metric("源提交→目标确认", lag.clockInvalid ? "时钟异常" : jobDuration(lag.sourceToAckMs), "job-latency-source-ack"),
      metric("最近非空批次耗时", jobDuration(lag.lastBatchToConfirmMs), "job-latency-last"),
      metric("待应用批次 / 变更", `${lag.backlogBatches ?? 0} 批 / ${lag.backlogChanges ?? 0} 条`, "job-latency-backlog"),
      metric("日志位点差", lag.sourceGapBytes == null ? "暂无数据" : `${Number(lag.sourceGapBytes).toLocaleString()} B`, "job-latency-gap")),
    missing.length
      ? h("p", { class: "small muted", "data-testid": "job-latency-missing", text: `暂无数据项：${missing.join("、")}。` })
      : h("p", { class: "small success-text", "data-testid": "job-latency-missing", text: "所有延迟分项均有测值。" }),
    h("p", { class: "small muted", "data-testid": "job-latency-note", text: lag.note || "延迟分项来自同步运行时测量。" }),
    h("dl", { class: "kv job-latency-kv" },
      h("dt", { text: "测量状态" }), h("dd", { text: syncLagLabel(lag.state) }),
      h("dt", { text: "测量方法" }), h("dd", { class: "mono small", text: lag.method || "—" }),
      h("dt", { text: "最近采样" }), h("dd", { text: jobTime(lag.measuredAtMs) }),
      h("dt", { text: "作业入队" }), h("dd", { text: jobTime(lag.jobWait?.enqueuedAtMs ?? job.enqueuedAtMs) }),
      h("dt", { text: "调度等待" }), h("dd", { text: jobDuration(lag.jobWait?.waitedMs) }),
      h("dt", { text: "等待说明" }), h("dd", { class: "small muted", text: lag.jobWait?.note || "—" })),
  ], { testId: "job-latency-panel" });
}

function jobCheckpointStateLabel(state) {
  return { pending_output: "输出待确认", committed: "已提交决议", no_decision: "尚无决议", not_enabled: "未启用" }[state] || "未知";
}

function jobCheckpointTone(state) {
  return { pending_output: "warn", committed: "ok", no_decision: "info", not_enabled: "muted" }[state] || "muted";
}

function jobBatchKindLabel(kind) {
  return { base: "全量基线", incremental: "增量批次", rebase: "校准对账" }[kind] || kind || "批次";
}

function jobCheckpointPanel(job, trace) {
  const checkpoint = trace.checkpoint || {};
  const pending = trace.pendingOutput || {};
  const batch = pending.batch || null;
  const children = [];
  children.push(h("div", { class: "row between" },
    h("p", { class: "small muted", text: checkpoint.note || "共享检查点决议来自持久检查点目录；旧代次/旧尝试句柄保持失效。" }),
    h("span", { class: `badge ${jobCheckpointTone(checkpoint.state)}`, "data-testid": "job-checkpoint-state-badge", text: jobCheckpointStateLabel(checkpoint.state) })));
  if (checkpoint.enabled) {
    children.push(h("dl", { class: "kv job-checkpoint-kv" },
      h("dt", { text: "检查点运行 ID" }), h("dd", { class: "mono small", "data-testid": "job-checkpoint-run", text: checkpoint.runId || "—" }),
      h("dt", { text: "检查点编号" }), h("dd", { class: "mono", "data-testid": "job-checkpoint-id", text: checkpoint.checkpointId ? `#${checkpoint.checkpointId}` : "#0（尚无决议）" }),
      h("dt", { text: "计划摘要" }), h("dd", { class: "mono small", "data-testid": "job-checkpoint-plan", text: checkpoint.planDigest || "—" }),
      h("dt", { text: "结果清单摘要" }), h("dd", { class: "mono small", "data-testid": "job-checkpoint-manifest", text: checkpoint.manifestDigest || "—" })));
  } else {
    children.push(notice("info", "当前任务未启用共享检查点", checkpoint.note || "旧版进程插件或尚未启动的任务不会记录共享提交决议；没有持久化的待确认输出。", { testId: "job-checkpoint-unsupported" }));
  }
  if (pending.pending) {
    children.push(h("div", { class: "notice warn", "data-testid": "job-pending-output" },
      icon("warning", 18),
      h("div", { class: "stack" },
        h("strong", { text: "存在待确认输出" }),
        h("div", { text: pending.note || "原提交决议已持久化，目标确认尚未完成。" }),
        batch ? h("dl", { class: "kv job-pending-kv" },
          h("dt", { text: "批次类型" }), h("dd", { text: jobBatchKindLabel(batch.kind) }),
          h("dt", { text: "批次句柄" }), h("dd", { class: "mono small", "data-testid": "job-pending-handle", text: batch.handle || "—" }),
          h("dt", { text: "父句柄" }), h("dd", { class: "mono small", text: batch.parent || "无（基线）" }),
          h("dt", { text: "源批次变更 / 行" }), h("dd", { text: `${batch.changes ?? 0} 条变更 · ${batch.rows ?? 0} 行 · ${batch.transactions ?? 0} 个事务` }),
          h("dt", { text: "源位置" }), h("dd", { class: "mono small", text: formatPosition(batch.position) }),
          h("dt", { text: "源批次完成时间" }), h("dd", { text: jobTime(batch.sourceFinishedAtMs) })) : null)));
  } else if (pending.state === "batch_in_progress") {
    children.push(notice("info", "已有批次待目标提交", pending.note || "该批次尚未形成待确认输出；等待目标确认后可继续推进。", { testId: "job-batch-in-progress" }));
  } else if (pending.supported) {
    children.push(notice("ok", "当前没有待确认输出", pending.note || "输出确认与检查点决议一致；可继续增量或按前提排空停止。", { testId: "job-no-pending-output" }));
  }
  if (batch && !pending.pending) {
    children.push(h("dl", { class: "kv job-pending-kv" },
      h("dt", { text: "当前批次" }), h("dd", { text: `${jobBatchKindLabel(batch.kind)} · ${batch.handle || "—"}` }),
      h("dt", { text: "源批次完成" }), h("dd", { text: jobTime(batch.sourceFinishedAtMs) })));
  }
  return jobPanel("检查点与待确认输出", "shield", children, { testId: "job-checkpoint-panel" });
}

function jobFailurePanel(job, trace) {
  const failure = trace.failure || {};
  const syncId = trace.syncId || trace.sync?.id;
  const stale = Boolean(trace.attempt?.readOnly);
  const nodes = [];
  if (failure.failed) {
    nodes.push(errorNotice({ code: failure.code || "job_failed", message: failure.message || "", path: failure.path }, {
      title: stale ? "旧尝试的失败记录（只读）" : "本次执行失败",
      testId: "job-failure",
      object: `作业 ${job.job_id}${trace.sync?.table ? ` · 表 ${trace.sync.table}` : ""}`,
      impact: "受影响批次未被确认完成；后续批次不会越过该批；目标数据、去重账本与已持久化检查点保持原样。",
      next: failure.note || "核对失败原因后按同步任务提示恢复。",
    }));
    nodes.push(h("dl", { class: "kv job-failure-kv" },
      h("dt", { text: "失败阶段" }), h("dd", { text: failure.step ? stepLabelFor(failure.step) : "—" }),
      h("dt", { text: "失败时间" }), h("dd", { text: jobTime(failure.atMs) }),
      h("dt", { text: "作业 / 运行" }), h("dd", { class: "mono small", text: `${failure.jobId || job.job_id}${job.run_id ? ` · ${job.run_id}` : ""}` }),
      h("dt", { text: "恢复路径" }), h("dd", { "data-testid": "job-failure-recovery", text: failure.recoveryLabel || "—" }),
      h("dt", { text: "当前/历史" }), h("dd", { text: failure.isCurrent ? "当前尝试" : "历史尝试（只读）" })));
    const recoveryRow = h("div", { class: "row job-recovery-row" });
    if (stale) {
      if (trace.links?.currentAttempt) {
        recoveryRow.appendChild(h("a", { class: "btn small primary", href: trace.links.currentAttempt, "data-testid": "job-current-attempt-link" }, icon("arrow-right", 14), "打开当前尝试"));
      }
      if (syncId) recoveryRow.appendChild(h("a", { class: "btn small", href: jobSyncHref(syncId, { back: routeHash("job", { jobId: job.job_id }) }), "data-testid": "job-open-sync", text: "打开同步任务" }));
    } else {
      const recoveryAction = jobFailureRecoveryAction();
      if (recoveryAction) {
        const availability = jobActionAvailable(recoveryAction);
        if (availability.ok) recoveryRow.appendChild(jobActionButton(recoveryAction, { primary: true, small: true, testId: "job-recovery-resume" }));
        else recoveryRow.appendChild(h("span", { class: "small muted", "data-testid": "job-recovery-blocked", text: availability.reason }));
      } else if (syncId) {
        recoveryRow.appendChild(h("a", { class: "btn small primary", href: jobSyncHref(syncId, { back: routeHash("job", { jobId: job.job_id }) }), "data-testid": "job-recovery-link" }, icon("heal", 14), "打开同步任务诊断并按需校准"));
      }
      if (syncId) recoveryRow.appendChild(h("a", { class: "btn small ghost", href: jobSyncHref(syncId, { back: routeHash("job", { jobId: job.job_id }) }), "data-testid": "job-open-sync", text: "查看同步任务与完整诊断" }));
    }
    if (recoveryRow.childNodes.length) nodes.push(recoveryRow);
  } else {
    nodes.push(notice("ok", "当前没有失败记录", "作业与同步状态未报告失败；失败原因与恢复入口会在失败时显示在这里。", { testId: "job-no-failure" }));
    if (syncId) nodes.push(h("div", { class: "row" }, h("a", { class: "btn small", href: jobSyncHref(syncId, { back: routeHash("job", { jobId: job.job_id }) }), "data-testid": "job-open-sync" }, icon("sync", 14), "打开同步任务")));
  }
  return jobPanel("失败与恢复", "bug", nodes, { testId: "job-failure-panel" });
}

function stepLabelFor(step) {
  return { srcbase: "源全量读取", srcinc: "源增量读取", sinkbase: "目标基线写入", sinkinc: "目标增量写入", sinkreb: "目标校准对账" }[step] || step || "—";
}

function jobActionsPanel(job, trace) {
  const actions = trace.actions || [];
  const children = [
    h("p", { class: "small muted", text: "操作以当前作业/同步状态为前提；旧代次/旧尝试只读。点击后先显示前提与影响并确认，提交期间禁用按钮；结果未知时会先重新读取当前状态，不自动重发。" }),
  ];
  if (!actions.length) {
    children.push(notice("info", "没有可用操作", "当前身份或作业状态没有提供操作入口；仍可查看拓扑、进度、检查点与失败原因。", { testId: "job-actions-empty" }));
  } else {
    children.push(h("div", { class: "job-actions" }, ...actions.map((action) => jobActionCard(action))));
  }
  if (trace.attempt?.readOnly) {
    children.unshift(notice("warn", "旧代次/旧尝试只读", trace.attempt.note || "旧尝试的句柄已失效；请打开当前尝试或同步任务执行恢复。", { testId: "job-stale-actions-note" }));
  }
  children.push(drainHelpDetails({ testId: "job-drain-help" }));
  return jobPanel("操作与前提", "tune", children, { testId: "job-actions-panel", wide: true });
}

function jobAttemptsPanel(job, trace, backHref) {
  const attempts = trace.attempts || [];
  const total = trace.attemptsTotal ?? attempts.length;
  const rows = attempts.map((attempt) => h("tr", {
    class: attempt.current ? "focused-row" : "",
    "data-testid": `job-attempt-${attempt.jobId}`,
    "data-stale": attempt.stale ? "true" : null,
  },
    h("td", {}, h("a", { class: "mono small", href: jobDetailHref(attempt.jobId, { back: backHref }), "data-testid": `job-attempt-link-${attempt.jobId}`, text: attempt.jobId })),
    h("td", {}, jobStateBadge(attempt.state)),
    h("td", {}, h("div", { class: "small", text: jobAttemptLabel(attempt) }),
      attempt.stale ? h("span", { class: "badge muted", text: "旧尝试只读" }) : attempt.current ? h("span", { class: "badge accent", text: "当前" }) : null),
    h("td", { class: "small mono", text: jobTime(attempt.submittedAtMs) }),
    h("td", { class: "mono small", text: (attempt.workers || []).join("、") || "—" }),
    h("td", {}, attempt.error?.code ? h("span", { class: "badge danger", text: attempt.error.code }) : h("span", { class: "small muted", text: "—" }))));
  return jobPanel("执行尝试", "list", [
    h("p", { class: "small muted", text: `按同步历史记录列出子作业尝试（最多显示最近 ${MAX_ATTEMPTS_DISPLAY} 条，共 ${total} 条）。每次尝试对应一个源或目标步骤；代次与尝试由作业 ID 解析，旧代次/旧尝试只读。` }),
    rows.length
      ? h("div", { class: "table-wrap job-attempts-wrap" },
          h("table", { class: "data-table job-attempts-table", "data-testid": "job-attempts-table" },
            h("thead", {}, h("tr", {}, ...["作业", "状态", "代次 / 尝试 / 步骤", "提交时间", "执行节点", "结果"].map((label) => h("th", { text: label })))),
            h("tbody", {}, ...rows)))
      : notice("info", "暂无执行尝试记录", "该作业尚未产生同步子作业尝试；普通插件作业只显示本次执行。", { testId: "job-attempts-empty" }),
  ], { testId: "job-attempts-panel", wide: true });
}

const MAX_ATTEMPTS_DISPLAY = 12;

function jobTimelinePanel(job, trace, backHref) {
  const timeline = trace.timeline || [];
  const items = timeline.map((item) => h("li", { class: `job-timeline-item severity-${item.severity || "info"}`, "data-testid": `job-timeline-${item.kind}-${item.seq ?? item.atMs}` },
    h("span", { class: "job-timeline-dot", "aria-hidden": "true" }),
    h("div", { class: "job-timeline-body" },
      h("div", { class: "row between job-timeline-head" },
        h("div", { class: "row" },
          h("span", { class: "mono small muted", text: jobTime(item.atMs) }),
          h("span", { class: `badge ${item.severity === "error" ? "danger" : "muted"}`, text: jobEventLabel(item.event) }),
          h("span", { class: "badge muted", text: item.kind === "audit" ? "操作" : item.kind === "job" ? "调度" : "同步" })),
        item.jobId ? h("a", { class: "mono small", href: jobDetailHref(item.jobId, { back: backHref }), text: item.jobId }) : null),
      item.message ? h("div", { class: "small", text: item.message }) : null,
      item.kind === "audit"
        ? h("div", { class: "small muted", text: `${item.identity || "—"} · ${item.outcome || "—"}${item.requestId ? ` · 请求 ${item.requestId}` : ""}${item.resourceType ? ` · ${item.resourceType}/${item.resourceId || "—"}` : ""}` })
        : null)));
  return jobPanel("失败与操作时间线", "clock", [
    h("p", { class: "small muted", text: "按时间升序合并同步历史、调度入队、失败记录与可读操作审计；读取操作不进入时间线，避免轮询本身制造噪声。失败事件以红色标记，时间来自各自持久记录。" }),
    items.length
      ? h("ol", { class: "job-timeline", "data-testid": "job-timeline" }, ...items)
      : notice("info", "暂无时间线记录", "调度入队、同步转换或操作记录出现后会显示在这里。", { testId: "job-timeline-empty" }),
  ], { testId: "job-timeline-panel", wide: true });
}

function outcomeTone(outcome) {
  return ["ok", "replayed"].includes(outcome) ? "ok" : outcome === "dry_run" ? "info" : "danger";
}

function jobOperationsPanel(trace) {
  const operations = trace.operations || {};
  const children = [];
  if (!operations.available) {
    children.push(notice("warn", "当前身份无权读取操作与审计记录", operations.note || "操作记录仅管理员或未受限只读身份可见。", { testId: "job-operations-restricted" }));
    return jobPanel("操作记录", "file-text", children, { testId: "job-operations-panel", wide: true });
  }
  const items = operations.items || [];
  children.push(h("p", { class: "small muted", "data-testid": "job-operations-note", text: operations.note || "操作记录来自管理审计流，仅显示相关对象的最近操作。" }));
  if (operations.truncated) children.push(notice("warn", "操作记录扫描达到上限", "较早记录可能未包含；完整历史请到审计中心核对。", { testId: "job-operations-truncated" }));
  if (!items.length) {
    children.push(notice("info", "暂无相关操作记录", "尚未对该作业或同步任务执行写入类管理操作；连接测试、启动、暂停、恢复、排空停止与校准会记录在这里。", { testId: "job-operations-empty" }));
  } else {
    const operationRows = items.map((item) => h("tr", { "data-testid": `job-operation-${item.seq}` },
      h("td", { class: "mono small", text: jobTime(item.timestampMs) }),
      h("td", {}, h("div", { class: "small", text: jobEventLabel(item.operation) }), h("span", { class: "mono small muted", text: item.operation || "—" })),
      h("td", {}, h("span", { class: `badge ${outcomeTone(item.outcome)}`, text: item.outcome || "—" })),
      h("td", { class: "small", text: item.identity || "—" }),
      h("td", { class: "mono small", text: `${item.resourceType || "—"}/${item.resourceId || "—"}` }),
      h("td", { class: "mono small", text: item.requestId || "—" }),
      h("td", { class: "small", text: item.detail || "—" })));
    children.push(h("div", { class: "table-wrap job-operations-wrap" },
      h("table", { class: "data-table job-operations-table", "data-testid": "job-operations-table" },
        h("thead", {}, h("tr", {}, ...["时间", "操作", "结果", "身份", "对象", "请求号", "详情"].map((label) => h("th", { text: label })))),
        h("tbody", {}, ...operationRows))));
  }
  return jobPanel("操作记录", "file-text", children, { testId: "job-operations-panel", wide: true });
}

function renderJobDetail(job) {
  const trace = job.trace || {};
  const sync = trace.sync || null;
  const group = trace.group || {};
  const attempt = trace.attempt || {};
  const topology = trace.topology || {};
  const workers = topology.actual?.workers || [];
  const backInfo = jobBackInfo(job);
  const currentHash = location.hash || routeHash("job", { jobId: job.job_id });
  const backHref = routeHash("job", { jobId: job.job_id, back: currentHash });
  const stale = Boolean(attempt.readOnly);
  const pinnedEntry = jobPinEntry(job);
  viewEl.appendChild(h("div", { class: "stack job-detail", "data-testid": "job-detail" },
    h("div", { class: "row job-back-row" }, backLink(backInfo.href, "job-back", backInfo.label)),
    h("div", { class: "detail-head job-detail-head" },
      h("div", { class: "stack job-title-stack" },
        h("div", { class: "job-title-row" },
          h("h1", { class: "mono", "data-testid": "job-title", text: job.job_id }),
          jobStateBadge(job.state, { "data-testid": "job-state" }),
          attempt.stale ? h("span", { class: "badge muted", "data-testid": "job-stale-badge", text: "旧尝试只读" }) : attempt.current ? h("span", { class: "badge accent", text: "当前尝试" }) : null,
          sync?.pendingOutput ? h("span", { class: "badge warn", "data-testid": "job-pending-badge", text: "输出待确认" }) : null),
        h("p", { class: "page-subtitle", "data-testid": "job-subtitle", text: [sync ? `${sync.name || sync.id}${sync.table ? ` · 表 ${sync.table}` : ""}` : "普通插件作业", `运行 ${shortId(job.run_id || "—", 16)}`, `${job.units ?? 1} 单元 · ${job.capability || "—"}`].filter(Boolean).join(" · ") })),
      h("div", { class: "head-actions" },
        pinToggleButton(pinnedEntry, { testId: "job-pin" }),
        h("button", { class: "btn", type: "button", "data-testid": "job-refresh", disabled: state.jobLoading || Boolean(state.jobAction), onClick: async () => { try { await reloadJobState(); state.jobRenderedSignature = null; } catch (error) { state.jobPollError = error; } renderJobPreservingFocus(); } }, icon("refresh", 16), "刷新"))),
    h("div", { class: "row job-link-row", "data-testid": "job-links" },
      sync?.id ? h("a", { class: "btn small", href: jobSyncHref(sync.id, { back: currentHash }), "data-testid": "job-link-sync", "aria-label": `打开同步任务 ${sync.name || sync.id}` }, icon("sync", 14), `同步任务 · ${sync.name || sync.id}`) : null,
      group.available && group.id ? h("a", { class: "btn small ghost", href: jobSyncHref(group.id, { back: currentHash }), "data-testid": "job-link-group" }, icon("table", 14), `同步组 · ${group.name || group.id}`) : null,
      workers.map((worker) => h("a", { class: "btn small ghost", href: jobWorkerHref(worker, job.job_id), "data-testid": `job-link-worker-${worker}` }, icon("server", 14), `Worker · ${worker}`)),
      h("span", { class: "small muted", text: "旧链接兼容：同步任务同时接受 syncId 与 id；作业详情按 job 或 run 定位。" })),
    h("div", { id: "job-poll-slot" }),
    stale ? notice("warn", "旧代次/旧尝试仅只读", attempt.note || "该尝试的句柄已失效，不能从此页执行暂停、恢复或重排空。请打开当前尝试或同步任务处理；读模型保留用于追溯。", {
      testId: "job-stale-notice",
      action: h("div", { class: "row job-notice-actions" },
        trace.links?.currentAttempt ? h("a", { class: "btn small", href: trace.links.currentAttempt, "data-testid": "job-stale-current-link", text: "打开当前尝试" }) : null,
        sync?.id ? h("a", { class: "btn small", href: jobSyncHref(sync.id, { back: currentHash }), text: "打开同步任务" }) : null),
    }) : null,
    trace.syncUnavailableReason ? notice("info", "同步与检查点信息不可读", trace.syncUnavailableReason, { testId: "job-sync-unavailable" }) : null,
    ...renderJobActionNotices(),
    h("div", { class: "job-stat-strip", "data-testid": "job-stat-strip" },
      h("div", { class: "job-stat" }, h("span", { class: "node-stat-label", text: "状态" }), h("strong", {}, h("span", { "data-testid": "job-stat-state", text: `${jobStateLabel(job.state)} · ${job.capability || "—"}` }))),
      h("div", { class: "job-stat" }, h("span", { class: "node-stat-label", text: "尝试 / 代次" }), h("strong", { "data-testid": "job-stat-attempt", text: jobAttemptLabel(attempt) })),
      h("div", { class: "job-stat" }, h("span", { class: "node-stat-label", text: "执行节点" }), h("strong", { "data-testid": "job-stat-workers", text: jobWorkersText(job, trace) })),
      h("div", { class: "job-stat" }, h("span", { class: "node-stat-label", text: "入队时间" }), h("strong", { "data-testid": "job-stat-enqueued", text: `${jobTime(job.enqueuedAtMs)}${job.state === "Pending" && job.waitedMs !== undefined ? ` · 已等待 ${formatDuration(job.waitedMs)}` : ""}` }))),
    h("div", { class: "job-grid" },
      jobTopologyPanel(job, trace),
      jobCheckpointPanel(job, trace),
      jobTablesPanel(job, trace),
      jobLatencyPanel(job, trace),
      jobFailurePanel(job, trace),
      jobActionsPanel(job, trace),
      jobAttemptsPanel(job, trace, backHref),
      jobTimelinePanel(job, trace, backHref),
      jobOperationsPanel(trace))));
  state.jobRenderedSignature = jobSignature(job);
}

/* ------------------------------- Sync ------------------------------- */

/* --------------------------- Data connections --------------------------- */
const CONNECTION_SIDE_LABELS = { source: "数据源（读取）", sink: "写入目标" };
const CONNECTION_CREDENTIAL_LABELS = {
  none: "无凭证", vault: "管理加密密钥库", "worker-alias": "Worker 私有别名",
};
const CONNECTION_HIDDEN_FIELDS = {
  source: new Set(["table", "cdc", "follow_seconds", "state_dir"]),
  sink: new Set(["table_map", "state_dir"]),
};
const CONNECTION_TASK_PARAMETER_FIELDS = ["表名", "增量游标/位点", "表映射", "临时目录", "调度与优先级", "映射确认"];

function canSaveConnection() { return permitted("connections.save"); }
function canTestConnection() { return permitted("connections.test"); }
function canRotateConnection() { return permitted("connections.rotate"); }
function canDeleteConnection() { return permitted("connections.delete"); }
function canCreateSyncTask() { return permitted("syncs.save"); }
function connectionRequestId(prefix) { return `${prefix}-${randomHex(8)}`; }
function connectionSideLabel(side) { return CONNECTION_SIDE_LABELS[side] || side || "—"; }
function connectionCredentialLabel(mode) { return CONNECTION_CREDENTIAL_LABELS[mode] || mode || "—"; }
function connectionPluginKey(plugin) { return plugin && plugin.id ? `${plugin.id}@${plugin.version}` : ""; }
function connectionUnwrap(response) { return response?.result?.resource || response?.result || null; }

function markConnectionDirty() {
  state.connectionDirty = true;
  const save = viewEl.querySelector('[data-testid="connection-save"]');
  if (save) save.disabled = state.connectionBusy || !canSaveConnection();
  const hint = viewEl.querySelector('[data-testid="connection-save-hint"]');
  if (hint) hint.textContent = "有未保存更改；保存后再测试。";
  const test = viewEl.querySelector('[data-testid="connection-test"]');
  if (test) test.disabled = true;
}

function connectionPluginCandidates(side) {
  const wanted = side === "sink" ? "sink" : "source";
  return (state.plugins || [])
    .filter((plugin) => plugin.enabled && plugin.type === wanted)
    .slice()
    .sort((left, right) => pluginDisplayNameByKey(pluginRefKey(left)).localeCompare(pluginDisplayNameByKey(pluginRefKey(right)), "zh-CN")
      || pluginRefKey(left).localeCompare(pluginRefKey(right)));
}

function connectionConfigFields(side, detail) {
  const hidden = CONNECTION_HIDDEN_FIELDS[side] || new Set();
  return (detail?.form?.fields || []).filter((field) => field.component !== "secret-ref" && !hidden.has(field.key));
}

function connectionDefaultConfig(side, detail) {
  const config = {};
  for (const field of connectionConfigFields(side, detail)) {
    if (field.default !== undefined && field.default !== null) config[field.key] = field.default;
    else if (field.component === "number") config[field.key] = 0;
    else config[field.key] = "";
  }
  return config;
}

function connectionFormFromRecord(record) {
  if (!record) {
    return {
      id: null, revision: 0, name: "", side: "source", pluginKey: "", config: {},
      credentialMode: "none", alias: "", secret: "", existingCredential: { mode: "none" },
      previousConfig: null,
    };
  }
  return {
    id: record.id, revision: record.revision || 0, name: record.name || "", side: record.side || "source",
    pluginKey: connectionPluginKey(record.plugin), config: structuredClone(record.config || {}),
    credentialMode: record.credential?.mode || "none",
    alias: record.credential?.mode === "worker-alias" ? (record.credential.ref || "") : "",
    secret: "",
    existingCredential: structuredClone(record.credential || { mode: "none" }),
    previousConfig: structuredClone(record.config || {}),
  };
}

function connectionErrorFor(path) {
  const candidates = [state.connectionFormError, state.connectionTestError];
  if (state.connection?.lastTest?.state === "error" && state.connection.lastTest.error) candidates.push(state.connection.lastTest.error);
  return candidates.filter(Boolean).find((error) => error.path === path || (error.path && String(error.path).startsWith(`${path}/`))) || null;
}

function connectionConfigIssue(key) {
  const path = `/config/${key}`;
  const candidates = [state.connectionFormError, state.connectionTestError];
  if (state.connection?.lastTest?.state === "error" && state.connection.lastTest.error) candidates.push(state.connection.lastTest.error);
  return candidates.filter(Boolean).find((error) => error.path === path || (error.path && String(error.path).startsWith(`${path}/`))) || null;
}

function connectionConfigTestId(key) { return `connection-config-${key}`; }

function connectionFieldIdForPath(path) {
  if (!path) return null;
  if (path === "/name") return "connection-name";
  if (path === "/side") return "connection-side";
  if (path === "/plugin" || String(path).startsWith("/plugin/")) return "connection-plugin";
  if (path === "/credential" || path === "/credential/mode") return "connection-credential-mode";
  if (String(path).startsWith("/credential/alias")) return "connection-credential-alias";
  if (String(path).startsWith("/credential/secret") || path === "/secret") return "connection-credential-secret";
  if (String(path).startsWith("/config/")) {
    const rest = String(path).slice("/config/".length);
    const key = rest.split("/")[0].replace(/~1/g, "/").replace(/~0/g, "~");
    return connectionConfigTestId(key);
  }
  if (path === "/config") return "connection-config-section";
  if (path === "/expectedRevision") return "connection-reload";
  return null;
}

function connectionFieldErrorText(issue, object) {
  if (!issue) return "";
  const guidance = errorGuidance(issue);
  return `${issue.code}${issue.message ? ` · ${issue.message}` : ""} · 对象：${object}；影响：${guidance.impact}；下一步：${guidance.next}`;
}

function connectionFieldError(issue, testId, object) {
  if (!issue) return null;
  return h("div", { class: "field-error", "data-testid": testId, role: "alert", text: connectionFieldErrorText(issue, object) });
}

function connectionWorkerSummary() {
  const online = (state.nodes || []).filter((node) => node.online !== false && node.status !== "offline");
  const known = new Map((state.plugins || []).map((plugin) => [pluginRefKey(plugin), plugin]));
  return online.map((node) => {
    const plugins = (node.resources?.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`)
      .filter((key) => ["source", "sink"].includes(known.get(key)?.type));
    return { id: node.id, plugins };
  }).filter((node) => node.plugins.length);
}

function connectionViewHash(id = null, extras = {}) {
  if (id) return routeHash("connection", { workerId: id, back: extras.back || null });
  return routeHash("connection", { newConnection: true, back: extras.back || null });
}

function stopConnectionsSkeleton() {
  if (state.connectionsSkeletonTimer) { clearTimeout(state.connectionsSkeletonTimer); state.connectionsSkeletonTimer = null; }
  state.connectionsSkeletonVisible = false;
}
function scheduleConnectionsSkeleton() {
  stopConnectionsSkeleton();
  if (state.connectionsLoaded) return;
  state.connectionsSkeletonTimer = setTimeout(() => {
    state.connectionsSkeletonTimer = null;
    if (state.route.view === "connections" && state.connectionsLoading && !state.connectionsLoaded) {
      state.connectionsSkeletonVisible = true;
      render();
    }
  }, SKELETON_DELAY_MS);
}
function stopConnectionSkeleton() {
  if (state.connectionSkeletonTimer) { clearTimeout(state.connectionSkeletonTimer); state.connectionSkeletonTimer = null; }
  state.connectionSkeletonVisible = false;
}
function scheduleConnectionSkeleton() {
  stopConnectionSkeleton();
  state.connectionSkeletonTimer = setTimeout(() => {
    state.connectionSkeletonTimer = null;
    if (state.route.view === "connection" && state.connectionLoading && !state.connection) {
      state.connectionSkeletonVisible = true;
      render();
    }
  }, SKELETON_DELAY_MS);
}
function stopConnectionPoll() {
  if (state.connectionPollTimer) { clearTimeout(state.connectionPollTimer); state.connectionPollTimer = null; }
}
function scheduleConnectionPoll() {
  stopConnectionPoll();
  if (state.route.view !== "connection" || !state.connectionId || state.expired) return;
  if (state.connection?.lastTest?.state !== "pending") return;
  const id = state.connectionId;
  state.connectionPollTimer = setTimeout(async () => {
    state.connectionPollTimer = null;
    if (state.route.view !== "connection" || state.route.connectionId !== id || state.expired) return;
    try {
      const response = await api.connection(id);
      if (state.route.connectionId !== id) return;
      const record = connectionUnwrap(response);
      if (!record) return;
      const wasPending = state.connection?.lastTest?.state === "pending";
      state.connection = record;
      if (!state.connectionDirty) {
        state.connectionForm = connectionFormFromRecord(record);
        state.connectionTestWorker = state.connectionTestWorker || "";
      }
      if (wasPending && record.lastTest?.state === "ok") {
        state.connectionNotice = { tone: "ok", title: "连接测试通过", description: `真实 Worker ${record.lastTest.workerId || "—"} 已完成测试（${formatTime(record.lastTest.testedAtMs)}）。`, testId: "connection-test-notice" };
        state.connectionFocus = "connection-test-result";
      } else if (wasPending && record.lastTest?.state === "error") {
        state.connectionFocus = connectionFieldIdForPath(record.lastTest?.error?.path);
      }
      render();
    } catch (error) {
      state.connectionTestError = error;
      render();
    }
    scheduleConnectionPoll();
  }, 650);
}

async function loadConnections({ quiet = false } = {}) {
  const token = ++state.connectionsLoadToken;
  if (!quiet) {
    state.connectionsLoading = true;
    state.connectionsError = null;
    scheduleConnectionsSkeleton();
  }
  try {
    const response = await api.connections();
    if (token !== state.connectionsLoadToken) return;
    state.connections = response.result.items || [];
    state.connectionsVaultConfigured = Boolean(response.result.vaultConfigured);
    state.connectionsLoaded = true;
    state.connectionsError = null;
  } catch (error) {
    if (token !== state.connectionsLoadToken) return;
    state.connectionsError = error;
    if (!state.connectionsLoaded) state.connections = [];
  } finally {
    if (token === state.connectionsLoadToken) {
      state.connectionsLoading = false;
      stopConnectionsSkeleton();
    }
  }
}

async function loadConnectionsRoute(generation) {
  state.connectionsError = null;
  if (!state.connectionsLoaded) {
    state.connectionsLoading = true;
    scheduleConnectionsSkeleton();
    await loadConnections();
  } else {
    await loadConnections({ quiet: true });
  }
  if (generation !== routeGeneration) return;
}

async function reloadConnections() {
  state.connectionsLoaded = false;
  state.connectionsError = null;
  await Promise.all([loadConnections(), refreshNodes()]);
  render();
}

async function initNewConnectionForm() {
  const form = connectionFormFromRecord(null);
  state.connectionForm = form;
  state.connectionDirty = false;
  state.connectionTestWorker = "";
  const candidates = connectionPluginCandidates(form.side);
  if (candidates.length) {
    form.pluginKey = pluginRefKey(candidates[0]);
    const ref = parsePluginKey(form.pluginKey);
    let detail = null;
    try { detail = ref ? await getPluginDetail(ref) : null; } catch { detail = null; }
    form.config = connectionDefaultConfig(form.side, detail);
  }
}

async function ensureConnectionPluginDetail(pluginKey) {
  if (!pluginKey || state.pluginDetails.has(pluginKey)) return;
  const ref = parsePluginKey(pluginKey);
  if (!ref) return;
  try { await getPluginDetail(ref); } catch { /* rendered as unavailable */ }
}

async function loadConnectionRoute(generation) {
  const id = state.route.connectionId;
  state.connectionNew = Boolean(state.route.newConnection || !id);
  state.connectionError = null;
  state.connectionTestError = null;
  state.connectionActionError = null;
  state.connectionFocus = null;
  if (state.connectionNew) {
    state.connectionId = null;
    state.connection = null;
    state.connectionLoading = false;
    if (!state.connectionsLoaded) {
      await loadConnections({ quiet: true });
      if (generation !== routeGeneration) return;
    }
    if (!state.connectionForm || state.connectionForm.id) await initNewConnectionForm();
    return;
  }
  if (state.connection && state.connection.id === id && state.connectionForm?.id === id) {
    if (!state.connectionDirty) {
      try {
        const response = await api.connection(id);
        if (state.route.connectionId !== id || generation !== routeGeneration) return;
        const record = connectionUnwrap(response);
        if (record) {
          state.connection = record;
          state.connectionForm = connectionFormFromRecord(record);
          await ensureConnectionPluginDetail(state.connectionForm.pluginKey);
        }
      } catch (error) {
        if (state.route.connectionId !== id) return;
        state.connectionError = error;
      }
    }
    return;
  }
  state.connectionId = id;
  state.connection = null;
  state.connectionForm = null;
  state.connectionLoading = true;
  state.connectionDirty = false;
  state.connectionNotice = null;
  scheduleConnectionSkeleton();
  try {
    const response = await api.connection(id);
    if (state.route.connectionId !== id || generation !== routeGeneration) return;
    const record = connectionUnwrap(response);
    if (!record) throw new ApiError({ code: "connection_not_found", message: "连接详情为空。" });
    state.connection = record;
    state.connectionForm = connectionFormFromRecord(record);
    await ensureConnectionPluginDetail(state.connectionForm.pluginKey);
    state.connectionDirty = false;
  } catch (error) {
    if (state.route.connectionId !== id) return;
    state.connectionError = error;
    state.connection = null;
    state.connectionForm = null;
  } finally {
    if (state.route.connectionId === id) {
      state.connectionLoading = false;
      stopConnectionSkeleton();
    }
  }
}

async function reloadConnectionFromServer() {
  const id = state.route.connectionId || state.connectionId;
  if (!id) { go("connections"); return; }
  try {
    const response = await api.connection(id);
    const record = connectionUnwrap(response);
    state.connection = record;
    state.connectionForm = connectionFormFromRecord(record);
    await ensureConnectionPluginDetail(state.connectionForm.pluginKey);
    state.connectionDirty = false;
    state.connectionFormError = null;
    state.connectionTestError = null;
    state.connectionActionError = null;
    state.connectionNotice = { tone: "ok", title: "已重新加载最新连接", description: `当前修订 ${record.revision}；未保存的旧输入已被替换。`, testId: "connection-reloaded" };
    render();
  } catch (error) {
    state.connectionFormError = error;
    render();
  }
}

function connectionPayload() {
  const form = state.connectionForm;
  const pluginRef = parsePluginKey(form.pluginKey);
  const payload = {
    name: (form.name || "").trim(),
    side: form.side,
    plugin: pluginRef,
    config: structuredClone(form.config || {}),
    credential: { mode: form.credentialMode },
    requestId: connectionRequestId(form.id ? "connupdate" : "conncreate"),
  };
  if (form.id) { payload.id = form.id; payload.expectedRevision = form.revision; }
  if (form.credentialMode === "worker-alias") payload.credential.alias = (form.alias || "").trim();
  if (form.credentialMode === "vault" && form.secret) payload.credential.secret = form.secret;
  return payload;
}

function connectionLocalValidation() {
  const form = state.connectionForm;
  if (!(form.name || "").trim()) return { code: "required_field", kind: "invalid", path: "/name", message: "请输入连接名称" };
  if (!form.pluginKey) return { code: "required_field", kind: "invalid", path: "/plugin", message: "请选择连接使用的插件" };
  if (form.credentialMode === "worker-alias" && !(form.alias || "").trim()) {
    return { code: "required_field", kind: "invalid", path: "/credential/alias", message: "请输入 Worker 私有别名" };
  }
  if (form.credentialMode === "vault" && !form.secret && form.existingCredential?.mode !== "vault") {
    return { code: "required_field", kind: "invalid", path: "/credential/secret", message: "请输入要写入受控密钥引用的密钥值" };
  }
  return null;
}

async function saveConnection({ thenTest = false } = {}) {
  if (state.connectionBusy) return;
  if (!canSaveConnection()) return;
  const form = state.connectionForm;
  if (!form) return;
  const local = connectionLocalValidation();
  state.connectionFormError = local;
  state.connectionActionError = null;
  state.connectionNotice = null;
  if (local) {
    state.connectionFocus = connectionFieldIdForPath(local.path);
    render();
    return;
  }
  state.connectionBusy = true;
  state.connectionFormError = null;
  render();
  const payload = connectionPayload();
  const update = Boolean(form.id);
  try {
    const response = await api.saveConnection(payload, update);
    const record = connectionUnwrap(response);
    if (!record) throw new ApiError({ code: "invalid_response", message: "保存连接未返回连接记录。" });
    state.connection = record;
    state.connectionId = record.id;
    state.connectionNew = false;
    state.connectionForm = connectionFormFromRecord(record);
    state.connectionDirty = false;
    state.connectionFormError = null;
    state.connectionTestError = null;
    state.connectionActionError = null;
    state.connectionNotice = { tone: "ok", title: update ? "连接更改已保存" : "连接已保存", description: `修订 ${record.revision}；密钥值不会回显。`, testId: "connection-saved" };
    if (!update) history.replaceState(history.state, "", connectionViewHash(record.id, { back: state.route.back }));
    state.route = parseRoute();
    state.connectionNew = false;
    if (thenTest) {
      state.connectionBusy = false;
      render();
      await runConnectionTest();
      return;
    }
  } catch (error) {
    state.connectionFormError = error;
    state.connectionFocus = connectionFieldIdForPath(error.path) || (error.code === "connection_revision_conflict" ? "connection-reload" : null);
  } finally {
    state.connectionBusy = false;
    render();
  }
}

async function runConnectionTest({ keepBusy = false } = {}) {
  if (!state.connectionId || state.connectionBusy) return;
  if (!canTestConnection()) return;
  if (state.connectionDirty) {
    state.connectionNotice = { tone: "warn", title: "请先保存更改再测试", description: "测试会使用服务端已保存的连接配置；未保存的修改不会被发送。", testId: "connection-test-dirty" };
    render();
    return;
  }
  if (!keepBusy) state.connectionBusy = true;
  const id = state.connectionId;
  state.connectionTestError = null;
  state.connectionActionError = null;
  state.connectionNotice = null;
  render();
  try {
    const response = await api.testConnection(id, {
      workerId: state.connectionTestWorker || undefined,
      requestId: connectionRequestId("conntest"),
    });
    if (state.route.connectionId !== id && !state.connectionNew) { state.connectionBusy = false; return; }
    const record = connectionUnwrap(response);
    if (!record) throw new ApiError({ code: "invalid_response", message: "连接测试未返回连接记录。" });
    state.connection = record;
    if (!state.connectionDirty) {
      state.connectionForm = connectionFormFromRecord(record);
    }
    if (record.lastTest?.state === "ok") {
      state.connectionFocus = "connection-test-result";
    } else if (record.lastTest?.state === "error") {
      state.connectionFocus = connectionFieldIdForPath(record.lastTest?.error?.path) || "connection-test-result";
    }
  } catch (error) {
    state.connectionTestError = error;
    state.connectionFocus = connectionFieldIdForPath(error.path) || "connection-test-result";
  } finally {
    state.connectionBusy = false;
    render();
    scheduleConnectionPoll();
  }
}

function connectionTestStateBadge(test) {
  if (!test) return h("span", { class: "badge muted", "data-testid": "connection-test-badge", text: "尚未测试" });
  if (test.state === "pending") return h("span", { class: "badge info", "data-testid": "connection-test-badge" }, h("span", { class: "spin" }), "测试中…");
  if (test.state === "ok") return h("span", { class: "badge ok", "data-testid": "connection-test-badge" }, icon("check", 13), "测试通过");
  return h("span", { class: "badge error", "data-testid": "connection-test-badge" }, icon("warning", 13), "测试失败");
}

function connectionTestResultNode(record) {
  const test = record?.lastTest;
  if (!test) {
    return notice("info", "尚未测试连接", "保存后点击“测试连接”，Studio 会在合格的真实 Worker 上运行只读插件探针；没有合格 Worker 时不会伪造节点或时间。", { testId: "connection-test-empty" });
  }
  if (test.state === "pending") {
    return h("div", { class: "notice info", "data-testid": "connection-test-pending", role: "status" },
      h("span", { class: "spin" }),
      h("div", { class: "grow" }, h("strong", { text: "正在真实 Worker 上执行连接测试…" }),
        h("div", { class: "small", text: `Worker ${test.workerId || "—"} · 作业 ${test.jobId || "—"} · 已提交 ${formatTime(test.startedAtMs)}` })));
  }
  const worker = test.workerId || "—";
  const facts = h("dl", { class: "kv connection-test-facts" },
    h("dt", { text: "真实 Worker" }), h("dd", {}, test.workerId
      ? h("a", { class: "mono", href: routeHash("node", { workerId: test.workerId, back: location.hash || connectionViewHash(record.id) }), "data-testid": "connection-test-worker", text: worker })
      : h("span", { "data-testid": "connection-test-worker", text: worker })),
    h("dt", { text: "完成时间" }), h("dd", { "data-testid": "connection-test-time", text: test.testedAtMs ? `${formatTime(test.testedAtMs)}（${formatRelative(test.testedAtMs)}）` : "—" }),
    h("dt", { text: "耗时" }), h("dd", { text: test.durationMs != null ? `${test.durationMs} ms` : "—" }),
    h("dt", { text: "只读操作" }), h("dd", { class: "mono", text: test.operation === "discover" ? "discover（读取字段/目录）" : "test（只读连接检查）" }));
  if (test.state === "ok") {
    return h("div", { class: "connection-test-result ok", "data-testid": "connection-test-result" },
      h("div", { class: "row" }, icon("check", 20), h("strong", { text: "连接测试通过" })),
      h("div", { class: "small", text: test.summary || "连接测试通过；以下为真实 Worker 返回的有界结果摘要。" }),
      facts,
      test.result ? h("details", { class: "connection-test-details" },
        disclosureSummary({ text: "查看测试结果摘要" }),
        h("pre", { "data-testid": "connection-test-summary-json", text: JSON.stringify(test.result, null, 2) })) : null);
  }
  const rawError = test.error || {};
  const error = new ApiError({ code: rawError.code || "test_failed", kind: "failed", path: rawError.path || null, message: rawError.message || "连接测试失败" });
  return h("div", { class: "connection-test-result error", "data-testid": "connection-test-result" },
    errorNotice(error, {
      title: "连接测试失败",
      testId: "connection-test-error",
      object: `连接 ${record.id} 的真实 Worker 测试（${worker}）`,
      impact: "测试作业在真实 Worker 上失败；未建立受信任连接，未读取或写入业务数据。",
    }),
    facts);
}

function connectionTestCard(record) {
  const eligible = record?.eligibleWorkers || [];
  const busy = state.connectionBusy;
  const card = h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-test-card" },
    h("div", { class: "row between" }, h("h2", {}, icon("activity", 20), "真实 Worker 测试"), connectionTestStateBadge(record?.lastTest)));
  if (state.connectionTestError) {
    card.appendChild(errorNotice(state.connectionTestError, {
      title: "无法完成连接测试",
      testId: "connection-test-result",
      object: `连接 ${record.id} 的测试请求`,
      impact: "测试请求未完成；没有产生新的成功测试记录，已有连接配置保持不变。",
      next: state.connectionTestError.code === "no_eligible_worker" ? "到集群节点确认 Worker 在线并获授权运行该插件后重试。" : null,
    }));
  } else {
    card.appendChild(connectionTestResultNode(record));
  }
  if (eligible.length) {
    const select = h("select", {
      class: "input", id: "connection-test-worker", "data-testid": "connection-test-worker",
      "aria-label": "选择测试 Worker", value: state.connectionTestWorker || "",
      onChange: (event) => { state.connectionTestWorker = event.target.value; render(); },
    }, h("option", { value: "", text: `自动选择合格 Worker（${eligible.map((worker) => worker.id).join("、")}）` }),
    ...eligible.map((worker) => h("option", { value: worker.id, selected: state.connectionTestWorker === worker.id, text: worker.id })));
    card.appendChild(h("div", { class: "field" },
      h("label", { for: "connection-test-worker", text: "测试 Worker（合格 = 在线且已注册/授权该插件）" }), select));
  } else {
    card.appendChild(notice("warn", "暂无合格 Worker", "当前没有在线且注册并获授权运行该连接插件的 Worker。请先到集群节点确认 Worker 在线并完成插件授权；测试不会伪造节点或时间。", {
      testId: "connection-no-eligible-workers",
      action: h("a", { class: "btn small", href: "#/nodes", "data-testid": "connection-check-nodes" }, icon("dns", 14), "检查集群节点"),
    }));
  }
  const testDisabled = busy || state.connectionDirty || !canTestConnection() || !record;
  card.appendChild(h("div", { class: "actions-row" },
    h("button", { class: "btn primary", type: "button", "data-testid": "connection-test", disabled: testDisabled, onClick: () => { void runConnectionTest(); } },
      icon(busy ? "refresh" : "play", 16), busy ? "正在测试…" : "测试连接"),
    state.connectionDirty ? h("span", { class: "small muted", "data-testid": "connection-test-dirty-hint", text: "有未保存更改：请先保存，再测试已保存的配置。" }) : null,
    !canTestConnection() ? h("span", { class: "small muted", "data-testid": "connection-test-readonly", text: "当前身份不能提交测试作业。" }) : null));
  return card;
}

function connectionConfigField(side, field) {
  const form = state.connectionForm;
  const config = form.config;
  const raw = config[field.key] !== undefined && config[field.key] !== null
    ? config[field.key] : (field.default !== undefined && field.default !== null ? field.default : "");
  const issue = connectionConfigIssue(field.key);
  const testId = connectionConfigTestId(field.key);
  const disabled = !canSaveConnection();
  let input;
  if (field.component === "select") {
    const choices = field.options || [];
    input = h("select", {
      class: "input", id: testId, "data-testid": testId, disabled, "aria-invalid": issue ? "true" : "false",
      onChange: (event) => { markConnectionDirty(); config[field.key] = event.target.value; },
    }, !choices.includes(String(raw)) ? h("option", { value: String(raw), selected: true, text: raw === "" ? "请选择…" : String(raw) }) : null,
    ...choices.map((option) => h("option", { value: option, selected: String(raw) === option, text: option })));
  } else if (field.component === "number") {
    input = h("input", {
      class: "input", type: "number", id: testId, "data-testid": testId, value: raw, disabled,
      "aria-invalid": issue ? "true" : "false",
      onInput: (event) => {
        markConnectionDirty();
        const value = event.target.value;
        config[field.key] = value === "" ? "" : Number(value);
      },
    });
  } else {
    input = h("input", {
      class: "input", type: "text", id: testId, "data-testid": testId, value: raw, disabled,
      "aria-invalid": issue ? "true" : "false",
      onInput: (event) => { markConnectionDirty(); config[field.key] = event.target.value; },
    });
  }
  return h("div", { class: `field ${issue ? "invalid" : ""}` },
    h("label", { for: testId }, field.label || field.key, field.required ? h("span", { class: "req", title: "必填", text: "*" }) : null),
    input,
    connectionFieldError(issue, `${testId}-error`, `连接配置字段 ${field.key}`));
}

function connectionCredentialSection(record) {
  const form = state.connectionForm;
  const vaultConfigured = record?.vaultConfigured ?? state.connectionsVaultConfigured ?? false;
  const disabled = !canSaveConnection();
  const section = h("section", { class: "connection-credential", "data-testid": "connection-credential-section" },
    h("div", { class: "section-title" }, h("h3", {}, icon("key", 18), "受控密钥引用"), h("span", { class: "badge muted", text: connectionCredentialLabel(form.credentialMode) })));
  section.appendChild(h("p", { class: "small muted", "data-testid": "connection-credential-note" },
    "受控密钥引用与任务参数分离：可复用连接保存主机、端口、库名等非敏感配置；密码/令牌/私钥只写入下面三种受控引用之一，不会进入连接记录、任务、审计或日志。表名、游标、映射与调度属于任务参数，请在同步任务中设置。"));
  const modes = [
    ["none", "无凭证", "连接自身不需要密钥（例如仅测试只读目录或使用外部认证）；不保存任何密钥。"],
    ["worker-alias", "Worker 私有别名", "只保存别名名称；实际密钥由 Worker 管理员放在 Worker 受控文件/配置中，Coordinator 不接触密钥值。"],
    ["vault", "管理加密密钥库", vaultConfigured ? "密钥写入 Coordinator 的 AES-256-GCM 管理密钥库（connection.<id>），只写不回显；读取/轮换需管理员权限。" : "当前 Coordinator 未配置 management.vault/key 文件，vault 模式不可用；请先由管理员配置密钥库或改用 Worker 私有别名。"],
  ];
  const modeGroup = h("div", { class: "connection-credential-modes", role: "radiogroup", "aria-label": "受控凭证引用模式", "data-testid": "connection-credential-mode" });
  for (const [mode, title, description] of modes) {
    const unavailable = mode === "vault" && !vaultConfigured && form.existingCredential?.mode !== "vault";
    modeGroup.appendChild(h("label", { class: `connection-mode-card ${form.credentialMode === mode ? "active" : ""} ${unavailable ? "disabled" : ""}` },
      h("input", {
        type: "radio", name: "connection-credential-mode", value: mode, checked: form.credentialMode === mode,
        disabled: disabled || unavailable, "data-testid": `connection-credential-${mode}`,
        onChange: () => { state.connectionDirty = true; form.credentialMode = mode; render(); },
      }),
      h("div", {}, h("strong", { text: title }), h("p", { class: "small muted", text: description }))));
  }
  section.appendChild(modeGroup);
  const modeIssue = connectionErrorFor("/credential/mode") || (connectionErrorFor("/credential")?.path === "/credential" ? connectionErrorFor("/credential") : null);
  if (modeIssue) section.appendChild(connectionFieldError(modeIssue, "connection-credential-mode-error", "受控凭证引用模式"));
  if (form.credentialMode === "worker-alias") {
    const aliasIssue = connectionErrorFor("/credential/alias");
    section.appendChild(h("div", { class: `field ${aliasIssue ? "invalid" : ""}` },
      h("label", { for: "connection-credential-alias" }, "Worker 私有别名", h("span", { class: "req", title: "必填", text: "*" })),
      h("input", {
        class: "input", id: "connection-credential-alias", "data-testid": "connection-credential-alias",
        type: "text", maxlength: "64", value: form.alias, disabled, autocomplete: "off", spellcheck: "false",
        "aria-invalid": aliasIssue ? "true" : "false", placeholder: "例如 orders.readonly（Worker 受控配置中的别名）",
        onInput: (event) => { markConnectionDirty(); form.alias = event.target.value; },
      }),
      connectionFieldError(aliasIssue, "connection-credential-alias-error", "Worker 私有别名")));
  } else if (form.credentialMode === "vault") {
    const secretIssue = connectionErrorFor("/credential/secret") || connectionErrorFor("/secret");
    const hasExisting = form.existingCredential?.mode === "vault";
    if (hasExisting) {
      section.appendChild(h("div", { class: "notice info", "data-testid": "connection-vault-existing" },
        icon("shield", 18),
        h("div", {}, h("strong", { text: "密钥已保存（受控引用，不回显）" }),
          h("div", { class: "small", text: `引用 ${form.existingCredential.ref || "—"} · 版本 ${form.existingCredential.version ?? "—"} · 最近轮换 ${form.existingCredential.rotatedAtMs ? formatTime(form.existingCredential.rotatedAtMs) : "—"}。留空将保留现有密钥；输入新值将替换旧密钥。` }))));
    }
    section.appendChild(h("div", { class: `field ${secretIssue ? "invalid" : ""}` },
      h("label", { for: "connection-credential-secret" }, hasExisting ? "新密钥值（可选；留空保留现有密钥）" : "密钥值（只写不回显）", hasExisting ? null : h("span", { class: "req", title: "必填", text: "*" })),
      h("input", {
        class: "input", id: "connection-credential-secret", "data-testid": "connection-credential-secret",
        type: "password", value: form.secret, disabled, autocomplete: "new-password", spellcheck: "false",
        "aria-invalid": secretIssue ? "true" : "false",
        placeholder: hasExisting ? "留空保持现有密钥；不会回填明文" : "输入密钥值；保存后不再显示",
        onInput: (event) => { markConnectionDirty(); form.secret = event.target.value; },
      }),
      connectionFieldError(secretIssue, "connection-credential-secret-error", "受控密钥值"),
      h("div", { class: "small muted", text: "密钥只随保存请求发送到 Coordinator 并写入管理密钥库；不会写入连接记录、同步任务、审计、操作结果或浏览器回填。" })));
  } else {
    section.appendChild(h("p", { class: "small muted", "data-testid": "connection-credential-none-note", text: "不使用凭证引用；请确保连接配置中没有任何密码、令牌或私钥，且目标插件无需凭证即可连接。" }));
  }
  return section;
}

function connectionMetaCard(record) {
  const form = state.connectionForm;
  const credential = record.credential || {};
  return h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-meta-card" },
    h("h2", {}, icon("shield", 20), "受控引用与修订"),
    h("dl", { class: "kv" },
      h("dt", { text: "连接 ID" }), h("dd", { class: "mono", text: record.id }),
      h("dt", { text: "方向" }), h("dd", { "data-testid": "connection-meta-side", text: connectionSideLabel(record.side) }),
      h("dt", { text: "凭证模式" }), h("dd", { "data-testid": "connection-meta-credential", text: connectionCredentialLabel(credential.mode) }),
      h("dt", { text: "引用" }), h("dd", { class: "mono", "data-testid": "connection-meta-ref", text: credential.ref || "—" }),
      credential.mode === "vault" ? h("dt", { text: "密钥版本" }) : null,
      credential.mode === "vault" ? h("dd", { "data-testid": "connection-meta-version", text: String(credential.version ?? "—") }) : null,
      h("dt", { text: "当前修订" }), h("dd", { "data-testid": "connection-meta-revision", text: String(record.revision) }),
      h("dt", { text: "最后更新" }), h("dd", { text: `${formatTime(record.updatedAtMs)} · ${record.updatedBy || "—"}` }),
      h("dt", { text: "密钥库" }), h("dd", { text: record.vaultConfigured ? "已配置（vault 模式可用）" : "未配置（vault 模式不可用）" })),
    h("p", { class: "small muted", text: `任务参数（${CONNECTION_TASK_PARAMETER_FIELDS.join("、")}）不保存在连接中；连接只固定可复用的非敏感配置与受控引用。` }));
}

function connectionReferencesCard(record) {
  const currentHash = location.hash || connectionViewHash(record.id);
  const card = h("section", { class: "card card-pad stack connection-refs-card", "data-testid": "connection-references-card" },
    h("div", { class: "row between" },
      h("h2", {}, icon("workflow", 20), "被哪些任务引用"),
      h("span", { class: "badge", "data-testid": "connection-reference-count", text: `${record.referenceCount ?? 0} 处引用` })));
  const refs = record.references || [];
  if (!refs.length) {
    card.appendChild(h("div", { class: "empty-inline", "data-testid": "connection-references-empty" },
      h("p", { class: "muted", text: "尚未被任何同步任务引用。创建任务时在向导第 1 步选择此连接，即可复用非敏感配置并保持密钥引用。" }),
      canCreateSyncTask()
        ? h("a", { class: "btn primary", href: routeHash("sync", { newSync: true, ...(record.side === "source" ? { sourceConn: record.id } : { targetConn: record.id }) }), "data-testid": "connection-create-task" }, icon("add", 16), "用此连接创建首个任务")
        : h("span", { class: "small muted", "data-testid": "connection-create-task-denied", text: "当前身份不能创建同步任务；请由管理员或运维员创建后引用。" })));
    return card;
  }
  const table = h("table", { class: "data-table connection-ref-table", "data-testid": "connection-references" },
    h("thead", {}, h("tr", {}, ...["任务", "角色", "状态", "表", "工作节点", "固定修订", "最后作业"].map((title) => h("th", { text: title })))),
    h("tbody", {}, ...refs.map((reference) => h("tr", { "data-testid": `connection-reference-${reference.syncId}-${reference.role}` },
      h("td", {}, h("a", { href: routeHash("sync", { syncId: reference.syncId, back: currentHash }), "data-testid": `connection-reference-link-${reference.syncId}`, text: reference.name || reference.syncId }),
        h("div", { class: "mono small muted", text: reference.syncId })),
      h("td", { text: reference.role === "target" ? "写入目标" : "来源" }),
      h("td", {}, h("span", { class: `badge ${syncStatusTone(reference.status)}`, text: syncStatusLabel(reference.status) })),
      h("td", { class: "mono", text: reference.table || (reference.group ? "（多表）" : "—") }),
      h("td", {}, reference.workerId
        ? h("a", { class: "mono", href: routeHash("node", { workerId: reference.workerId, back: currentHash }), text: reference.workerId })
        : h("span", { class: "muted", text: reference.group ? "动态选择" : "—" })),
      h("td", {}, h("span", { class: `badge ${reference.stale ? "warn" : "muted"}`, "data-testid": `connection-reference-revision-${reference.syncId}-${reference.role}`, text: `r${reference.connectionRevision}${reference.stale ? ` · 连接已到 r${reference.currentRevision}（任务仍用保存时配置）` : " · 最新"}` })),
      h("td", {}, reference.lastJobId
        ? h("a", { class: "mono", href: routeHash("job", { jobId: reference.lastJobId, back: currentHash }), "data-testid": `connection-reference-job-${reference.syncId}`, text: reference.lastJobId })
        : h("span", { class: "muted", text: "—" }))))));
  card.appendChild(h("div", { class: "table-wrap" }, table));
  if (record.referencesTruncated) card.appendChild(h("p", { class: "small muted", text: `仅显示前 ${refs.length} 处引用；删除拦截仍检查全部引用。` }));
  if (canCreateSyncTask()) {
    card.appendChild(h("div", { class: "actions-row" },
      h("a", { class: "btn", href: routeHash("sync", { newSync: true, ...(record.side === "source" ? { sourceConn: record.id } : { targetConn: record.id }) }), "data-testid": "connection-create-task" }, icon("add", 16), "用此连接创建新任务")));
  }
  return card;
}

function connectionRelatedWorkersCard(record) {
  const workers = record.relatedWorkers || [];
  const currentHash = location.hash || connectionViewHash(record.id);
  const card = h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-related-workers" },
    h("h2", {}, icon("dns", 20), "相关 Worker"),
    workers.length
      ? h("div", { class: "chip-list" }, ...workers.map((worker) => h("a", {
        class: "badge info connection-worker-chip", href: routeHash("node", { workerId: worker.id, back: currentHash }),
        "data-testid": `connection-related-worker-${worker.id}`, title: "查看 Worker 详情",
      }, icon("dns", 13), h("span", { class: "mono", text: worker.id }),
      worker.lastTest ? h("span", { text: " · 测试" }) : null,
      worker.taskCount ? h("span", { text: ` · ${worker.taskCount} 任务` }) : null,
      worker.eligible ? h("span", { text: " · 合格" }) : null)))
      : h("p", { class: "muted small", "data-testid": "connection-related-workers-empty", text: "尚无关联 Worker。保存后测试连接会记录真实 Worker；任务引用后会按工作节点汇总。" }));
  return card;
}

function connectionActionCard(record) {
  const card = h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-actions-card" },
    h("h2", {}, icon("tune", 20), "维护操作"));
  const vaultMode = record.credential?.mode === "vault";
  if (!vaultMode) {
    card.appendChild(h("p", { class: "small muted", "data-testid": "connection-rotate-unavailable", text: record.credential?.mode === "worker-alias"
      ? "Worker 私有别名不在此轮换：由该 Worker 管理员在受控文件/配置中更新别名对应的密钥。"
      : "当前连接没有 vault 受控密钥可轮换。" }));
  }
  card.appendChild(h("div", { class: "actions-row" },
    h("button", { class: "btn", type: "button", "data-testid": "connection-rotate", disabled: !vaultMode || state.connectionBusy || !canRotateConnection(), onClick: () => { void rotateConnectionFlow(); } },
      icon("key", 16), "轮换密钥"),
    h("button", { class: "btn danger", type: "button", "data-testid": "connection-delete", disabled: state.connectionBusy || !canDeleteConnection(), onClick: () => { void deleteConnectionFlow(); } },
      icon("delete", 16), "删除连接")));
  if (!canRotateConnection() || !canDeleteConnection()) {
    card.appendChild(h("p", { class: "small muted", "data-testid": "connection-admin-only-note", text: "轮换密钥与删除连接仅管理员可执行；当前身份保留只读/保存测试权限，服务端同样校验。" }));
  }
  return card;
}

function renderConnectionDetailSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line ${width}`, "aria-hidden": "true" });
  return h("section", { class: "stack connection-skeleton", "data-testid": "connection-skeleton", role: "status", "aria-label": "正在加载数据连接", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载数据连接" }),
    h("div", { class: "page-head skeleton-page-head", "aria-hidden": "true" },
      h("div", {}, h("span", { class: "skeleton-block skeleton-line sk-w-35 skeleton-title" }), line("sk-w-55"))),
    h("div", { class: "connection-layout", "aria-hidden": "true" },
      h("div", { class: "stack" },
        h("section", { class: "card card-pad stack connection-skeleton-card" },
          h("div", { class: "row" }, h("span", { class: "skeleton-block skeleton-icon" }), line("sk-w-30")),
          h("div", { class: "form-grid" }, ...[0, 1, 2, 3].map(() => h("div", { class: "field" }, line("sk-w-40"), h("span", { class: "skeleton-block skeleton-input" })))),
          h("div", { class: "row" }, h("span", { class: "skeleton-block skeleton-btn" }), h("span", { class: "skeleton-block skeleton-btn" }))),
        h("section", { class: "card card-pad stack connection-skeleton-card" },
          line("sk-w-35"), line("sk-w-80"), line("sk-w-65"))),
      h("div", { class: "stack" },
        h("section", { class: "card card-pad stack connection-skeleton-card" }, line("sk-w-45"), line("sk-w-85"), line("sk-w-70"), line("sk-w-55")),
        h("section", { class: "card card-pad stack connection-skeleton-card" }, line("sk-w-45"), line("sk-w-80"), line("sk-w-60")))));
}

function renderConnectionsSkeleton() {
  const line = (width) => h("span", { class: `skeleton-block skeleton-line ${width}`, "aria-hidden": "true" });
  const rows = [];
  for (let index = 0; index < 4; index += 1) {
    rows.push(h("div", { class: "connection-card connection-skeleton-row", "aria-hidden": "true" },
      h("span", { class: "skeleton-block skeleton-icon" }),
      h("div", { class: "connection-card-copy" },
        h("div", { class: "row" }, line("sk-w-35"), line("sk-w-15")),
        line("sk-w-55"), h("div", { class: "row" }, line("sk-w-25"), line("sk-w-25"), line("sk-w-20"))),
      h("span", { class: "skeleton-block skeleton-btn" })));
  }
  return h("section", { class: "connection-list connection-skeleton-list", "data-testid": "connections-skeleton", role: "status", "aria-label": "正在加载数据连接", "aria-busy": "true" },
    h("span", { class: "sr-only", text: "正在加载数据连接" }),
    h("div", { "aria-hidden": "true" }, ...rows));
}

function connectionListRow(item) {
  const test = item.lastTest;
  const href = connectionViewHash(item.id, { back: "#/connections" });
  const plugin = item.plugin || {};
  return h("article", { class: "connection-card", "data-testid": `connection-card-${item.id}`, "data-side": item.side },
    h("span", { class: "connection-icon", "aria-hidden": "true" }, icon(item.side === "sink" ? "play" : "database", 20)),
    h("div", { class: "connection-card-copy" },
      h("div", { class: "row between connection-card-head" },
        h("div", { class: "row" },
          h("a", { class: "connection-name", href, "data-testid": `connection-link-${item.id}` }, h("strong", { text: item.name }), h("span", { class: "mono small muted", text: item.id })),
          h("span", { class: "badge info", "data-testid": `connection-side-${item.id}`, text: connectionSideLabel(item.side) })),
        connectionTestStateBadge(test)),
      h("div", { class: "small muted connection-plugin-line" },
        h("span", { class: "mono", text: `${plugin.id || "—"}@${plugin.version || "—"}` }),
        item.category ? h("span", { text: ` · ${item.category}` }) : null,
        h("span", { text: ` · ${connectionCredentialLabel(item.credential?.mode)}` })),
      h("div", { class: "row small connection-card-facts" },
        test?.state === "ok" ? h("span", { "data-testid": `connection-worker-${item.id}` }, icon("dns", 13), ` ${test.workerId || "—"} · ${formatTime(test.testedAtMs)}`) : null,
        test?.state === "error" ? h("span", { class: "muted" }, icon("warning", 13), ` ${test.error?.code || "test_failed"}`) : null,
        h("span", { "data-testid": `connection-refcount-${item.id}` }, icon("workflow", 13), ` ${item.referenceCount ?? 0} 处引用`),
        h("span", { class: "muted" }, `修订 ${item.revision}`))),
    h("a", { class: "btn", href, "data-testid": `connection-open-${item.id}` }, "查看", icon("next", 14)));
}

function renderConnections() {
  const loading = state.connectionsLoading && !state.connectionsLoaded;
  const canCreate = canSaveConnection();
  const header = h("div", { class: "page-head", "data-testid": "connections-head" },
    h("div", {},
      h("h1", { text: "数据连接" }),
      h("p", { class: "page-subtitle", text: "复用连接配置、受控密钥引用与任务参数分开管理：连接保存非敏感配置与凭证引用；表、映射与调度属于任务参数。" })),
    h("div", { class: "head-actions" },
      h("button", { type: "button", class: "icon-button", title: "刷新数据连接", "aria-label": "刷新数据连接", "data-testid": "connections-refresh", onClick: () => { void reloadConnections(); } }, icon("refresh")),
      h("a", { class: "btn primary", href: connectionViewHash(null), "data-testid": "connection-new", "aria-disabled": canCreate ? "false" : "true", onClick: (event) => { if (!canCreate) event.preventDefault(); } }, icon("add", 16), "新建连接")));
  viewEl.appendChild(header);
  if (!canCreate) {
    viewEl.appendChild(h("div", { class: "notice info", "data-testid": "connections-readonly" }, icon("info", 18),
      h("div", {}, "当前身份可查看连接与引用，但不能保存、测试、轮换或删除连接；服务端按同一角色拒绝写操作。")));
  }
  viewEl.appendChild(h("div", { id: "connections-notice-slot", class: "syncs-notice-slot", hidden: true }));
  const region = h("div", { class: "connections-region", "data-testid": "connections-view", "aria-busy": loading ? "true" : "false" });
  viewEl.appendChild(region);
  if (loading) {
    if (state.connectionsSkeletonVisible) region.appendChild(renderConnectionsSkeleton());
    return;
  }
  if (state.connectionsError && !state.connectionsLoaded) {
    region.appendChild(errorNotice(state.connectionsError, {
      title: "读取数据连接失败",
      testId: "connections-error",
      object: "数据连接列表",
      impact: "连接列表未更新，未修改任何连接或任务。",
      next: "确认 Coordinator 与当前会话可用后重试。",
      retry: () => { void reloadConnections(); },
    }));
    return;
  }
  if (state.connectionsError) {
    region.appendChild(errorNotice(state.connectionsError, {
      title: "刷新数据连接失败，已保留上次结果", testId: "connections-refresh-error",
      object: "数据连接列表", retry: () => { void reloadConnections(); },
    }));
  }
  if (!state.connections.length) {
    const readyWorkers = connectionWorkerSummary();
    region.appendChild(h("section", { class: "card empty-state connection-empty", "data-testid": "connections-empty" },
      h("div", { class: "empty-icon" }, icon("link", 28)),
      h("h2", { text: "还没有数据连接" }),
      h("p", { text: "先把可复用的连接配置保存下来，再在真实 Worker 上测试；保存后可以直接创建首个同步任务并复用该连接。" }),
      h("ol", { class: "connection-onboarding", "data-testid": "connections-onboarding" },
        h("li", {}, h("strong", { text: "创建首个连接" }), h("span", { text: "填写名称、方向、插件与非敏感配置；密码/令牌放进受控密钥引用。" })),
        h("li", {}, h("strong", { text: "在真实 Worker 上测试" }), h("span", { text: "提交只读插件探针，记录真实 Worker 与完成时间；可先测试再保存。" })),
        h("li", {}, h("strong", { text: "保存并创建首个任务" }), h("span", { text: "进入同步向导预选该连接；任务固定保存时的连接修订，不改写密钥。" }))),
      readyWorkers.length
        ? h("div", { class: "notice info", "data-testid": "connections-ready-workers" },
          icon("dns", 18),
          h("div", {},
            h("strong", { text: `已有 ${readyWorkers.length} 台 Worker 可运行连接插件：` }),
            readyWorkers.map((worker) => worker.id).join("、")))
        : h("div", { class: "notice warn", "data-testid": "connections-no-workers" },
          icon("warning", 18),
          h("div", { class: "grow" },
            h("strong", { text: "当前没有合格 Worker" }),
            h("div", { class: "small", text: "没有在线 Worker 注册并获授权运行连接器插件。请先到集群节点确认 Worker 在线，并检查插件安装/授权；仍可先创建连接，但测试需要合格 Worker。" })),
          h("a", { class: "btn small", href: "#/nodes", "data-testid": "connections-check-nodes" }, icon("dns", 14), "检查集群节点")),
      h("div", { class: "actions" },
        canCreate
          ? h("a", { class: "btn primary", href: connectionViewHash(null), "data-testid": "connection-new-empty" }, icon("add", 16), "创建首个连接")
          : h("span", { class: "small muted", "data-testid": "connection-new-empty-denied", text: "当前身份不能创建连接；请由管理员或运维员创建。" }))));
    return;
  }
  region.appendChild(h("div", { class: "connection-list", "data-testid": "connection-list" }, ...state.connections.map(connectionListRow)));
  region.appendChild(h("p", { class: "small muted connection-list-note", text: "连接列表只展示非敏感配置摘要、受控引用元数据与真实测试结果；不存在密钥回显。刷新与测试结果均来自 Coordinator/Worker。" }));
}

function renderConnection() {
  if (state.connectionNew) {
    if (!state.connectionForm) {
      viewEl.append(h("section", { class: "loading-card" }, h("h1", { text: "正在准备新建连接…" })));
      return;
    }
    renderConnectionView(null);
    return;
  }
  if (state.connectionError && !state.connection) {
    viewEl.appendChild(h("div", { class: "page-head" },
      h("div", {}, h("h1", { text: "数据连接" }), h("p", { class: "page-subtitle", text: `连接 ${state.route.connectionId || "—"}` })),
      h("div", { class: "head-actions" }, backLink(state.route.back || "#/connections", "connection-back", state.route.back ? "返回上一页" : "返回数据连接"))));
    viewEl.appendChild(errorNotice(state.connectionError, {
      title: "无法读取数据连接",
      testId: "connection-load-error",
      object: `数据连接 ${state.route.connectionId || "—"}`,
      impact: "未读取到连接配置、引用或测试结果；未修改任何数据。",
      next: state.connectionError.code === "resource_not_found" ? "返回数据连接列表核对连接 ID 是否仍存在。" : "确认 Coordinator 与当前会话可用后重试。",
      retry: () => { void loadConnectionRoute(routeGeneration).then(() => render()); },
    }));
    return;
  }
  if (!state.connection) {
    if (state.connectionSkeletonVisible) { viewEl.appendChild(renderConnectionDetailSkeleton()); return; }
    viewEl.appendChild(h("section", { class: "loading-card" }, h("h1", { text: "正在打开数据连接…" }), h("p", { class: "muted", text: "读取受控引用元数据、真实测试结果与任务引用…" })));
    return;
  }
  renderConnectionView(state.connection);
}

function renderConnectionView(record) {
  const form = state.connectionForm;
  if (!form) { viewEl.append(h("section", { class: "loading-card" }, h("h1", { text: "正在读取连接表单…" }))); return; }
  const editing = Boolean(record);
  const currentHash = location.hash || (editing ? connectionViewHash(record.id) : "#/connections");
  const backHref = state.route.back || "#/connections";
  const backLabel = state.route.back ? "返回上一页" : "返回数据连接";
  const disabled = !canSaveConnection();
  const page = h("div", { class: "stack connection-page", "data-testid": "connection-view", "data-new": editing ? "false" : "true" });
  page.appendChild(h("div", { class: "page-head" },
    h("div", {},
      h("h1", { "data-testid": "connection-title", text: editing ? record.name : "新建数据连接" }),
      h("p", { class: "page-subtitle", text: editing
        ? `${record.id} · ${connectionSideLabel(record.side)} · 修订 ${record.revision} · ${connectionCredentialLabel(record.credential?.mode)}`
        : "创建可复用连接；保存非敏感配置与受控凭证引用，并在真实 Worker 上测试。" })),
    h("div", { class: "head-actions" }, backLink(backHref, "connection-back", backLabel))));
  if (editing) {
    page.appendChild(h("div", { class: "connection-summary-row", "data-testid": "connection-summary" },
      h("div", { class: "connection-summary-item" }, h("span", { class: "small muted", text: "测试状态" }), connectionTestStateBadge(record.lastTest)),
      h("div", { class: "connection-summary-item" }, h("span", { class: "small muted", text: "最后测试 Worker" }), h("strong", { class: "mono", "data-testid": "connection-summary-worker", text: record.lastTest?.workerId || "—" })),
      h("div", { class: "connection-summary-item" }, h("span", { class: "small muted", text: "最后测试时间" }), h("strong", { "data-testid": "connection-summary-time", text: record.lastTest?.testedAtMs ? formatTime(record.lastTest.testedAtMs) : "—" })),
      h("div", { class: "connection-summary-item" }, h("span", { class: "small muted", text: "任务引用" }), h("strong", { "data-testid": "connection-summary-refs", text: `${record.referenceCount ?? 0} 处` }))));
  }
  if (state.connectionActionError) {
    page.appendChild(h("div", { class: "stack" },
      errorNotice(state.connectionActionError, {
        title: "连接操作未完成",
        testId: "connection-action-error",
        object: `数据连接 ${record?.id || form.id || "新连接"}`,
        impact: "操作被服务端拒绝或未完成；连接配置、密钥引用与引用任务保持原状（详见错误码）。",
        next: state.connectionActionError.code === "connection_in_use" ? "先调整或删除引用该连接的任务，再重新删除。" : null,
      }),
      h("div", { class: "row" }, h("button", { class: "btn small", type: "button", "data-testid": "connection-reload", onClick: () => { void reloadConnectionFromServer(); } }, icon("refresh", 14), "重新加载最新连接"))));
  }
  if (state.connectionFormError) {
    page.appendChild(h("div", { class: "stack" },
      errorNotice(state.connectionFormError, {
        title: "连接未能保存",
        testId: "connection-form-error",
        object: `数据连接 ${record?.id || form.id || "新连接"} 的表单`,
        impact: "本次保存未写入任何字段；页面保留你填写的非敏感输入，密钥不会回显。",
        next: state.connectionFormError.code === "connection_revision_conflict" ? "重新加载最新连接后再基于最新修订保存；需要保留的修改请先复制。" : null,
      }),
      state.connectionFormError.code === "connection_revision_conflict" || state.connectionFormError.path === "/expectedRevision"
        ? h("div", { class: "row" }, h("button", { class: "btn small", type: "button", "data-testid": "connection-reload", onClick: () => { void reloadConnectionFromServer(); } }, icon("refresh", 14), "重新加载最新连接"))
        : null));
  }
  if (state.connectionNotice) {
    page.appendChild(notice(state.connectionNotice.tone || "info", state.connectionNotice.title, state.connectionNotice.description || "", { testId: state.connectionNotice.testId || "connection-notice" }));
  }
  if (!canSaveConnection()) {
    page.appendChild(h("div", { class: "notice info", "data-testid": "connection-readonly" }, icon("info", 18),
      h("div", {}, "当前身份只能查看该连接与引用；保存、测试、轮换与删除由服务端按角色拒绝。")));
  }
  const formCard = h("section", { class: "card card-pad stack connection-form-card", "data-testid": "connection-form" },
    h("div", { class: "section-title" }, h("h2", {}, icon("link", 20), "连接配置"), h("span", { class: "badge muted", text: editing ? `修订 ${record.revision}` : "新连接" })));
  const nameIssue = connectionErrorFor("/name");
  const sideIssue = connectionErrorFor("/side");
  const pluginIssue = connectionErrorFor("/plugin");
  const nameField = h("div", { class: `field ${nameIssue ? "invalid" : ""}` },
    h("label", { for: "connection-name" }, "连接名称", h("span", { class: "req", title: "必填", text: "*" })),
    h("input", {
      class: "input", id: "connection-name", "data-testid": "connection-name", type: "text", value: form.name,
      maxlength: "80", disabled, autocomplete: "off", "aria-invalid": nameIssue ? "true" : "false",
      placeholder: "例如 订单库只读（生产）",
      onInput: (event) => { markConnectionDirty(); form.name = event.target.value; },
    }),
    connectionFieldError(nameIssue, "connection-name-error", "连接名称"));
  const sideField = h("div", { class: `field ${sideIssue ? "invalid" : ""}` },
    h("label", { for: "connection-side" }, "方向"),
    h("select", {
      class: "input", id: "connection-side", "data-testid": "connection-side", disabled: disabled || editing,
      "aria-invalid": sideIssue ? "true" : "false",
      onChange: (event) => { void switchConnectionSide(event.target.value); },
    },
    ...["source", "sink"].map((side) => h("option", { value: side, selected: form.side === side, text: connectionSideLabel(side) }))),
    editing ? h("div", { class: "small muted", text: "连接方向保存后不可更改；需要另一方向请新建连接。" }) : null,
    connectionFieldError(sideIssue, "connection-side-error", "连接方向"));
  const candidates = connectionPluginCandidates(form.side);
  const pluginSelect = h("select", {
    class: "input", id: "connection-plugin", "data-testid": "connection-plugin", disabled,
    "aria-invalid": pluginIssue ? "true" : "false",
    onChange: (event) => { void switchConnectionPlugin(event.target.value); },
  }, !candidates.some((plugin) => pluginRefKey(plugin) === form.pluginKey)
    ? h("option", { value: form.pluginKey || "", selected: true, text: form.pluginKey ? `当前插件 ${form.pluginKey}` : "未安装可用插件" }) : null,
  ...candidates.map((plugin) => {
    const key = pluginRefKey(plugin);
    const presentation = pluginPresentation(plugin);
    return h("option", { value: key, selected: key === form.pluginKey, text: `${presentation.displayName} · ${key} · ${plugin.type === "source" ? "来源" : "写入目标"}` });
  }));
  const pluginField = h("div", { class: `field ${pluginIssue ? "invalid" : ""}` },
    h("label", { for: "connection-plugin" }, "插件（类型/连接器类别）", h("span", { class: "req", title: "必填", text: "*" })),
    pluginSelect,
    form.pluginKey ? h("div", { class: "row" },
      h("a", { class: "btn small ghost", href: pluginDetailHref(parsePluginKey(form.pluginKey), currentHash), "data-testid": "connection-plugin-center" }, icon("plug", 14), "查看插件版本、依赖与引用"),
      h("span", { class: "small muted", text: "在插件中心核对固定版本、摘要、关联任务与 Worker 注册边界。" })) : null,
    h("div", { class: "small muted", text: "只列出已安装且启用的对应方向插件；连接绑定固定 id@version，不按插件名写死。" }),
    connectionFieldError(pluginIssue, "connection-plugin-error", "连接插件"));
  const formGrid = h("div", { class: "form-grid connection-form-grid" }, nameField, sideField, pluginField);
  formCard.appendChild(formGrid);
  const pluginDetail = state.pluginDetails.get(form.pluginKey) || null;
  const fields = connectionConfigFields(form.side, pluginDetail);
  const configSection = h("div", { class: "connection-config-section", "data-testid": "connection-config-section" },
    h("div", { class: "section-title" }, h("h3", {}, "非敏感连接配置"), h("span", { class: "small muted", text: "密码/令牌/密钥/连接串不可填写在此" })));
  if (!form.pluginKey) {
    configSection.appendChild(notice("warn", "尚未选择可用插件", "请先由管理员安装并启用对应方向的插件，或选择已安装插件后刷新页面。", { testId: "connection-config-no-plugin" }));
  } else if (!pluginDetail) {
    configSection.appendChild(h("div", { class: "muted small", text: "正在读取插件表单；若插件已停用，请由管理员启用后重试。" }));
  } else if (!fields.length) {
    configSection.appendChild(h("p", { class: "small muted", text: "该插件没有额外的非敏感表单字段；同步任务仍可复用该连接。" }));
  } else {
    const configGrid = h("div", { class: "form-grid" });
    for (const field of fields) configGrid.appendChild(connectionConfigField(form.side, field));
    configSection.appendChild(configGrid);
  }
  const hiddenNames = [...(CONNECTION_HIDDEN_FIELDS[form.side] || [])];
  configSection.appendChild(h("p", { class: "small muted", "data-testid": "connection-task-params-note", text: `任务参数不存入连接：${CONNECTION_TASK_PARAMETER_FIELDS.join("、")}${hiddenNames.length ? `（如 ${hiddenNames.join("、")}）` : ""} 在同步任务中设置。` }));
  formCard.appendChild(configSection);
  formCard.appendChild(connectionCredentialSection(record));
  const formActions = h("div", { class: "actions-row connection-form-actions" });
  if (!editing) {
    formActions.appendChild(h("button", { class: "btn primary", type: "button", "data-testid": "connection-save-test", disabled: state.connectionBusy || disabled, onClick: () => { void saveConnection({ thenTest: true }); } },
      icon(state.connectionBusy ? "refresh" : "play", 16), state.connectionBusy ? "正在保存并测试…" : "保存并测试连接"));
    formActions.appendChild(h("button", { class: "btn", type: "button", "data-testid": "connection-save", disabled: state.connectionBusy || disabled, onClick: () => { void saveConnection(); } },
      icon("save", 16), "仅保存"));
  } else {
    formActions.appendChild(h("button", { class: "btn primary", type: "button", "data-testid": "connection-save", disabled: state.connectionBusy || disabled || !state.connectionDirty, onClick: () => { void saveConnection(); } },
      icon("save", 16), state.connectionBusy ? "正在保存…" : "保存更改"));
    formActions.appendChild(h("span", { class: "small muted", "data-testid": "connection-save-hint", text: state.connectionDirty ? "有未保存更改；保存后再测试。" : "没有未保存更改。" }));
  }
  formActions.appendChild(h("a", { class: "btn ghost", href: backHref, "data-testid": "connection-cancel" }, "取消"));
  formCard.appendChild(formActions);
  const left = h("div", { class: "stack connection-main" }, formCard);
  if (editing) left.appendChild(connectionReferencesCard(record));
  const right = h("div", { class: "stack connection-side" });
  if (editing) {
    right.appendChild(connectionTestCard(record));
    right.appendChild(connectionMetaCard(record));
    right.appendChild(connectionRelatedWorkersCard(record));
    right.appendChild(connectionActionCard(record));
  } else {
    right.appendChild(h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-new-guide" },
      h("h2", {}, icon("info", 20), "首次使用"),
      h("ol", { class: "connection-onboarding compact" },
        h("li", {}, h("strong", { text: "填写并保存" }), h("span", { text: "只需非敏感配置与受控凭证引用；敏感值不回填。" })),
        h("li", {}, h("strong", { text: "真实 Worker 测试" }), h("span", { text: "保存并测试会提交只读探针，返回真实 Worker 与时间；无合格 Worker 会明确提示。" })),
        h("li", {}, h("strong", { text: "创建首个任务" }), h("span", { text: "保存后在详情页用此连接创建同步任务；任务固定连接修订。" })))));
    right.appendChild(h("section", { class: "card card-pad stack connection-side-card", "data-testid": "connection-new-params" },
      h("h2", {}, icon("shield", 20), "连接 vs 受控密钥 vs 任务参数"),
      h("ul", { class: "connection-concept-list" },
        h("li", {}, h("strong", { text: "可复用连接：" }), "名称、方向、插件、非敏感配置与凭证引用，跨任务复用。"),
        h("li", {}, h("strong", { text: "受控密钥引用：" }), "vault（管理加密密钥库）或 worker-alias（Worker 私有别名）；密钥不进入连接记录/任务/审计/日志。"),
        h("li", {}, h("strong", { text: "任务参数：" }), `${CONNECTION_TASK_PARAMETER_FIELDS.join("、")} 等按任务保存，不写回连接。`))));
  }
  page.appendChild(h("div", { class: "connection-layout" }, left, right));
  viewEl.appendChild(page);
  if (state.connectionFocus) {
    const target = document.querySelector(`[data-testid="${CSS.escape(state.connectionFocus)}"]`);
    if (target && typeof target.focus === "function" && !target.disabled) target.focus({ preventScroll: false });
    state.connectionFocus = null;
  }
}

async function switchConnectionPlugin(key) {
  if (!state.connectionForm || !key) return;
  state.connectionDirty = true;
  state.connectionForm.pluginKey = key;
  const ref = parsePluginKey(key);
  let detail = null;
  try { detail = ref ? await getPluginDetail(ref) : null; } catch { detail = null; }
  state.connectionForm.config = connectionDefaultConfig(state.connectionForm.side, detail);
  render();
}

async function switchConnectionSide(side) {
  if (!state.connectionForm || !["source", "sink"].includes(side) || state.connectionForm.id) return;
  state.connectionDirty = true;
  state.connectionForm.side = side;
  state.connectionForm.pluginKey = "";
  state.connectionForm.config = {};
  const candidates = connectionPluginCandidates(side);
  if (candidates.length) {
    state.connectionForm.pluginKey = pluginRefKey(candidates[0]);
    const ref = parsePluginKey(state.connectionForm.pluginKey);
    let detail = null;
    try { detail = ref ? await getPluginDetail(ref) : null; } catch { detail = null; }
    state.connectionForm.config = connectionDefaultConfig(side, detail);
  }
  render();
}

async function showConnectionErrorModal(title, error) {
  await openModal({
    title,
    testId: "connection-error-dialog",
    danger: true,
    body: errorNotice(error, { title, testId: "connection-error-dialog-notice", object: "数据连接操作" }),
    actions: [{ label: "知道了", value: true, className: "btn primary", testId: "connection-error-dialog-ok", initial: true }],
  });
}

async function rotateConnectionFlow() {
  const record = state.connection;
  if (!record || state.connectionBusy) return;
  if (!canRotateConnection()) return;
  if (record.credential?.mode !== "vault") return;
  let secret = "";
  const dialogResult = await openModal({
    title: "轮换受控密钥",
    testId: "connection-rotate-dialog",
    description: "新密钥只写不回显；旧密钥在成功后立即失效。失败或修订冲突会保留旧密钥。",
    body: h("div", { class: "stack" },
      notice("info", "受控密钥轮换", `连接 ${record.id} · 当前引用 ${record.credential.ref || "—"} · 修订 ${record.revision}。新密钥长度 1–65536 字节；不会进入审计、操作结果或任务。`),
      h("div", { class: "field" },
        h("label", { for: "connection-rotate-secret" }, "新密钥值（只写不回显）", h("span", { class: "req", title: "必填", text: "*" })),
        h("input", { class: "input", id: "connection-rotate-secret", "data-testid": "connection-rotate-secret", type: "password",
          autocomplete: "new-password", spellcheck: "false", placeholder: "输入新密钥；不会回填", onInput: (event) => { secret = event.target.value; } })),
      h("p", { class: "small muted", text: "下一步将先 dry-run 预览影响并生成一次性确认令牌；预览不会包含旧/新密钥。" })),
    actions: [
      { label: "取消", value: null, className: "btn ghost", testId: "connection-rotate-cancel", initial: true },
      { label: "下一步：预览影响", value: "preview", className: "btn primary", testId: "connection-rotate-preview" },
    ],
  });
  if (dialogResult !== "preview") return;
  if (!secret) {
    state.connectionActionError = new ApiError({ code: "invalid_secret", kind: "invalid", message: "请输入新密钥值（不能为空）。", path: "/secret" });
    render();
    return;
  }
  state.connectionBusy = true;
  state.connectionActionError = null;
  state.connectionNotice = null;
  render();
  let preview;
  try {
    const response = await api.connectionAction(record.id, "rotate", { expectedRevision: record.revision, secret, dryRun: true });
    preview = response.result?.preview;
    const token = response.result?.confirmation?.token;
    if (!preview || !token) throw new ApiError({ code: "invalid_response", message: "轮换预览未返回确认令牌。" });
    const confirm = await openModal({
      title: "确认轮换密钥",
      testId: "connection-rotate-confirm",
      danger: true,
      body: h("div", { class: "stack" },
        h("dl", { class: "kv" },
          h("dt", { text: "连接" }), h("dd", { text: `${preview.name} · ${preview.id}` }),
          h("dt", { text: "修订" }), h("dd", { text: `r${preview.revision} → r${preview.nextRevision}` }),
          h("dt", { text: "密钥版本" }), h("dd", { text: `v${preview.credential?.currentVersion ?? "—"} → v${preview.credential?.nextVersion ?? "—"}` }),
          h("dt", { text: "引用" }), h("dd", { class: "mono", text: preview.credential?.ref || "—" })),
        notice("warn", "影响", preview.effect || "旧密钥立即失效；连接上的最近测试结果会被清除，需要重新测试。"),
        h("p", { class: "small muted", text: "确认令牌一次性、绑定当前连接修订与输入；若期间连接被修改，轮换会被拒绝并保留旧密钥。" })),
      actions: [
        { label: "取消", value: null, className: "btn ghost", testId: "connection-rotate-confirm-cancel", initial: true },
        { label: "确认轮换", value: "rotate", className: "btn danger-solid", testId: "connection-rotate-confirm-ok" },
      ],
    });
    if (confirm !== "rotate") return;
    const rotated = await api.connectionAction(record.id, "rotate", {
      expectedRevision: record.revision, secret, confirm: token, requestId: connectionRequestId("connrotate"),
    });
    const updated = connectionUnwrap(rotated);
    if (!updated) throw new ApiError({ code: "invalid_response", message: "轮换未返回连接记录。" });
    state.connection = updated;
    state.connectionForm = connectionFormFromRecord(updated);
    state.connectionDirty = false;
    state.connectionTestError = null;
    state.connectionActionError = null;
    state.connectionNotice = { tone: "ok", title: "密钥已轮换", description: `连接修订 ${updated.revision}，密钥版本 v${updated.credential?.version ?? "—"}；旧密钥已失效，最近测试已清除，请重新测试连接。`, testId: "connection-rotated" };
  } catch (error) {
    state.connectionActionError = error;
  } finally {
    state.connectionBusy = false;
    render();
  }
}

async function deleteConnectionFlow() {
  const record = state.connection;
  if (!record || state.connectionBusy) return;
  if (!canDeleteConnection()) return;
  state.connectionBusy = true;
  state.connectionActionError = null;
  state.connectionNotice = null;
  render();
  try {
    const response = await api.connectionAction(record.id, "delete", { expectedRevision: record.revision, dryRun: true });
    const preview = response.result?.preview;
    const token = response.result?.confirmation?.token;
    if (!preview || !token) throw new ApiError({ code: "invalid_response", message: "删除预览未返回确认令牌。" });
    state.connectionBusy = false;
    render();
    const confirm = await openModal({
      title: "确认删除数据连接",
      testId: "connection-delete-dialog",
      danger: true,
      body: h("div", { class: "stack" },
        h("dl", { class: "kv" },
          h("dt", { text: "连接" }), h("dd", { text: `${preview.name} · ${preview.id}` }),
          h("dt", { text: "修订" }), h("dd", { text: `r${preview.revision}` }),
          h("dt", { text: "引用" }), h("dd", { text: "0 处（已核对全部同步任务）" }),
          h("dt", { text: "凭证模式" }), h("dd", { text: connectionCredentialLabel(preview.credentialMode) })),
        notice("warn", "影响", preview.effect || "删除连接记录；已保存任务固定的配置副本不受影响。"),
        h("p", { class: "small muted", text: "此操作不可撤销；若连接仍被任务引用，服务端会返回 connection_in_use 并保持连接不变。" })),
      actions: [
        { label: "取消", value: null, className: "btn ghost", testId: "connection-delete-cancel", initial: true },
        { label: "确认删除", value: "delete", className: "btn danger-solid", testId: "connection-delete-confirm" },
      ],
    });
    if (confirm !== "delete") return;
    state.connectionBusy = true;
    render();
    const deleted = await api.connectionAction(record.id, "delete", {
      expectedRevision: record.revision, confirm: token, requestId: connectionRequestId("conndelete"),
    });
    if (!deleted.result?.deleted) throw new ApiError({ code: "invalid_response", message: "删除未返回 deleted=true。" });
    state.connection = null;
    state.connectionId = null;
    state.connectionForm = null;
    state.connectionDirty = false;
    state.connectionBusy = false;
    state.connectionsLoaded = false;
    setToast(`已删除连接 ${record.id}`, "ok");
    go("connections");
  } catch (error) {
    state.connectionActionError = error;
    state.connectionBusy = false;
    render();
  }
}

const SYNC_MANAGED_SOURCE_FIELDS = new Set(["table", "cdc", "follow_seconds"]);

function syncStatusLabel(status) {
  return {
    draft: "草稿", running: "运行中", pausing: "正在暂停", paused: "已暂停",
    completed: "已完成", failed: "失败", stopped: "已停止", deleted: "已删除",
  }[status] || status || "未知";
}

function syncStatusTone(status) {
  return {
    draft: "muted", running: "accent", pausing: "warn", paused: "warn",
    completed: "ok", failed: "danger",
  }[status] || "muted";
}

function syncModeLabel(mode) {
  return mode === "snapshot_only" ? "仅快照" : "全量 + 实时增量";
}

function syncPhaseLabel(phase) {
  return {
    draft: "等待完成向导", snapshot: "建立全量基线", apply: "等待写入目标",
    reconcile: "校准对账", incremental: "读取增量", idle: "轮询等待（空闲）",
    pausing: "等待安全暂停点", paused: "已暂停", completed: "已完成", failed: "失败",
  }[phase] || phase || "—";
}

function syncLagLabel(state) {
  return {
    unknown: "尚未测得", rebaselining: "正在重建基线", catching_up: "正在追平",
    idle: "空闲（没有新事件）", healthy: "已同步", disabled: "仅快照，不启用增量",
  }[state] || state || "—";
}

function syncLagTone(state) {
  return { idle: "muted", healthy: "ok", catching_up: "warn", rebaselining: "info", disabled: "muted" }[state] || "muted";
}

function formatDuration(ms) {
  if (ms === null || ms === undefined) return "—";
  if (ms < 1000) return `${ms} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

function formatPosition(position) {
  if (!position || typeof position !== "object") return "—";
  if (position.file) return `${position.file}:${position.offset ?? "?"}`;
  return JSON.stringify(position);
}

function pluginRefKey(ref) {
  return ref ? `${ref.id}@${ref.version}` : "";
}

function parsePluginKey(key) {
  const index = String(key || "").lastIndexOf("@");
  if (index <= 0) return null;
  return { id: key.slice(0, index), version: key.slice(index + 1) };
}

function syncRequestId(prefix) {
  return `${prefix}-${randomHex(8)}`;
}

const SYNC_RUNTIME_PERMISSIONS = {
  source: { native: "rust-source-v1", legacy: "python-source-v1" },
  target: { native: "rust-sink-v1", legacy: "python-sink-v1" },
};

function syncPluginFamily(side, plugin) {
  const permissions = plugin?.permissions || [];
  if (permissions.includes(SYNC_RUNTIME_PERMISSIONS[side]?.native)) return "native";
  if (permissions.includes(SYNC_RUNTIME_PERMISSIONS[side]?.legacy)) return "legacy";
  return null;
}

function syncRuntimeLabel(family) {
  if (family === "native") return "Rust 原生";
  if (family === "legacy") return "历史进程";
  return "未知运行时";
}

function syncPluginCandidates(side, family = null) {
  const type = side === "source" ? "source" : "sink";
  return (state.plugins || [])
    .filter((plugin) => plugin.enabled && plugin.type === type && syncPluginFamily(side, plugin)
      && (!family || syncPluginFamily(side, plugin) === family))
    .sort((a, b) => {
      const left = syncPluginFamily(side, a) === "native" ? 0 : 1;
      const right = syncPluginFamily(side, b) === "native" ? 0 : 1;
      return left - right || `${a.id}@${a.version}`.localeCompare(`${b.id}@${b.version}`);
    });
}

function syncPluginFamilyForRef(side, key) {
  const ref = parsePluginKey(key);
  if (!ref) return null;
  const type = side === "source" ? "source" : "sink";
  const plugin = (state.plugins || []).find((item) =>
    item.type === type && item.id === ref.id && item.version === ref.version);
  return plugin ? syncPluginFamily(side, plugin) : null;
}

function syncDefaultFamily() {
  for (const family of ["native", "legacy"]) {
    if (syncPluginCandidates("source", family).length && syncPluginCandidates("target", family).length) {
      return family;
    }
  }
  return null;
}

function defaultSyncPluginKey(side, family = null) {
  const candidates = syncPluginCandidates(side, family || syncDefaultFamily());
  return candidates.length ? pluginRefKey(candidates[candidates.length - 1]) : "";
}

function syncErrorHint(code) {
  return ERROR_GUIDANCE[code]?.next || "";
}

function syncEndpointGuidance(side, key) {
  const ref = parsePluginKey(key);
  if (!ref) return null;
  const summary = (state.plugins || []).find((item) => pluginRefKey(item) === key);
  const detail = state.pluginDetails.get(key);
  const plugin = summary || (detail ? { ...detail, name: detail.name } : ref);
  const pres = pluginPresentation(plugin);
  return h("div", { class: "endpoint-guidance", "data-testid": `sync-${side}-guidance` },
    pres.direction ? h("div", { class: "small", text: `流向：${pres.direction}` }) : null,
    pres.limits ? h("div", { class: "small muted", text: `限制：${pres.limits}` }) : null,
    h("details", { class: "endpoint-meta", "data-testid": `sync-${side}-meta` },
      disclosureSummary({ text: "查看格式、协议与引用" }),
      h("div", { class: "endpoint-meta-body" },
        pres.formats ? h("div", {}, h("span", { class: "muted", text: "格式：" }), pres.formats) : null,
        pres.protocol ? h("div", {}, h("span", { class: "muted", text: "协议/运行时：" }), pres.protocol) : null,
        pres.notes ? h("div", {}, h("span", { class: "muted", text: "说明：" }), pres.notes) : null,
        h("div", {}, h("span", { class: "muted", text: "插件版本：" }), h("span", { class: "mono", text: key })),
        h("div", {}, h("span", { class: "muted", text: "运行时：" }), syncRuntimeLabel(syncPluginFamily(side, plugin))))));
}

function syncFlowWarning() {
  if (!state.syncForm) return "";
  const sourceId = parsePluginKey(state.syncForm.sourcePlugin)?.id;
  const targetId = parsePluginKey(state.syncForm.targetPlugin)?.id;
  if (!sourceId || !targetId) return "";
  if (targetId === "org.flowra.kafka.mirror" && sourceId !== "org.flowra.kafka.source") {
    return "流向不匹配：镜像表目标需要从 Kafka 读取，请把来源改为“读取 Kafka 变更”。";
  }
  if (targetId === "org.flowra.kafka.sink" && sourceId === "org.flowra.kafka.source") {
    return "流向不匹配：Kafka 读取结果应写入数据库镜像表，请改选写入目标“Kafka → 数据库专用镜像表”，或把来源改为数据库数据源。";
  }
  return "";
}

function drainHelpDetails({ testId = "drain-help", open = false } = {}) {
  return h("details", { class: "help-details", "data-testid": testId, open },
    disclosureSummary({ text: "暂停、排空与停止的区别（哪些批次还会提交）" }),
    h("div", { class: "small help-body" },
      h("p", {}, h("strong", { text: "暂停： " }),
        "请求暂停后不再读取新批次；已读取并在途的源批次仍会继续写入目标，目标确认提交后才进入“已暂停”，不会丢弃该批次或源句柄。"),
      h("p", {}, h("strong", { text: "排空并停止： " }),
        "仅在任务已暂停、已完成或失败，且没有在途批次、没有“输出待确认”批次时可执行；它不会提交任何新批次，只停止写入并保留目标数据、目标账本、检查点、写入栅栏与审计记录，之后可移入回收站或按原身份接管。"),
      h("p", {}, h("strong", { text: "输出待确认： " }),
        "原提交决议已持久化但目标事务结果尚未确认；必须先“按原决议重试”同一批次，待确认期间禁止校准、停止或移入回收站。"),
      h("p", {}, h("strong", { text: "共享暂存与账本： " }),
        "共享暂存是跨主机可恢复的持久暂存，不是可丢缓存；目标账本记录已应用批次与键，用于幂等去重，必须按保留策略清理，不能按时间猜测删除。")));
}

function syncDisplayFields(side, detail) {
  const fields = detail?.form?.fields || [];
  return side === "source" ? fields.filter((field) => !SYNC_MANAGED_SOURCE_FIELDS.has(field.key)) : fields;
}

function syncDefaultConfig(side, detail) {
  const config = {};
  for (const field of syncDisplayFields(side, detail)) {
    if (field.default !== undefined && field.default !== null) config[field.key] = field.default;
  }
  return config;
}

function stopSyncPolling() {
  if (state.syncPollTimer) {
    clearTimeout(state.syncPollTimer);
    state.syncPollTimer = null;
  }
}

function cancelSyncsSkeletonTimer() {
  if (state.syncsSkeletonTimer) {
    clearTimeout(state.syncsSkeletonTimer);
    state.syncsSkeletonTimer = null;
  }
}

async function refreshSyncs({ background = false } = {}) {
  if (!background) state.syncsLoading = true;
  try {
    const response = await api.syncs();
    state.syncs = response.result.items || [];
    state.syncsError = null;
    return true;
  } catch (error) {
    state.syncsError = error;
    return false;
  } finally {
    if (!background) state.syncsLoading = false;
  }
}

async function loadSyncsInitial(generation = routeGeneration) {
  const token = ++state.syncsLoadToken;
  cancelSyncsSkeletonTimer();
  state.syncsLoading = true;
  state.syncsSkeletonVisible = false;
  state.syncsError = null;
  if (state.route.view === "syncs") render();
  state.syncsSkeletonTimer = setTimeout(() => {
    state.syncsSkeletonTimer = null;
    if (token !== state.syncsLoadToken || state.expired || state.route.view !== "syncs"
      || state.syncsLoaded || !state.syncsLoading) return;
    state.syncsSkeletonVisible = true;
    if (state.route.view === "syncs") render();
  }, SKELETON_DELAY_MS);
  const ok = await refreshSyncs();
  if (token !== state.syncsLoadToken) return false;
  cancelSyncsSkeletonTimer();
  state.syncsLoading = false;
  state.syncsSkeletonVisible = false;
  if (state.expired) return false;
  if (ok && !state.syncsError) state.syncsLoaded = true;
  if (state.route.view === "syncs" && generation === routeGeneration) {
    render();
    if (state.syncsLoaded) scheduleSyncsPoll();
  }
  return ok;
}

function retrySyncsLoad() {
  if (state.expired) return;
  if (state.syncsLoaded) { refreshSyncsInPlace(); return; }
  loadSyncsInitial(routeGeneration);
}

function syncsFocusSnapshot() {
  const active = document.activeElement;
  if (!active || !viewEl.contains(active)) return null;
  return {
    id: active.id || null,
    testid: active.dataset?.testid || null,
    selectionStart: typeof active.selectionStart === "number" ? active.selectionStart : null,
    selectionEnd: typeof active.selectionEnd === "number" ? active.selectionEnd : null,
  };
}

function restoreSyncsFocus(focus) {
  if (!focus) return;
  const el = (focus.id && document.getElementById(focus.id))
    || (focus.testid && viewEl.querySelector(`[data-testid="${CSS.escape(focus.testid)}"]`));
  if (!el) return;
  el.focus({ preventScroll: true });
  if (focus.selectionStart != null && typeof el.setSelectionRange === "function") {
    el.setSelectionRange(focus.selectionStart, focus.selectionEnd ?? focus.selectionStart);
  }
}

function renderSyncsPreservingFocus() {
  const scrollY = window.scrollY;
  const focus = syncsFocusSnapshot();
  render();
  restoreSyncsFocus(focus);
  window.scrollTo(0, scrollY);
}

async function refreshSyncsInPlace({ button = null } = {}) {
  if (!state.syncsLoaded || state.syncsLoading) return false;
  if (button) {
    button.disabled = true;
    button.setAttribute("aria-busy", "true");
  }
  const beforeItems = state.syncs;
  const beforeJSON = JSON.stringify(beforeItems);
  const ok = await refreshSyncs({ background: true });
  if (button?.isConnected) {
    button.disabled = false;
    button.removeAttribute("aria-busy");
  }
  if (state.expired || state.route.view !== "syncs") return ok;
  renderSyncsNotice();
  if (JSON.stringify(state.syncs) !== beforeJSON) {
    if (!state.syncsError && canPatchSyncsList(beforeItems, state.syncs)) {
      updateSyncsListDom(state.syncs);
    } else if (!state.syncsError) {
      renderSyncsPreservingFocus();
      return ok;
    }
  }
  return ok;
}

function scheduleSyncsPoll() {
  stopSyncPolling();
  if (state.route.view !== "syncs") return;
  state.syncPollTimer = setTimeout(async () => {
    if (state.expired || !state.boot || state.route.view !== "syncs") return;
    if (!state.syncsLoaded) return;
    const beforeItems = state.syncs;
    const before = JSON.stringify(beforeItems);
    try {
      await refreshSyncs({ background: true });
      if (state.expired || state.route.view !== "syncs") return;
      renderSyncsNotice();
      if (JSON.stringify(state.syncs) !== before) {
        if (!state.syncsError && canPatchSyncsList(beforeItems, state.syncs)) updateSyncsListDom(state.syncs);
        else if (!state.syncsError) renderSyncsPreservingFocus();
      }
    } finally {
      if (!state.expired && state.boot && state.route.view === "syncs") scheduleSyncsPoll();
    }
  }, 1600);
}

function scheduleSyncPoll() {
  stopSyncPolling();
  if (state.route.view !== "sync" || !state.sync || state.route.newGroup || state.syncBusy) return;
  const id = state.sync.id;
  const pendingChecks = state.sync.status === "draft"
    && (state.sync.checks?.source?.state === "pending" || state.sync.checks?.target?.state === "pending"
      || state.sync.members?.some((member) => member.wizard?.blockers?.some((b) => b.code === "check_running")));
  const delay = pendingChecks ? 350 : (state.sync.status === "draft" ? 2500 : 700);
  state.syncPollTimer = setTimeout(async () => {
    if (state.expired || !state.boot || state.route.view !== "sync" || state.route.syncId !== id) return;
    const snapshot = (value) => JSON.stringify(value, (key, field) => key === "generatedAtMs" ? undefined : field);
    const before = snapshot(state.sync);
    try {
      const response = await api.sync(id);
      if (state.route.view !== "sync" || state.route.syncId !== id || state.syncBusy || snapshot(state.sync) !== before) return;
      const fresh = response.result.resource || response.result;
      if (snapshot(fresh) !== before) {
        if (state.sync.group?.discovering && fresh.group?.total && state.syncForm && !state.syncFormDirty) {
          state.syncForm.revision = fresh.revision;
          state.syncForm.tableNames = fresh.group.tables.map((member) => member.table).join(", ");
        }
        const sameDashboard = state.sync
          && state.sync.id === fresh.id
          && state.sync.status === fresh.status
          && state.sync.retirement === fresh.retirement
          && Boolean(state.sync.progress?.checkpoint?.pendingOutput) === Boolean(fresh.progress?.checkpoint?.pendingOutput)
          && fresh.status !== "draft";
        state.sync = fresh;
        if (state.sync.status !== "draft" && state.syncForm) state.syncForm = null;
        state.syncDiagnosis = null;
        if (sameDashboard && (fresh.group ? updateGroupDashboard(fresh) : updateSyncDashboardDom(fresh))) {
          // Routine polling only patches the values that changed. Rebuilding
          // the whole view would replay the enter animation on every API call.
        } else {
          const focused = document.activeElement;
          const focusId = focused?.id;
          const testId = focused?.dataset.testid;
          const cursor = focused?.selectionStart;
          render();
          if (fresh.group && (focusId || testId)) {
            const control = focusId ? document.getElementById(focusId)
              : viewEl.querySelector('[data-testid="' + CSS.escape(testId) + '"]');
            control?.focus({ preventScroll: true });
            if (cursor != null) control?.setSelectionRange(cursor, cursor);
          }
        }
      }
    } catch (error) {
      if (error.status === 404) {
        state.syncError = error;
        state.sync = null;
        render();
        return;
      }
    }
    if (!state.expired && state.boot) scheduleSyncPoll();
  }, delay);
}

async function initSyncForm(record) {
  if (viewAllowed("connections") && !state.connectionsLoaded) {
    try { await loadConnections({ quiet: true }); } catch { /* connection picker degrades to manual entry */ }
  }
  const defaultFamily = record.group ? "native" : syncDefaultFamily();
  const sourceKey = record.source?.plugin ? pluginRefKey(record.source.plugin) : defaultSyncPluginKey("source", defaultFamily);
  const sourceFamily = syncPluginFamilyForRef("source", sourceKey) || defaultFamily;
  const targetKey = record.target?.plugin
    ? pluginRefKey(record.target.plugin)
    : (defaultSyncPluginKey("target", sourceFamily) || defaultSyncPluginKey("target"));
  for (const key of [sourceKey, targetKey]) {
    const ref = parsePluginKey(key);
    if (ref) {
      try { await getPluginDetail(ref); } catch { /* rendered as unavailable */ }
    }
  }
  const sourceDetail = state.pluginDetails.get(sourceKey) || null;
  const targetDetail = state.pluginDetails.get(targetKey) || null;
  const sourceConfig = { ...syncDefaultConfig("source", sourceDetail), ...(record.source?.config || {}) };
  for (const key of SYNC_MANAGED_SOURCE_FIELDS) delete sourceConfig[key];
  const targetConfig = { ...syncDefaultConfig("target", targetDetail), ...(record.target?.config || {}) };
  state.syncForm = {
    id: record.id,
    revision: record.revision,
    name: record.name || `同步 ${record.id}`,
    workerId: record.workerId || state.nodes[0]?.id || "",
    sourcePlugin: sourceKey,
    targetPlugin: targetKey,
    sourceConnectionId: record.connections?.source?.id || "",
    targetConnectionId: record.connections?.target?.id || "",
    sourceConfig,
    targetConfig,
    table: record.table || "",
    mode: record.mode || "full_and_incremental",
    mappingConfirmed: Boolean(record.mapping?.confirmed),
    ...(record.group ? {
      scheduling: structuredClone(record.scheduling || state.boot.schedulingDefaults),
      rangeShards: record.rangeShards ?? 1,
      autoIncludeTables: Boolean(record.autoIncludeTables),
      allTables: Boolean(record.group.discovering || record.autoIncludeTables),
      tableNames: (record.group.tables || []).map((member) => member.table).join(", "),
    } : {}),
  };
  state.syncFormDirty = false;
  state.syncTableSearch = "";
}

async function loadSyncRoute() {
  const id = state.route.syncId;
  if (state.route.newGroup && canWrite()) {
    const key = randomHex(5);
    state.sync = { id: "group-" + key, name: "多表同步 " + key.slice(-4), status: "draft",
      mode: "full_and_incremental", group: { total: 0, tables: [] }, members: [] };
    state.syncForm = null;
    await initSyncForm(state.sync);
    return;
  }
  if (!id) {
    go("syncs", {}, true);
    return;
  }
  if (!state.sync || state.sync.id !== id) {
    state.syncLoading = true;
    state.sync = null;
    state.syncForm = null;
    state.syncCalibration = null;
    state.syncDiagnosis = null;
  }
  try {
    const response = await api.sync(id);
    if (state.route.syncId !== id) return;
    state.sync = response.result.resource || response.result;
    state.syncError = null;
    if (viewAllowed("connections") && !state.connectionsLoaded) {
      try { await loadConnections({ quiet: true }); } catch { /* names fall back to ids */ }
    }
    if (!state.syncForm || state.syncForm.id !== id) {
      await initSyncForm(state.sync);
    } else if (state.sync.status === "draft" && !state.syncFormDirty) {
      state.syncForm.revision = state.sync.revision;
      state.syncForm.mappingConfirmed = Boolean(state.sync.mapping?.confirmed);
    }
  } catch (error) {
    state.syncError = error;
    if (error.status === 404) state.sync = null;
  } finally {
    state.syncLoading = false;
  }
}

function syncFieldIssue(side, key) {
  const path = `/${side}/config/${key}`;
  const candidates = [];
  if (state.syncError && state.syncError.path) candidates.push(state.syncError);
  for (const blocker of state.sync?.wizard?.blockers || []) {
    if (blocker.path) candidates.push({ code: blocker.code, path: blocker.path, message: blocker.message });
  }
  const check = side === "source" ? state.sync?.checks?.source : state.sync?.checks?.target;
  if (check?.state === "error" && check.error?.path) {
    candidates.push({ code: check.error.code, path: `/${side}${check.error.path}`, message: check.error.message });
  }
  return candidates.find((candidate) => candidate.path === path || candidate.path.startsWith(`${path}/`));
}

function syncStepBlockers(record, key) {
  return (record.wizard?.blockers || []).filter((blocker) => blocker.step === key);
}

function syncCheckNotice(side, check) {
  if (!check) return null;
  const label = side === "source" ? "源端" : "目标端";
  if (check.state === "pending") {
    return h("div", { class: "notice info", "data-testid": `sync-${side}-check` },
      h("span", { class: "spin", "aria-hidden": "true" }),
      h("div", {}, h("strong", { text: `${label}正在检查… ` }),
        check.waitReason ? `等待原因：${check.waitReason}` : "在指定 Worker 上执行只读连接测试。"));
  }
  if (check.state === "ok") {
    const result = check.result || {};
    let summary = `${label}连接成功。`;
    if (side === "source") {
      if (Array.isArray(result.tables)) {
        summary = `源端连接成功，发现 ${result.tables.length} 张表（显示前 20 张）。`;
      } else if (Array.isArray(result.schema) && result.schema.length) {
        summary = `源端连接成功，读取到 ${result.schema.length} 个字段与预检信息。`;
      }
    } else if (result.sink) {
      const sink = result.sink;
      // Do not claim a database product/version the sink did not report: the
      // wizard is shared by every sink plugin (and non-database test sinks).
      const version = typeof sink.serverVersion === "string" && sink.serverVersion.trim() ? `（${sink.serverVersion.trim()}）` : "";
      summary = sink.mappingMode === "event-v1"
        ? `事件目标已连接 · ${sink.destination} · ${sink.format} · 至少一次交付，重试可能重复。连接检查不写入消息。`
        : sink.table
        ? `目标端连接成功${version}，表 ${sink.table} ${sink.tableExists ? "存在" : "不存在"}。`
        : `目标端连接成功${version}。`;
    }
    return h("div", { class: "stack" },
      h("div", { class: "notice ok", "data-testid": `sync-${side}-check` },
        icon("check", 18), h("div", {}, h("strong", { text: summary }))),
      h("details", { class: "sync-check-detail" },
        disclosureSummary({ text: "查看只读测试原始结果" }),
        h("pre", { class: "sync-json", text: JSON.stringify(result, null, 2) })));
  }
  const error = check.error || {};
  return errorNotice({ ...error, code: error.code || "error" }, {
    title: `${label}只读检查失败`,
    testId: `sync-${side}-check`,
    object: side === "source" ? `来源连接与表结构（同步任务 ${state.sync?.id || "—"}）` : `写入目标连接与表结构（同步任务 ${state.sync?.id || "—"}）`,
    impact: `${label}只读检查未通过，当前步骤不能继续；不会写入目标数据。`,
  });
}

function choiceField(field, id, testId, value, commit) {
  const choices = field.options || [];
  return h("select", { id, "data-testid": testId, onChange: event => commit(event.target.value) },
    !choices.includes(value) ? h("option", { selected: true, disabled: true, value: "", text: value ? "选项已失效，请重新选择" : "请选择…" }) : null,
    ...choices.map(key => h("option", { value: key, selected: value === key, text: key })));
}

function syncRenderPluginFields(side, detail) {
  if (state.syncPluginLoading) return h("div", { class: "muted small", text: "正在读取插件表单…" });
  if (!detail) return h("div", { class: "notice warn" }, h("div", {}, "该插件版本的表单不可用，请确认已安装并启用。"));
  const fields = syncDisplayFields(side, detail);
  const config = side === "source" ? state.syncForm.sourceConfig : state.syncForm.targetConfig;
  if (!fields.length) return h("div", { class: "muted small", text: "该插件没有需要填写的字段。" });
  const grid = h("div", { class: "form-grid" });
  for (const field of fields) {
    const raw = config[field.key] !== undefined && config[field.key] !== null
      ? config[field.key] : (field.default ?? "");
    const issue = syncFieldIssue(side, field.key);
    const input = field.component === "select"
      ? choiceField(field, `sync-${side}-${field.key}`, `sync-${side}-${field.key}`, raw, value => {
          state.syncFormDirty = true;
          config[field.key] = value;
        })
      : field.component === "number"
      ? h("input", {
          class: "input", type: "number", id: `sync-${side}-${field.key}`,
          "data-testid": `sync-${side}-${field.key}`, value: raw,
          onInput: (event) => {
            state.syncFormDirty = true;
            const value = event.target.value;
            config[field.key] = value === "" ? "" : Number(value);
          },
        })
      : h("input", {
          class: "input", type: "text", id: `sync-${side}-${field.key}`,
          "data-testid": `sync-${side}-${field.key}`, value: raw,
          disabled: field.component === "secret-ref",
          placeholder: field.component === "secret-ref" ? "凭证库未启用；请使用 Worker 私有连接别名" : "",
          onInput: (event) => {
            state.syncFormDirty = true;
            config[field.key] = event.target.value;
          },
        });
    grid.appendChild(h("div", { class: `field ${issue ? "invalid" : ""} ${field.key === "profile" ? "wide" : ""}` },
      h("label", { for: `sync-${side}-${field.key}` },
        field.label || field.key,
        field.required ? h("span", { class: "req", title: "必填", text: "*" }) : null),
      input,
      issue
        ? h("div", { class: "field-error", "data-testid": `sync-${side}-${field.key}-error`,
            text: `${issue.code}${issue.message ? ` · ${issue.message}` : ""} · 对象：${side === "source" ? "来源" : "写入目标"}配置字段 ${field.key}；影响：当前连接检查或保存未通过；下一步：${blockerNext(issue)}` })
        : null));
  }
  return grid;
}

async function switchSyncPlugin(side, key) {
  if (!state.syncForm || !key) return;
  state.syncFormDirty = true;
  state.syncError = null;
  if (side === "source") { state.syncForm.sourcePlugin = key; state.syncForm.sourceConnectionId = ""; }
  else { state.syncForm.targetPlugin = key; state.syncForm.targetConnectionId = ""; }
  state.syncPluginLoading = true;
  render();
  const ref = parsePluginKey(key);
  let detail = null;
  try { detail = ref ? await getPluginDetail(ref) : null; } catch { detail = null; }
  if (side === "source") {
    state.syncForm.sourceConfig = syncDefaultConfig("source", detail);
    const family = syncPluginFamilyForRef("source", key);
    if (family) {
      const targetFamily = syncPluginFamilyForRef("target", state.syncForm.targetPlugin);
      if (targetFamily !== family) {
        const targetKey = defaultSyncPluginKey("target", family);
        if (targetKey) {
          state.syncForm.targetPlugin = targetKey;
          const targetRef = parsePluginKey(targetKey);
          let targetDetail = null;
          try { targetDetail = targetRef ? await getPluginDetail(targetRef) : null; } catch { targetDetail = null; }
          state.syncForm.targetConfig = syncDefaultConfig("target", targetDetail);
        }
      }
    }
  } else {
    state.syncForm.targetConfig = syncDefaultConfig("target", detail);
  }
  state.syncPluginLoading = false;
  render();
}

function syncPluginSelect(side, currentKey) {
  const partnerFamily = state.sync?.group ? "native" : side === "target" && state.syncForm
    ? syncPluginFamilyForRef("source", state.syncForm.sourcePlugin)
    : null;
  const candidates = syncPluginCandidates(side, partnerFamily);
  const select = h("select", {
    "data-testid": `sync-${side}-plugin`,
    onChange: (event) => { void switchSyncPlugin(side, event.target.value); },
  });
  const seen = new Set();
  for (const plugin of candidates) {
    const key = pluginRefKey(plugin);
    seen.add(key);
    const pres = pluginPresentation(plugin);
    select.appendChild(h("option", {
      value: key, selected: key === currentKey,
      text: `${pres.displayName} · v${plugin.version} · ${syncRuntimeLabel(syncPluginFamily(side, plugin))}`,
    }));
  }
  if (currentKey && !seen.has(currentKey)) {
    select.appendChild(h("option", { value: currentKey, selected: true, text: `${currentKey}（当前）` }));
  }
  if (!select.options.length) {
    const text = side === "source" ? "没有可用的已启用源插件" : "没有与来源运行时匹配的已启用目标插件";
    select.appendChild(h("option", { value: "", text }));
  }
  return select;
}

function syncWorkerSelect(currentWorker) {
  const select = h("select", {
    "data-testid": "sync-worker",
    onChange: (event) => { state.syncFormDirty = true; state.syncForm.workerId = event.target.value; },
  });
  const seen = new Set();
  for (const node of state.nodes || []) {
    seen.add(node.id);
    const plugins = (node.resources?.plugins || []).map((plugin) => `${plugin.id}@${plugin.version}`);
    select.appendChild(h("option", {
      value: node.id, selected: node.id === currentWorker,
      text: `${node.id} · ${plugins.length} 个已注册插件版本${node.pool ? ` · ${node.pool}` : ""}`,
    }));
  }
  if (currentWorker && !seen.has(currentWorker)) {
    select.appendChild(h("option", { value: currentWorker, selected: true, text: `${currentWorker}（当前离线或未注册）` }));
  }
  if (!select.options.length) select.appendChild(h("option", { value: "", text: "暂无在线 Worker" }));
  return select;
}

function syncAvailableTables(record) {
  const sourceResult = record.checks?.source?.result;
  if (Array.isArray(sourceResult?.tables)) return sourceResult.tables;
  if (Array.isArray(record.checks?.tablesCache)) return record.checks.tablesCache;
  if (Array.isArray(sourceResult?.records)) return sourceResult.records.map((row) => row.table).filter(Boolean);
  return [];
}

function buildSyncPayload() {
  const form = state.syncForm;
  const payload = {
    syncId: state.sync.id,
    expectedRevision: form.revision,
    name: (form.name || "").trim() || state.sync.name || state.sync.id,
    mode: form.mode || state.sync.mode,
    mapping: { confirmed: Boolean(form.mappingConfirmed) },
  };
  if (state.sync.group) {
    if (!form.revision) payload.tables = form.allTables ? ["*"] : parseGroupTables(form.tableNames);
    payload.scheduling = form.scheduling;
    payload.rangeShards = form.rangeShards;
    payload.autoIncludeTables = Boolean(form.allTables && form.autoIncludeTables && form.mode === "full_and_incremental");
  } else {
    payload.table = form.table || "";
    if (form.workerId) payload.workerId = form.workerId;
  }
  const sourceRef = parsePluginKey(form.sourcePlugin);
  if (sourceRef) payload.source = { plugin: sourceRef, config: openSyncConfig(form.sourceConfig) };
  const targetRef = parsePluginKey(form.targetPlugin);
  if (targetRef) payload.target = { plugin: targetRef, config: openSyncConfig(form.targetConfig) };
  if (form.sourceConnectionId || form.targetConnectionId || state.sync?.connections) {
    payload.connections = { source: form.sourceConnectionId || null, target: form.targetConnectionId || null };
  }
  return payload;
}

function openSyncConfig(config) {
  // Keep explicit zero/false/empty string values; drop only values that were never set for optional fields.
  const output = {};
  for (const [key, value] of Object.entries(config || {})) {
    if (value === undefined) continue;
    output[key] = value;
  }
  return output;
}

async function saveSyncSilently() {
  const response = await api.saveSync({ requestId: syncRequestId("syncsave"), ...buildSyncPayload() });
  state.sync = response.result;
  if (state.route.newGroup) {
    history.replaceState(null, "", routeHash("sync", { syncId: state.sync.id, step: 1 }));
    state.route = parseRoute();
    state.currentHash = location.hash || "#/";
  }
  state.syncForm.revision = state.sync.revision;
  state.syncForm.mappingConfirmed = Boolean(state.sync.mapping?.confirmed);
  state.syncFormDirty = false;
  state.syncDiagnosis = null;
  return state.sync;
}

async function runSyncBusy(task) {
  if (state.syncBusy) return;
  stopSyncPolling();
  state.syncBusy = true;
  state.syncError = null;
  render();
  try {
    await task();
  } catch (error) {
    state.syncError = error;
    setToast(`${error.code || "请求失败"}${error.message ? `：${error.message}` : ""}`, "error");
  } finally {
    state.syncBusy = false;
    render();
    scheduleSyncPoll();
  }
}

async function syncSaveAndTest() {
  if (state.sync.group && !validateGroupForm()) return;
  await runSyncBusy(async () => {
    state.syncForm.mappingConfirmed = false;
    await saveSyncSilently();
    const response = await api.syncAction(state.sync.id, "test", { requestId: syncRequestId("synctest") });
    state.sync = response.result;
    if (state.sync.group && state.route.step === 1) {
      history.replaceState(null, "", routeHash("sync", { syncId: state.sync.id, step: 2 }));
      state.route = parseRoute();
      state.currentHash = location.hash || "#/";
    }
  });
}

async function syncSaveMode() {
  await runSyncBusy(async () => {
    const previousMode = state.sync.mode;
    await saveSyncSilently();
    if (previousMode !== state.sync.mode) {
      const response = await api.syncAction(state.sync.id, "test", { requestId: syncRequestId("synctest") });
      state.sync = response.result;
    }
  });
}

async function syncConfirmMapping() {
  await runSyncBusy(async () => {
    state.syncForm.mappingConfirmed = true;
    await saveSyncSilently();
  });
  if (!state.syncError && syncWizardView(state.sync).wizard?.steps?.[3]?.status === "completed") {
    go("sync", { syncId: state.sync.id, step: 5 }, true);
  }
}

async function syncStart() {
  await runSyncBusy(async () => {
    if (state.sync.status === "draft") await saveSyncSilently();
    const response = await api.syncAction(state.sync.id, "start", { requestId: syncRequestId("syncstart") });
    state.sync = response.result;
    state.syncForm = null;
    state.syncCalibration = null;
    state.syncDiagnosis = null;
  });
}

async function syncPause() {
  await runSyncBusy(async () => {
    const response = await api.syncAction(state.sync.id, "pause", { requestId: syncRequestId("syncpause") });
    state.sync = response.result;
  });
}

async function syncResume() {
  await runSyncBusy(async () => {
    const response = await api.syncAction(state.sync.id, "resume", { requestId: syncRequestId("syncresume") });
    state.sync = response.result;
  });
}

async function syncDiagnose() {
  await runSyncBusy(async () => {
    const response = await api.syncAction(state.sync.id, "diagnose", {});
    state.syncDiagnosis = response.result;
    setToast("诊断已刷新", "ok");
  });
}

async function openSyncCalibration() {
  if (state.sync?.progress?.checkpoint?.pendingOutput) {
    state.syncError = {
      code: "outputs_pending",
      message: "输出待确认（旧称目标提交待确认）；请先按原决议重试同一批次，待确认期间禁止校准。",
    };
    render();
    return;
  }
  await runSyncBusy(async () => {
    const response = await api.syncAction(state.sync.id, "calibrate", { dryRun: true });
    state.syncCalibration = {
      preview: response.result.preview,
      token: response.result.confirmation.token,
      expiresAtMs: response.result.confirmation.expiresAtMs,
    };
  });
}

async function syncConfirmCalibration() {
  const calibration = state.syncCalibration;
  if (!calibration?.token) return;
  await runSyncBusy(async () => {
    const response = await api.syncAction(state.sync.id, "calibrate", {
      requestId: syncRequestId("synccal"),
      confirm: calibration.token,
    });
    state.sync = response.result;
    state.syncCalibration = null;
    state.syncDiagnosis = null;
  });
}

function cancelSyncCalibration() {
  state.syncCalibration = null;
  render();
}

async function createSyncDraft() {
  if (!canWrite()) return;
  const id = `sync-${randomHex(4)}`;
  try {
    const response = await api.saveSync({ syncId: id, name: `同步 ${id.slice(-4)}`, requestId: syncRequestId("syncnew") });
    state.sync = response.result;
    state.syncForm = null;
    go("sync", { syncId: id, step: 1 });
  } catch (error) {
    setToast(errorBannerText(error, {
      object: "同步任务草稿",
      impact: "未创建同步草稿，未启动任何任务。",
      next: "确认登录状态与同步写入权限后重试。",
    }), "error");
  }
}

async function createSyncTaskFromRoute() {
  if (!canCreateSyncTask()) { go("syncs", {}, true); return; }
  const id = `sync-${randomHex(4)}`;
  const source = state.route.sourceConn || null;
  const target = state.route.targetConn || null;
  try {
    const response = await api.saveSync({
      syncId: id, name: `同步 ${id.slice(-4)}`,
      connections: { source, target },
      requestId: syncRequestId("syncnew"),
    });
    state.sync = response.result;
    state.syncForm = null;
    go("sync", { syncId: id, step: 1 }, true);
  } catch (error) {
    setBanner({ tone: "error", text: errorBannerText(error, {
      object: "从数据连接创建同步任务",
      impact: "同步任务未创建，所引用的数据连接与密钥保持不变。",
      next: "返回数据连接列表核对连接方向与状态，或改用同步列表的“新建单表同步”手工选择连接。",
    }) });
    go("syncs", {}, true);
  }
}

function syncConnectionPicker(side, form) {
  const choices = (state.connections || []).filter((connection) => connection.side === (side === "source" ? "source" : "sink"));
  const selectedId = side === "source" ? form.sourceConnectionId : form.targetConnectionId;
  const selected = choices.find((connection) => connection.id === selectedId) || null;
  const select = h("select", {
    class: "input", id: `sync-${side}-connection`, "data-testid": `sync-${side}-connection`,
    "aria-label": side === "source" ? "复用来源数据连接" : "复用写入目标数据连接",
    onChange: (event) => { void switchSyncConnection(side, event.target.value); },
  }, h("option", { value: "", selected: !selectedId, text: "不使用已保存连接（按任务填写插件配置）" }),
  ...choices.map((connection) => h("option", {
    value: connection.id, selected: connection.id === selectedId,
    text: `${connection.name} · ${connection.plugin?.id || "—"}@${connection.plugin?.version || "—"}`,
  })),
  selectedId && !selected ? h("option", { value: selectedId, selected: true, text: `当前引用 ${selectedId}（连接不可用）` }) : null);
  let proof = null;
  if (selectedId) {
    const test = selected?.lastTest;
    if (!test) proof = h("div", { class: "small muted", "data-testid": `sync-${side}-connection-proof`, text: "该连接尚未测试；建议先在数据连接页完成真实 Worker 测试。" });
    else if (test.state === "pending") proof = h("div", { class: "small muted", "data-testid": `sync-${side}-connection-proof`, text: `连接测试进行中（Worker ${test.workerId || "—"}）。` });
    else if (test.state === "ok") proof = h("div", { class: "small muted", "data-testid": `sync-${side}-connection-proof`, text: `连接已在真实 Worker ${test.workerId || "—"} 测试通过（${formatTime(test.testedAtMs)}）。` });
    else proof = h("div", { class: "small muted", "data-testid": `sync-${side}-connection-proof`, text: `连接最近测试失败：${test.error?.code || "test_failed"}；建议先在数据连接页修复并重新测试。` });
  }
  return h("div", { class: "field sync-connection-picker" },
    h("label", { for: `sync-${side}-connection` }, side === "source" ? "复用数据连接（来源）" : "复用数据连接（写入目标）"),
    select,
    proof,
    h("div", { class: "row between" },
      h("span", { class: "small muted", text: "选择已保存连接会回填插件与非敏感配置；密钥仍由受控引用持有，不回显。" }),
      viewAllowed("connections") ? h("a", { class: "small", href: "#/connections", "data-testid": `sync-${side}-connection-manage` }, "管理数据连接") : null));
}

async function switchSyncConnection(side, id) {
  const form = state.syncForm;
  if (!form) return;
  state.syncFormDirty = true;
  state.syncError = null;
  const key = side === "source" ? "sourceConnectionId" : "targetConnectionId";
  if (!id) { form[key] = ""; render(); return; }
  try {
    const response = await api.connection(id);
    const connection = connectionUnwrap(response);
    if (!connection) throw new ApiError({ code: "connection_not_found", message: "找不到所选数据连接。" });
    const expectedSide = side === "source" ? "source" : "sink";
    if (connection.side !== expectedSide) {
      throw new ApiError({ code: "connection_side_mismatch", kind: "invalid", message: `连接 ${id} 的方向是 ${connection.side}，不能用于${side === "source" ? "来源" : "写入目标"}。` });
    }
    form[key] = connection.id;
    const pluginKey = connectionPluginKey(connection.plugin);
    let detail = null;
    const ref = parsePluginKey(pluginKey);
    if (ref) { try { detail = await getPluginDetail(ref); } catch { detail = null; } }
    if (side === "source") {
      form.sourcePlugin = pluginKey;
      form.sourceConfig = { ...syncDefaultConfig("source", detail), ...(connection.config || {}) };
      for (const managed of SYNC_MANAGED_SOURCE_FIELDS) delete form.sourceConfig[managed];
    } else {
      form.targetPlugin = pluginKey;
      form.targetConfig = { ...syncDefaultConfig("target", detail), ...(connection.config || {}) };
    }
    render();
  } catch (error) {
    state.syncError = error;
    render();
  }
}

function syncConnectionsPanel(record) {
  const currentHash = location.hash || routeHash("sync", { syncId: record.id });
  const bindings = record.connections || null;
  const card = h("section", { class: "card card-pad stack", "data-testid": "sync-connections", id: "sync-connections-section" },
    h("div", { class: "row between" },
      h("h2", {}, icon("link", 22), "数据连接"),
      h("span", { class: "badge muted", "data-testid": "sync-connections-mode", text: bindings ? "已固定连接引用" : "未使用已保存连接" })));
  if (!bindings) {
    card.appendChild(h("p", { class: "small muted", "data-testid": "sync-connections-empty" },
      "本任务未引用已保存的数据连接；端点插件与非敏感配置直接保存在任务中。",
      viewAllowed("connections") ? h("a", { href: "#/connections", "data-testid": "sync-connections-manage" }, " 管理数据连接") : null));
    return card;
  }
  const dl = h("dl", { class: "kv" });
  for (const [side, label] of [["source", "来源连接"], ["target", "写入目标连接"]]) {
    const binding = bindings[side];
    if (!binding) { dl.append(h("dt", { text: label }), h("dd", { class: "muted", text: "未引用已保存连接" })); continue; }
    const known = (state.connections || []).find((connection) => connection.id === binding.id);
    const stale = known && known.revision !== binding.revision;
    dl.append(h("dt", { text: label }), h("dd", {},
      viewAllowed("connections")
        ? h("a", { href: routeHash("connection", { workerId: binding.id, back: currentHash }), "data-testid": `sync-connection-${side}`, text: known?.name || binding.id })
        : h("span", { "data-testid": `sync-connection-${side}`, text: known?.name || binding.id }),
      h("span", { class: "mono small muted", text: ` · ${binding.id} · 保存时修订 r${binding.revision}` }),
      stale ? h("span", { class: "badge warn", "data-testid": `sync-connection-stale-${side}`, text: `连接已到 r${known.revision}，任务仍用保存时配置` }) : null));
  }
  card.appendChild(dl);
  card.appendChild(h("p", { class: "small muted", text: "任务保存时固定连接的非敏感配置与修订；连接后续修改不静默改写本任务。密钥只存在于受控引用中，不进入任务配置或布局。" }));
  return card;
}

const syncFilters = {
  all: ["全部", (task) => task.retirement !== "deleted"],
  stopped: ["已停止", (task) => task.retirement === "stopped"],
  deleted: ["回收站", (task) => task.retirement === "deleted"],
  pending: ["输出待确认", (task) => task.pendingOutput || task.group?.tables?.some((table) => table.pendingOutput)],
  running: ["运行中", (task) => task.status === "running"],
  paused: ["已暂停", (task) => !task.retirement && task.status === "paused"],
  failed: ["失败", (task) => !task.retirement && task.status === "failed"],
  draft: ["草稿", (task) => task.status === "draft"],
  completed: ["已完成", (task) => !task.retirement && task.status === "completed"],
  pausing: ["正在暂停", (task) => task.status === "pausing"],
};

const SYNC_PAGE_SIZE = 20;
function syncListReturnHash() {
  if (state.syncReturnHash) return state.syncReturnHash;
  try { return sessionStorage.getItem("flowra-studio-sync-return") || "#/syncs"; }
  catch { return "#/syncs"; }
}
function rememberSyncReturn(hash) {
  const value = hash || "#/syncs";
  state.syncReturnHash = value;
  try { sessionStorage.setItem("flowra-studio-sync-return", value); } catch { /* session only */ }
}
function syncMatchesQuery(item) {
  const query = state.syncQuery.trim().toLowerCase();
  if (!query) return true;
  const tables = (item.group?.tables || []).map((member) => member.table).join(" ");
  const legacyStatus = item.pendingOutput ? "输出待确认 目标提交待确认 待确认" : "";
  return [item.name, item.id, item.table, item.workerId, tables, legacyStatus].filter(Boolean).join(" ").toLowerCase().includes(query);
}
function syncFilteredItems() {
  const match = (syncFilters[state.syncFilter] || syncFilters.all)[1];
  return state.syncs.filter((item) => match(item) && syncMatchesQuery(item));
}
function syncListUrl() {
  return routeHash("syncs", {
    status: state.syncFilter !== "all" ? state.syncFilter : null,
    q: state.syncQuery,
    page: state.syncsPage,
  });
}
function syncSessionToUrl() {
  const target = syncListUrl();
  if (location.hash !== target) replaceHash(target);
  state.currentHash = location.hash || "#/";
  state.route = parseRoute();
  rememberSyncReturn(target);
  updateNav();
}
function renderSyncPager(total, pages, page) {
  const holder = document.getElementById("sync-pager");
  if (!holder) return;
  const active = document.activeElement;
  const focusTestId = active && holder.contains(active) ? active.dataset.testid : null;
  holder.replaceChildren();
  if (pages <= 1) return;
  const node = pager({
    page, total, pageSize: SYNC_PAGE_SIZE, label: "同步任务分页",
    onPage: (next) => {
      state.syncsPage = next;
      syncSessionToUrl();
      applySyncFilter();
    },
  });
  if (node) holder.appendChild(node);
  if (focusTestId) holder.querySelector(`[data-testid="${focusTestId}"]`)?.focus({ preventScroll: true });
}
function applySyncFilter() {
  const active = state.syncFilter;
  for (const [key, [, matches]] of Object.entries(syncFilters)) {
    const button = document.getElementById("filter-" + key);
    if (!button) continue;
    const count = state.syncs.filter((item) => matches(item) && syncMatchesQuery(item)).length;
    button.hidden = !count && key !== active && key !== "all";
    button.setAttribute("aria-pressed", String(key === active));
    const counter = button.querySelector("span");
    if (counter && counter.textContent !== String(count)) counter.textContent = String(count);
  }
  const filtered = syncFilteredItems();
  const pages = Math.max(1, Math.ceil(filtered.length / SYNC_PAGE_SIZE));
  const page = Math.min(Math.max(1, state.syncsPage), pages);
  if (page !== state.syncsPage) {
    state.syncsPage = page;
    syncSessionToUrl();
  }
  const slice = filtered.slice((page - 1) * SYNC_PAGE_SIZE, page * SYNC_PAGE_SIZE);
  const visible = new Set(slice.map((item) => item.id));
  for (const row of viewEl.querySelectorAll(".sync-card")) {
    row.hidden = !visible.has(row.dataset.syncId);
  }
  const noMatch = document.getElementById("sync-no-match");
  if (noMatch) {
    noMatch.hidden = visible.size > 0;
    noMatch.textContent = state.syncQuery.trim() ? "没有匹配搜索的同步任务" : "当前筛选下没有任务";
  }
  const total = document.getElementById("sync-total");
  const label = "共 " + filtered.length + " 个任务";
  if (total.textContent !== label) total.textContent = label;
  renderSyncPager(filtered.length, pages, page);
}

function revealActiveSyncFilter() {
  const group = document.querySelector(".sync-filters");
  const activeButton = group?.querySelector('button[aria-pressed="true"]:not([hidden])');
  if (!group || !activeButton || group.scrollWidth <= group.clientWidth + 1) return;
  const groupRect = group.getBoundingClientRect();
  const buttonRect = activeButton.getBoundingClientRect();
  if (buttonRect.left < groupRect.left) group.scrollLeft -= groupRect.left - buttonRect.left + 8;
  else if (buttonRect.right > groupRect.right) group.scrollLeft += buttonRect.right - groupRect.right + 8;
}

function syncListRow(item) {
  const key = "sync-card-" + item.id;
  return h("article", { class: "sync-card", "data-testid": key, "data-sync-id": item.id },
    h("div", { class: "sync-name" }, icon("database"),
      h("div", {},
        h("a", { href: routeHash("sync", { syncId: item.id }), "data-testid": "open-sync-" + item.id,
          "aria-label": "打开同步 " + (item.name || item.id), text: item.name || item.id }),
        h("div", { class: "small muted", "data-testid": key + "-source" }))),
    h("div", { class: "sync-state" },
      h("span", { "data-testid": key + "-status" }),
      h("span", { class: "badge warn", "data-testid": key + "-pending", title: "旧称：目标提交待确认；原提交决议已持久化，待目标确认", text: "输出待确认" })),
    h("span", { class: "sync-worker mono", "data-testid": key + "-worker" }),
    h("div", { class: "sync-lag", "data-testid": key + "-lag" },
      h("span", { "data-testid": key + "-lag-badge" }),
      h("span", { class: "badge warn", "data-testid": key + "-backlog" })),
    h("details", { class: "sync-more" },
      disclosureSummary({}, h("span", { "data-testid": key + "-phase" })),
      h("p", { class: "small muted", "data-testid": key + "-summary" }),
      h("p", { class: "small muted", "data-testid": key + "-updated" })),
    icon("next"));
}

function syncSkeletonLine(className) {
  return h("span", { class: `skeleton-block skeleton-line ${className}`, "aria-hidden": "true" });
}

function renderSyncsSkeleton() {
  const rows = [];
  for (let i = 0; i < 4; i += 1) {
    rows.push(h("div", { class: "sync-card skeleton-row", "aria-hidden": "true" },
      h("div", { class: "sync-name" },
        h("span", { class: "skeleton-block skeleton-icon", "aria-hidden": "true" }),
        h("span", { class: "skeleton-stack", "aria-hidden": "true" },
          syncSkeletonLine("sk-w-55"), syncSkeletonLine("skeleton-line-sm sk-w-40"))),
      h("div", { class: "sync-state" },
        syncSkeletonLine("sk-w-45"), syncSkeletonLine("skeleton-line-sm sk-w-65")),
      h("div", { class: "skeleton-cell" }, syncSkeletonLine("sk-w-70")),
      h("div", { class: "skeleton-cell" },
        syncSkeletonLine("sk-w-55"), syncSkeletonLine("skeleton-line-sm sk-w-40")),
      h("div", { class: "skeleton-cell" }, syncSkeletonLine("sk-w-85")),
      h("span", { class: "skeleton-block skeleton-chevron", "aria-hidden": "true" })));
  }
  const filterChips = ["skeleton-chip-sm", "skeleton-chip-md", "skeleton-chip-sm", "skeleton-chip-md"];
  return h("section", {
    class: "skeleton-list", "data-testid": "syncs-skeleton",
    role: "status", "aria-label": "正在加载同步任务",
  },
    h("span", { class: "sr-only", text: "正在加载同步任务" }),
    h("div", { class: "filter-bar skeleton-filter-bar", "aria-hidden": "true" },
      h("div", { class: "filter-tabs skeleton-filters", "aria-hidden": "true" },
        filterChips.map((size) => h("span", { class: `skeleton-block skeleton-chip ${size}`, "aria-hidden": "true" }))),
      h("span", { class: "skeleton-block skeleton-search", "aria-hidden": "true" })),
    h("section", { class: "sync-list skeleton-list", "aria-label": "同步任务占位", "aria-hidden": "true" },
      h("div", { class: "sync-columns skeleton-columns", "aria-hidden": "true" },
        ["sk-w-45", "sk-w-60", "sk-w-60", "sk-w-55", "sk-w-75"].map((width) => h("span", {}, syncSkeletonLine(width))),
        h("span", {}, syncSkeletonLine("skeleton-line-sm sk-w-80"))),
      rows),
    h("div", { class: "list-toolbar skeleton-list-toolbar", "aria-hidden": "true" },
      h("span", { class: "skeleton-block skeleton-line sk-w-15", "aria-hidden": "true" }),
      h("span", { class: "skeleton-pager", "aria-hidden": "true" },
        h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }),
        h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }),
        h("span", { class: "skeleton-block skeleton-page-btn", "aria-hidden": "true" }))));
}

function renderSyncsNotice() {
  const slot = document.getElementById("syncs-notice-slot");
  if (!slot) return;
  slot.replaceChildren();
  if (!state.syncsError) {
    slot.hidden = true;
    return;
  }
  slot.hidden = false;
  slot.appendChild(errorNotice(state.syncsError, {
    title: "读取同步任务失败",
    testId: "syncs-error",
    object: "同步任务列表",
    hint: "请确认 Coordinator 与当前会话仍可用，然后重试。",
    retry: () => { retrySyncsLoad(); },
  }));
}

function renderSyncs() {
  const searchInput = h("input", {
    type: "search", value: state.syncQuery, placeholder: "搜索任务名称、ID 或表名",
    "aria-label": "搜索同步任务", "data-testid": "sync-search",
    onInput: (event) => {
      state.syncQuery = event.target.value;
      state.syncsPage = 1;
      syncSessionToUrl();
      applySyncFilter();
    },
  });
  const refreshButton = h("button", { class: "icon-button", type: "button", title: "刷新", "aria-label": "刷新同步任务",
    "data-testid": "sync-refresh", onClick: () => {
      if (!state.syncsLoaded) retrySyncsLoad();
      else refreshSyncsInPlace({ button: refreshButton });
    } }, icon("refresh"));
  viewEl.appendChild(h("div", { class: "page-head" },
    h("div", {}, h("h1", { text: "同步任务" }), h("p", { class: "page-subtitle", text: "持续把源表变更写入目标；单表同步与多表同步（同步组）分开管理，筛选、搜索和分页保存在地址中。" })),
    h("div", { class: "head-actions" },
      refreshButton,
      h("button", { class: "btn", type: "button", disabled: !canWrite(), "data-testid": "sync-new-group", title: "多表同步（同步组）",
        onClick: () => { location.hash = "#/sync?newGroup=1"; } }, icon("table"), "多表同步"),
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-new", disabled: !canWrite(), onClick: createSyncDraft, title: "新建单表同步" }, icon("add"), "新建单表同步"))));
  if (!canWrite()) {
    viewEl.appendChild(h("div", { class: "notice info", "data-testid": "sync-readonly" },
      h("div", {}, "当前身份为只读，可以查看同步进度、延迟与诊断。")));
  }
  viewEl.appendChild(h("div", { id: "syncs-notice-slot", class: "syncs-notice-slot", "data-testid": "syncs-notice-slot", hidden: true }));
  const loading = state.syncsLoading && !state.syncsLoaded;
  const region = h("div", { class: "syncs-region", "data-testid": "syncs-region", "aria-busy": loading ? "true" : "false" });
  viewEl.appendChild(region);
  if (loading) {
    if (state.syncsSkeletonVisible) region.appendChild(renderSyncsSkeleton());
    return;
  }
  renderSyncsNotice();
  if (state.syncsError && !state.syncsLoaded) return;
  if (!state.syncs.length) {
    region.appendChild(h("div", { class: "card empty-state", "data-testid": "syncs-empty" },
      h("div", { class: "empty-icon" }, icon("sync")),
      h("h2", { text: "还没有同步任务" }),
      h("p", { text: "连接数据源和写入目标，选择数据表并配置同步方式；单表同步承接一张表，多表同步用同步组管理多张表。" }),
      canWrite() && h("div", { class: "actions" },
        h("button", { class: "btn primary", type: "button", "data-testid": "sync-new-empty", onClick: createSyncDraft }, icon("add"), "新建单表同步"))));
    return;
  }
  const filters = h("div", { class: "sync-filters filter-tabs", role: "group", "aria-label": "筛选同步任务" },
    Object.entries(syncFilters).map(([key, [label]]) =>
      h("button", { type: "button", id: "filter-" + key, onClick: () => {
        state.syncFilter = key;
        state.syncsPage = 1;
        syncSessionToUrl();
        applySyncFilter();
        revealActiveSyncFilter();
      } }, label, h("span"))));
  region.append(h("div", { class: "filter-bar" }, filters,
      h("label", { class: "filter-search" }, icon("search"), searchInput)),
    h("section", { class: "sync-list", "aria-label": "同步任务列表", "data-testid": "sync-list" },
      h("div", { class: "sync-columns", "aria-hidden": "true" },
        [["任务名称", "单表同步或同步组名称"], ["状态", "草稿/运行中/暂停/完成/失败/已停止"],
          ["执行节点", "实际执行的 Worker"], ["本批确认耗时", "当前批次确认耗时：从源批次完成到目标确认"],
          ["阶段与进度", "当前阶段、已应用目标序号与增量变更"]].map(([text, title]) => h("span", { title, text }))),
      state.syncs.map(syncListRow),
      h("p", { class: "empty-state", id: "sync-no-match", text: "当前筛选下没有任务" })),
    h("div", { class: "list-toolbar" }, h("p", { id: "sync-total", class: "small muted", role: "status" })),
    h("div", { id: "sync-pager" }));
  rememberSyncReturn(syncListUrl());
  updateSyncsListDom(state.syncs);
  revealActiveSyncFilter();
}

function setSyncText(testid, value) {
  const element = document.querySelector(`[data-testid="${testid}"]`);
  const next = String(value);
  if (element && element.textContent !== next) element.textContent = next;
}

function setSyncBadge(testid, text, tone) {
  const element = document.querySelector(`[data-testid="${testid}"]`);
  if (!element) return;
  const target = element.querySelector("span") || element;
  if (target.textContent !== text) target.textContent = text;
  const className = `badge ${tone}`;
  if (element.className !== className) element.className = className;
}

function syncListItemSummary(item) {
  if (item.group) return groupStatusText(item.group);
  return `阶段：${syncPhaseLabel(item.phase)} · 已应用目标序号 ${item.appliedSeq ?? 0} · 增量变更 ${item.incrementalChanges ?? 0}`;
}

function canPatchSyncsList(beforeItems, freshItems) {
  if (!Array.isArray(beforeItems) || beforeItems.length !== freshItems.length) return false;
  const beforeIds = beforeItems.map((item) => item.id).sort().join("\u0000");
  const freshIds = freshItems.map((item) => item.id).sort().join("\u0000");
  if (beforeIds !== freshIds) return false;
  return freshItems.every((item) => Boolean(document.querySelector(`[data-testid="sync-card-${item.id}"]`)));
}

function updateSyncsListDom(items) {
  for (const item of items) {
    const lag = item.lag || {};
    const key = "sync-card-" + item.id;
    setSyncText("open-sync-" + item.id, item.name || item.id);
    const link = document.querySelector(`[data-testid="open-sync-${item.id}"]`);
    link.setAttribute("aria-label", "打开同步 " + (item.name || item.id));
    const scope = item.group ? (item.group.discovering ? "待发现" : item.group.total + " 张表") : (item.table || "未选表");
    setSyncText(key + "-source", scope + " · " + syncModeLabel(item.mode));
    setSyncText(key + "-worker", item.group ? "动态调度" : item.workerId || "未选 Worker");
    setSyncText(key + "-phase", item.group ? "逐表进度" : syncPhaseLabel(item.phase));
    setSyncText(`sync-card-${item.id}-status`, syncStatusLabel(item.retirement || item.status));
    const statusBadge = document.querySelector(`[data-testid="sync-card-${item.id}-status"]`);
    if (statusBadge) {
      const className = `badge ${syncStatusTone(item.status)}`;
      if (statusBadge.className !== className) statusBadge.className = className;
    }
    const pendingBadge = document.querySelector(`[data-testid="sync-card-${item.id}-pending"]`);
    if (pendingBadge) pendingBadge.classList.toggle("hidden", !syncFilters.pending[1](item));
    setSyncText(`sync-card-${item.id}-summary`, syncListItemSummary(item));
    const latency = lag.endToEndLagMs == null ? syncLagLabel(lag.state) : formatDuration(lag.endToEndLagMs);
    setSyncBadge(key + "-lag-badge", item.group ? "按表查看" : latency, item.group ? "muted" : syncLagTone(lag.state));
    const backlog = document.querySelector(`[data-testid="sync-card-${item.id}-backlog"]`);
    if (backlog) {
      const count = lag.backlogChanges ?? 0;
      const text = `待应用 ${count} 条变更`;
      if (backlog.textContent !== text) backlog.textContent = text;
      backlog.classList.toggle("hidden", !count);
    }
    setSyncText(`sync-card-${item.id}-updated`, `更新于 ${formatTime(item.updatedAtMs)}`);
  }
  applySyncFilter();
}

function syncStepper(record, current) {
  const list = h("ol", { class: "sync-stepper", "aria-label": "五步同步向导" });
  for (const step of record.wizard?.steps || []) {
    const active = step.index === current;
    const button = h("button", {
      type: "button", class: `sync-step ${step.status} ${active ? "active" : ""}`,
      "data-testid": `sync-step-${step.index}`,
      "aria-current": active ? "step" : null,
      disabled: state.syncBusy || (record.group && (!record.revision || state.syncFormDirty) && step.index !== current),
      onClick: () => { state.syncError = null; go("sync", { syncId: record.id, step: step.index }); },
    },
      h("span", { class: "sync-step-index", text: step.status === "completed" ? "✓" : String(step.index) }),
      h("span", { class: "sync-step-title", text: step.title }),
      h("span", { class: "sync-step-status", text: step.status === "completed" ? "已完成" : step.status === "current" ? "进行中" : "待完成" }));
    list.appendChild(h("li", {}, button));
  }
  return list;
}

function syncBlockerList(blockers) {
  if (!blockers.length) return null;
  const list = h("div", { class: "stack" });
  for (const blocker of blockers) {
    list.appendChild(errorNotice({ code: blocker.code, message: blocker.message, path: blocker.path }, {
      title: "同步步骤未完成",
      tone: "warn",
      testId: `sync-blocker-${blocker.code}`,
      object: `同步任务 ${state.sync?.id || "—"} · 步骤 ${blocker.step || "—"}`,
      impact: "当前步骤尚未满足继续或启动条件，任务不会向后推进。",
      next: blockerNext(blocker),
    }));
  }
  return list;
}

function parseGroupTables(value) {
  return value.trim().split(/[\s,，]+/).filter(Boolean);
}

function validateGroupForm() {
  if (!validPolicy()) return false;
  const tables = document.getElementById("group-tables");
  if (tables) {
    const names = parseGroupTables(tables.value);
    const ok = names.length && names.length <= 32 && new Set(names).size === names.length
      && names.every((name) => /^[A-Za-z0-9_$]{1,64}$/.test(name));
    tables.setCustomValidity(ok ? "" : "请填写 1 至 32 个不同表名，每个表名限 1 至 64 个字母、数字、下划线或 $。");
    tables.setAttribute("aria-invalid", String(!ok));
    if (!tables.reportValidity()) return false;
  }
  return document.getElementById("group-shards")?.reportValidity() ?? true;
}

function groupStatusText(group) {
  return "运行 " + group.running + " · 暂停 " + group.paused + " · 完成 " + group.completed + " · 失败 " + group.failed;
}

function groupOptions(record, form) {
  const scope = h("section", { class: "stack group-scope", "aria-label": "群组范围" });
  if (!record.revision) {
    const names = h("div", { class: "field", hidden: form.allTables },
      h("label", { for: "group-tables", text: "源表名称（逗号或换行分隔）" }),
      h("textarea", { class: "input mono", id: "group-tables", "data-testid": "group-tables", rows: 2,
        placeholder: "orders, invoices", value: form.tableNames, disabled: form.allTables,
        onInput: (event) => {
          state.syncFormDirty = true;
          form.tableNames = event.target.value;
          event.target.setCustomValidity("");
          event.target.removeAttribute("aria-invalid");
        } }));
    const automatic = h("label", { class: "sync-confirm-check", hidden: !form.allTables },
      h("input", { type: "checkbox", checked: form.autoIncludeTables, "data-testid": "group-auto-include",
        onChange: (event) => { form.autoIncludeTables = event.target.checked; state.syncFormDirty = true; } }),
      "持续同步时自动纳入新表。仅当目标表为空且字段匹配时自动启动，预检失败后需修复并恢复。");
    scope.append(h("div", { class: "field" },
      h("label", { for: "group-scope", text: "同步范围" }),
      h("select", { id: "group-scope", "data-testid": "group-scope",
        onChange: (event) => {
          state.syncFormDirty = true;
          form.allTables = event.target.value === "all";
          names.hidden = form.allTables;
          names.querySelector("textarea").disabled = form.allTables;
          automatic.hidden = !form.allTables;
        } },
        h("option", { value: "selected", selected: !form.allTables, text: "指定表" }),
        h("option", { value: "all", selected: form.allTables, text: "整库发现" }))),
    names, automatic, h("p", { class: "small muted", text: "每组最多 32 张表。保存后不能手动增删成员，请先核对范围。" }));
  } else {
    scope.append(h("p", { text: record.group.discovering ? "整库发现尚未完成" : "已固定表集合 · " + record.group.tables.map((m) => m.table).join("、") }));
  }
  scope.append(h("div", { class: "field" },
    h("label", { for: "group-shards", text: "每表主键范围分片上限" }),
    h("input", { type: "number", id: "group-shards", class: "input", min: 1, max: 16, step: 1, required: true,
      "data-testid": "group-shards", value: form.rangeShards,
      onInput: (event) => { state.syncFormDirty = true; form.rangeShards = event.target.valueAsNumber; } }),
    h("p", { class: "small muted", text: "1 至 16 个分片，按可用主键范围切分。所有分片对齐后按表提交，各表独立推进。" })),
  renderSettings(form));
  return scope;
}

// Each table owns its preflight, mapping and checkpoint. Never use the
// parent record's single-table wizard as authorization to start a group.
function syncWizardView(record) {
  if (!record.group) return record;
  const members = record.members || [];
  const every = (ok) => members.length > 0 && members.length === record.group.total && members.every(ok);
  const complete = [Boolean(record.revision && !record.group.discovering),
    ...[1, 2, 3].map((i) => every((m) => m.wizard?.steps?.[i]?.status === "completed")), false];
  const currentStep = complete.indexOf(false) + 1;
  const blockers = members.flatMap((member) => (member.wizard?.blockers || []).map((b) => ({
    ...b, message: member.table + " · " + b.message,
  })));
  const steps = ["连接", "逐表检查", "方式", "映射", "确认"].map((title, i) => ({
    title, index: i + 1, status: complete[i] ? "completed" : currentStep === i + 1 ? "current" : "pending",
  }));
  return { ...record,
    wizard: { currentStep, steps, blockers, scopeCurrent: complete[1], readyToStart: every((m) => m.wizard?.readyToStart) },
    mapping: { status: every((m) => m.mapping?.status === "matched") && complete[2] ? "matched" : "unknown",
      hasExistingRows: members.some((m) => m.mapping?.hasExistingRows) },
  };
}

function syncMappingTable(mapping, prefix = "") {
  const rows = h("tbody");
  for (const column of mapping.columns) {
    const target = column.target || {};
    const statusText = { matched: "一致", missing_target: "目标缺列", type_narrowing: "类型收窄", changed: "不一致" }[column.status] || column.status;
    const tone = column.status === "matched" ? "ok" : "danger";
    rows.appendChild(h("tr", { "data-testid": `${prefix}sync-mapping-row-${column.name}` },
      h("td", { class: "mono", text: column.name }),
      h("td", { class: "mono", text: `${column.source?.type || ""} · ${column.source?.native || ""}` }),
      h("td", { class: "mono", text: target.name ? `${target.type} · ${target.native || ""}` : "—" }),
      h("td", {}, h("span", { class: `badge ${tone}`, text: statusText }))));
  }
  return h("div", { class: "stack" },
    h("div", { class: "section-title" }, h("h3", { text: `字段映射 · ${mapping.matchedColumns ?? 0}/${mapping.sourceColumns ?? mapping.columns.length} 自动匹配` })),
    h("div", { class: "table-wrap" },
      h("table", { class: "sync-table", "data-testid": prefix + "sync-mapping-table" },
        h("thead", {}, h("tr", {}, h("th", { text: "字段" }), h("th", { text: "源类型" }), h("th", { text: "目标类型" }), h("th", { text: "状态" }))),
        rows)));
}

function groupMemberChecks(record, mapping) {
  const list = h("div", { class: "stack", "data-testid": "group-checks" });
  for (const member of record.members || []) {
    const ok = member.wizard?.steps?.[1]?.status === "completed";
    const blockers = (member.wizard?.blockers || []).filter((b) => b.code !== "mapping_unconfirmed");
    const pending = blockers.some((b) => b.code === "check_running");
    const match = member.mapping?.status === "matched";
    const ready = ok && match && !blockers.length;
    const details = h("details", { class: "group-member", open: !ready && !pending, "data-testid": "group-check-" + member.table },
      disclosureSummary({}, h("strong", { class: "mono", text: member.table }),
        h("span", { class: "badge " + (ready ? "ok" : "warn"),
          text: ready ? "映射一致 · " + member.mapping.columns.length + " 列" : pending ? "正在检查" : ok ? "请核对" : "等待检查" })));
    if (blockers.length) details.append(syncBlockerList(blockers));
    if (member.mapping?.hasExistingRows) details.append(h("p", { class: "notice warn", text: "目标已有数据，基线将覆盖同键行并删除多余行。" }));
    if (member.mapping?.columns?.length) details.append(syncMappingTable(member.mapping, member.id));
    if (!mapping) details.append(h("p", { class: "muted small", text: "同步单元 " + member.id }));
    list.append(details);
  }
  return list;
}

function renderSyncWizard(record) {
  const eventSink = record.checks?.target?.result?.sink?.mappingMode === "event-v1";
  const pagedFeed = record.checks?.source?.result?.preflight?.kind === "ordered-feed-v1";
  record = syncWizardView(record);
  const form = state.syncForm;
  if (!form) {
    viewEl.appendChild(h("div", { class: "card card-pad muted", text: "正在准备同步向导…" }));
    return;
  }
  const step = Math.min(5, Math.max(1, Number(state.route.step) || record.wizard?.currentStep || 1));
  const busy = state.syncBusy;
  const card = h("section", { class: "card card-pad stack sync-wizard", "data-testid": "sync-wizard" });
  card.appendChild(h("div", { class: "row between sync-wizard-head" },
    h("div", { class: "field sync-name-field" },
      h("label", { for: "sync-name" }, "任务名称"),
      h("input", { class: "input", id: "sync-name", "data-testid": "sync-name", value: form.name,
        onInput: (event) => { state.syncFormDirty = true; form.name = event.target.value; } })),
    h("div", { class: "sync-wizard-progress small muted", "data-testid": "sync-wizard-progress", text: `第 ${step} 步 / 共 5 步 · 修订 ${record.revision}` })));
  card.appendChild(syncStepper(record, step));
  const blockers = syncStepBlockers(record, ["connections", "tables", "mode", "mapping", "confirm"][step - 1]);
  const body = h("div", { class: "stack sync-step-body", "data-testid": `sync-step-body-${step}` });
  const loadFieldError = state.syncError;
  if (loadFieldError) {
    const actionLabel = state.syncError.path && String(state.syncError.path).includes("/config/") ? "请修正对应字段" : "请检查输入";
    const hint = syncErrorHint(loadFieldError.code);
    body.appendChild(errorNotice(loadFieldError, {
      title: "同步操作未完成",
      testId: "sync-error",
      object: `同步任务 ${record.id} · 第 ${step} 步`,
      impact: "当前步骤的请求未完成，任务未继续推进；已提交的目标数据保持不变。",
      next: hint || `${actionLabel}后重试。`,
    }));
  }

  if (step === 1) {
    body.appendChild(h("p", { class: "muted", text: record.group
      ? "调度器按表与分片选择合格的 Worker。所有候选节点都需安装指定版本的原生插件并配置相同连接别名。"
      : "选择执行同步的 Worker 及其已启用插件，通过私有别名引用连接凭证。" }));
    if (!state.syncPluginLoading) {
      const sourceDetail = state.pluginDetails.get(form.sourcePlugin) || null;
      const targetDetail = state.pluginDetails.get(form.targetPlugin) || null;
      const flowWarning = syncFlowWarning();
      if (record.group) body.append(groupOptions(record, form));
      else body.appendChild(h("div", { class: "field" },
        h("label", { for: "sync-worker" }, "执行 Worker（固定，不自动改用其他节点）"),
        syncWorkerSelect(form.workerId)));
      body.appendChild(h("div", { class: "sync-endpoint-grid" },
        h("section", { class: "sync-endpoint" },
          h("h3", {}, icon("table", 20), "来源（读取数据）"),
          viewAllowed("connections") ? syncConnectionPicker("source", form) : null,
          h("div", { class: "field" }, h("label", {}, "来源插件版本（数据源）"), syncPluginSelect("source", form.sourcePlugin),
            syncEndpointGuidance("source", form.sourcePlugin),
            form.sourcePlugin ? h("a", { class: "btn small ghost", href: pluginDetailHref(parsePluginKey(form.sourcePlugin), location.hash || "#/sync"), "data-testid": "sync-source-plugin-center" }, icon("plug", 14), "查看来源插件版本详情") : null),
          syncRenderPluginFields("source", sourceDetail)),
        h("section", { class: "sync-endpoint" },
          h("h3", {}, icon("play", 20), "写入目标（写出数据）"),
          viewAllowed("connections") ? syncConnectionPicker("target", form) : null,
          h("div", { class: "field" }, h("label", {}, "写入目标插件版本（写入目标）"), syncPluginSelect("target", form.targetPlugin),
            syncEndpointGuidance("target", form.targetPlugin),
            form.targetPlugin ? h("a", { class: "btn small ghost", href: pluginDetailHref(parsePluginKey(form.targetPlugin), location.hash || "#/sync"), "data-testid": "sync-target-plugin-center" }, icon("plug", 14), "查看目标插件版本详情") : null,
            flowWarning ? h("div", { class: "notice warn sync-flow-warning", "data-testid": "sync-flow-warning" }, icon("info", 18),
              h("div", {}, h("strong", { text: "流向提示 · " }), flowWarning)) : null),
          syncRenderPluginFields("target", targetDetail))));
      const sourceFamily = syncPluginFamilyForRef("source", form.sourcePlugin);
      const targetFamily = syncPluginFamilyForRef("target", form.targetPlugin);
      if (sourceFamily === "native" || targetFamily === "native") {
        body.appendChild(h("div", { class: "notice info", "data-testid": "sync-runtime-hint" },
          icon("info", 18),
          h("div", {}, h("strong", { text: "Rust 原生同步 · " }),
            "两端固定为原生连接器，需要 Coordinator 启用显式共享元数据与对象存储。检查点决议先于目标写入持久化；输出待确认时只重试原批次，不能校准。")));
      }
      if (sourceFamily && targetFamily && sourceFamily !== targetFamily) {
        body.appendChild(errorNotice({ code: "mixed_sync_runtime", message: "来源与目标必须同为 Rust 原生插件或同为历史进程插件。" }, {
          title: "来源与写入目标运行时不一致",
          testId: "sync-runtime-mismatch",
          object: "来源与写入目标插件运行时",
          impact: "两端运行时不一致，无法保存或测试该同步组合。",
          next: ERROR_GUIDANCE.mixed_sync_runtime.next,
        }));
      }
    } else {
      body.appendChild(h("div", { class: "notice info" }, h("span", { class: "spin" }), "正在加载插件表单…"));
    }
    if (!record.group) body.appendChild(h("div", { class: "sync-check-grid" },
      syncCheckNotice("source", record.checks?.source),
      syncCheckNotice("target", record.checks?.target)));
    const step1Complete = record.wizard?.steps?.[0]?.status === "completed";
    body.appendChild(h("div", { class: "actions-row" },
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-test-button", disabled: busy, onClick: syncSaveAndTest },
        icon(busy ? "refresh" : "play", 18), busy ? "正在提交只读检查…" : record.group ? "保存并检查范围" : "保存并测试连接"),
      h("button", { class: "btn", type: "button", "data-testid": "sync-next-1",
        disabled: busy || !step1Complete || state.syncFormDirty,
        onClick: () => { go("sync", { syncId: record.id, step: 2 }); }, text: record.group ? "下一步：逐表检查" : "下一步：选表" })));
  } else if (step === 2 && record.group) {
    const discovering = record.group.discovering;
    const checking = record.checks?.source?.state === "pending" || record.wizard.blockers.some((b) => b.code === "check_running");
    body.append(h("h3", { text: discovering ? "整库发现" : "逐表检查 · " + record.group.total + " 张表" }),
      h("p", { class: "muted", text: "只读检查源字段与目标结构。整库发现后，请对清单内所有成员执行一次检查。" }));
    if (discovering && record.checks?.source) body.append(syncCheckNotice("source", record.checks.source));
    body.append(groupMemberChecks(record, false),
      h("div", { class: "actions-row" },
        h("button", { class: "btn ghost", type: "button", onClick: () => go("sync", { syncId: record.id, step: 1 }), text: "上一步" }),
        h("button", { class: "btn", type: "button", "data-testid": "sync-table-check-button",
          disabled: busy || checking, onClick: syncSaveAndTest }, icon("refresh"), discovering ? "重新发现" : "检查全部成员"),
        h("button", { class: "btn primary", type: "button", "data-testid": "sync-next-2",
          disabled: busy || !record.wizard.scopeCurrent || state.syncFormDirty,
          onClick: () => go("sync", { syncId: record.id, step: 3 }), text: "下一步：同步方式" })));
  } else if (step === 2) {
    body.appendChild(h("p", { class: "muted", text: "搜索并选择一张源表。检查会在指定 Worker 上读取源表字段与目标端当前表结构，不写入目标。" }));
    const tables = syncAvailableTables(record);
    const selected = form.table;
    const search = h("input", {
      class: "input", id: "sync-table-search", type: "search", placeholder: "搜索表名", "aria-label": "搜索表名",
      "data-testid": "sync-table-search", value: state.syncTableSearch,
      onInput: (event) => {
        state.syncTableSearch = event.target.value;
        const query = event.target.value.toLowerCase();
        document.querySelectorAll("[data-sync-table-option]").forEach((el) => {
          el.hidden = Boolean(query) && !el.dataset.syncTableOption.toLowerCase().includes(query);
        });
      },
    });
    const choices = [...tables];
    if (selected && !choices.includes(selected)) choices.push(selected);
    let tableList;
    if (!choices.length) {
      tableList = h("div", { class: "notice info", "data-testid": "sync-tables-empty" },
        h("div", {}, "尚未读取到表列表。请回到第 1 步完成连接测试；如果上方检查失败，请修正该字段后重试。"));
    } else {
      tableList = h("div", { class: "sync-table-list", "data-testid": "sync-tables" });
      for (const name of choices) {
        tableList.appendChild(h("button", {
          type: "button", class: `sync-table-option ${form.table === name ? "active" : ""}`,
          "data-testid": `sync-table-${name}`, "data-sync-table-option": name,
          "aria-pressed": form.table === name ? "true" : "false",
          onClick: () => { state.syncFormDirty = true; form.table = name; render(); },
        }, icon("table", 18), h("span", { class: "mono", text: name })));
      }
    }
    body.appendChild(h("div", { class: "sync-table-picker" },
      h("div", { class: "field" }, h("label", { for: "sync-table-search" }, "搜索库表"), search), tableList));
    body.appendChild(h("div", { class: "row" },
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-table-check-button", disabled: busy || !form.table, onClick: syncSaveAndTest },
        icon("refresh", 18), busy ? "正在检查所选表…" : "保存所选表并检查")));
    body.appendChild(h("div", { class: "sync-check-grid" },
      syncCheckNotice("source", record.checks?.source),
      syncCheckNotice("target", record.checks?.target)));
    const schema = record.wizard?.scopeCurrent && record.checks?.source?.state === "ok"
      ? record.checks.source.result?.schema : null;
    if (Array.isArray(schema) && schema.length) {
      const columns = h("table", { class: "sync-table", "data-testid": "sync-source-columns" },
        h("thead", {}, h("tr", {}, ...["字段", "类型", "原生类型", "可空", "主键"].map((title) => h("th", { text: title })))),
        h("tbody", {}, ...schema.map((column) => h("tr", {},
          h("td", { class: "mono", text: column.name }),
          h("td", { text: column.type }),
          h("td", { class: "mono", text: column.native || "—" }),
          h("td", { text: column.nullable ? "是" : "否" }),
          h("td", { text: column.primary ? "主键" : "" })))));
      body.appendChild(h("div", { class: "stack" },
        h("div", { class: "section-title" }, h("h3", { text: `表 ${selected} 的源字段` })),
        h("div", { class: "table-wrap" }, columns)));
    }
    if (blockers.length) body.appendChild(syncBlockerList(blockers));
    const step2Complete = record.wizard?.steps?.[1]?.status === "completed";
    body.appendChild(h("div", { class: "actions-row" },
      h("button", { class: "btn ghost", type: "button", onClick: () => go("sync", { syncId: record.id, step: 1 }), text: "上一步" }),
      h("button", { class: "btn", type: "button", "data-testid": "sync-next-2",
        disabled: busy || !step2Complete || state.syncFormDirty,
        onClick: () => { go("sync", { syncId: record.id, step: 3 }); }, text: "下一步：同步方式" })));
  } else if (step === 3) {
    body.appendChild(h("p", { class: "muted", text: eventSink ? "事件输出按顺序追加。发生重试时下游应按事件 ID 去重。" : "默认推荐全量加实时增量。仅快照在目标端对账写入基线后直接完成；实时增量会按固定间隔在源端读取下一个批次。" }));
    const modes = h("div", { class: "sync-mode-grid", role: "radiogroup", "aria-label": "同步方式" });
    for (const [value, title, description] of [
      ["full_and_incremental", "全量 + 实时增量", eventSink ? "先发送快照，再持续发送新增、修改和删除事件。" : "先建立一致快照并写入基线，再持续按批追平 binlog 增量；可暂停、恢复、校准。"],
      ["snapshot_only", "仅快照", pagedFeed ? "分页变更流需要持续同步。" : eventSink ? "发送一次基线后停止。" : "只建立一次一致快照并对账写入目标基线，完成后标记为已完成，不订阅增量。"],
    ]) {
      modes.appendChild(h("label", { class: `sync-mode-card ${form.mode === value ? "active" : ""}`, "data-testid": `sync-mode-${value}` },
        h("input", { type: "radio", name: "sync-mode", value, checked: form.mode === value,
          disabled: value === "snapshot_only" && (form.autoIncludeTables || pagedFeed),
          onChange: () => { state.syncFormDirty = true; form.mode = value; render(); } }),
        h("div", {}, h("strong", { text: title }), h("p", { class: "small muted", text: description }))));
    }
    body.appendChild(modes);
    if (form.autoIncludeTables) body.append(h("p", { class: "notice info", text: "已选择自动纳入新表，需持续同步。新表的目标必须为空且映射一致。" }));
    const preflight = record.checks?.source?.result?.preflight;
    if (preflight?.kind === "ordered-feed-v1") {
      body.appendChild(h("div", { class: "card sync-preflight" },
        h("h3", { text: "变更流预检" }),
        h("p", { text: `源代次 ${preflight.generation} · 最早序号 ${preflight.floor} · 下一序号 ${preflight.next}。快照按页发送，请选择持续同步。` })));
    } else if (preflight) {
      body.appendChild(h("div", { class: "card sync-preflight" },
        h("h3", { text: "源日志预检与读取范围" }),
        h("dl", { class: "kv" },
          h("dt", { text: "MySQL 版本" }), h("dd", { text: preflight.version || "—" }),
          h("dt", { text: "日志格式" }), h("dd", { text: `${preflight.format || "—"} / ${preflight.rowImage || "—"}` }),
          h("dt", { text: "行元数据" }), h("dd", { text: preflight.rowMetadata || "（未检查；请重新测试）" }),
          h("dt", { text: "校验" }), h("dd", { text: preflight.checksum || "（未检查；请重新测试）" }),
          h("dt", { text: "日志保留" }), h("dd", { text: preflight.retentionSeconds !== undefined ? `${preflight.retentionSeconds} 秒` : "—" }),
          h("dt", { text: "当前低位点" }), h("dd", { class: "mono", text: formatPosition(preflight.low) }))));
    }
    if (form.mode !== record.mode) {
      body.appendChild(h("div", { class: "notice warn", "data-testid": "sync-mode-changed" },
        h("div", {}, "同步方式已修改，保存后会清除检查并重新提交源/目标只读测试。")));
    }
    if (blockers.length) body.appendChild(syncBlockerList(blockers));
    const step3Complete = record.wizard?.steps?.[2]?.status === "completed";
    body.appendChild(h("div", { class: "actions-row" },
      h("button", { class: "btn ghost", type: "button", onClick: () => go("sync", { syncId: record.id, step: 2 }), text: "上一步" }),
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-save-mode", disabled: busy, onClick: syncSaveMode },
        icon("save", 18), busy ? "正在保存并检查…" : "保存方式"),
      h("button", { class: "btn", type: "button", "data-testid": "sync-next-3",
        disabled: busy || !step3Complete || state.syncFormDirty || form.mode !== record.mode,
        onClick: () => { go("sync", { syncId: record.id, step: 4 }); }, text: "下一步：字段映射" })));
  } else if (step === 4) {
    body.appendChild(h("p", { class: "muted", text: eventSink ? "逐列核对源字段。事件保留源字段名，消息值按所选格式编码。请确认下游能处理主键变化、空值和删除事件。" : "系统按同名列自动匹配源与目标字段，并标出缺失列、类型收窄、主键不一致与目标已有数据。当前版本只支持同表同名、同名列的一对一映射，不支持改目标表名或脱敏。" }));
    const mapping = record.mapping || {};
    if (record.wizard?.scopeCurrent !== true || (!record.group && (!mapping.status || mapping.status === "unknown"))) {
      body.appendChild(h("div", { class: "notice warn", "data-testid": "sync-mapping-stale" },
        h("div", {}, "需要先对所选表重新执行只读检查，才能分析目标表字段与已有数据。"),
        h("button", { class: "btn small", type: "button", "data-testid": "sync-mapping-retest", disabled: busy, onClick: syncSaveAndTest, text: "重新测试表结构" })));
    }
    if (blockers.length) body.appendChild(syncBlockerList(blockers));
    if (record.group) body.append(groupMemberChecks(record, true));
    if (Array.isArray(mapping.columns) && mapping.columns.length) {
      body.appendChild(syncMappingTable(mapping));
    }
    if (mapping.targetTableExists === false) {
      body.appendChild(errorNotice({ code: "target_table_missing", message: "目标表不存在。请先在目标库创建与源表一致的表，再重新测试；Flowra 不会自动执行建表 DDL。" }, {
        title: "写入目标表不存在",
        testId: "sync-target-table-missing",
        object: `写入目标表 ${form.table || "—"}`,
        impact: "同步无法写入目标表；尚未启动任何目标写入。",
        next: BLOCKER_GUIDANCE.target_table_missing,
      }));
    }
    if (mapping.ledgerExists) {
      body.appendChild(errorNotice({ code: "target_ledger_exists", message: "目标表已有 Flowra 同步账本（用于去重与幂等）。请打开原同步任务继续或校准，或在备份后显式清理 _flowra_sink_* 再新建任务。" }, {
        title: "目标表已有同步账本",
        testId: "sync-ledger-exists",
        object: `写入目标表 ${form.table || "—"} 的目标账本`,
        impact: "同一目标表不能静默覆盖旧任务的去重账本，启动被阻止。",
        next: BLOCKER_GUIDANCE.target_ledger_exists,
      }));
    }
    if (Array.isArray(mapping.extraTargetColumns) && mapping.extraTargetColumns.length) {
      body.appendChild(errorNotice({ code: "target_extra_columns", message: `目标表多余列：${mapping.extraTargetColumns.join(", ")}` }, {
        title: "目标表列与源表不一致",
        testId: "sync-target-extra-columns",
        object: `写入目标表 ${form.table || "—"}`,
        impact: "目标表存在源表没有的列，字段映射无法通过。",
        next: BLOCKER_GUIDANCE.target_extra_columns,
      }));
    }
    if (mapping.hasExistingRows) {
      body.appendChild(h("div", { class: "notice warn", "data-testid": "sync-existing-rows" },
        icon("warning", 18),
        h("div", {}, h("strong", { text: "目标表已有数据。" }),
          "启动基线会按主键覆盖全部源行，并删除目标表中源端不存在的主键行。计划执行的 DDL：无（不会自动建表或改列）。")));
    }
    const mappingMatched = mapping.status === "matched" && !blockers.some((b) => b.code !== "mapping_unconfirmed");
    const confirmBox = h("label", { class: "sync-confirm-check" },
      h("input", { type: "checkbox", "data-testid": "sync-mapping-confirm", checked: Boolean(form.mappingConfirmed),
        disabled: busy || !mappingMatched,
        onChange: (event) => { state.syncFormDirty = true; form.mappingConfirmed = event.target.checked;
          viewEl.querySelector('[data-testid="sync-confirm-mapping"]').disabled = !event.target.checked; } }),
      h("span", {}, eventSink ? "我已核对事件中的源字段、输出分区和消息格式，了解重试可能重复投递。" : "我已核对自动匹配的字段、类型与目标已有数据；允许按主键对账写入并在基线中删除目标多余行。"));
    body.appendChild(confirmBox);
    body.appendChild(h("div", { class: "actions-row" },
      h("button", { class: "btn ghost", type: "button", onClick: () => go("sync", { syncId: record.id, step: 3 }), text: "上一步" }),
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-confirm-mapping",
        disabled: busy || !mappingMatched || !form.mappingConfirmed,
        onClick: syncConfirmMapping }, icon("check", 18), busy ? "正在保存映射…" : "确认映射并继续")));
  } else {
    body.appendChild(h("p", { class: "muted", text: record.group
      ? "各表单独建立基线并在目标端按表提交。暂停时各自在批次边界停下，不保证跨表同时提交。"
      : "核对以下配置和影响。启动后由指定 Worker 的进程插件执行数据读取与写入，Coordinator 只编排作业和记录有界结果。" }));
    const summary = h("dl", { class: "kv sync-summary" });
    summary.append(
      h("dt", { text: "任务" }), h("dd", { text: `${form.name || record.id} · ${record.id}` }),
      h("dt", { text: "执行 Worker" }), h("dd", { class: "mono", text: record.group ? "动态选择" : form.workerId || "未选择" }),
      h("dt", { text: "来源插件" }), h("dd", {}, h("div", { text: pluginDisplayNameByKey(form.sourcePlugin) }), h("div", { class: "mono small", text: `${form.sourcePlugin} · ${JSON.stringify(form.sourceConfig)}` })),
      h("dt", { text: "写入目标插件" }), h("dd", {}, h("div", { text: pluginDisplayNameByKey(form.targetPlugin) }), h("div", { class: "mono small", text: `${form.targetPlugin} · ${JSON.stringify(form.targetConfig)}` })),
      h("dt", { text: "运行时" }), h("dd", { "data-testid": "sync-confirm-runtime", text: `${syncRuntimeLabel(syncPluginFamilyForRef("source", form.sourcePlugin))} / ${syncRuntimeLabel(syncPluginFamilyForRef("target", form.targetPlugin))}` }),
      h("dt", { text: "表与方式" }), h("dd", { text: (record.group ? record.members.map((m) => m.table).join("、") : form.table || "未选表") + " · " + syncModeLabel(form.mode) }),
      h("dt", { text: "调度" }), h("dd", { text: record.group ? groupPolicyText(record)
        : `仅限 ${form.workerId || "指定 Worker"} · 优先级 ${priorities[record.scheduling?.priority] || record.scheduling?.priority || "普通"} · 每批 1 个单元 · 单次插件时限 ${record.scheduling?.timeoutMs ?? 60000} ms` }));
    const targetPlugin = (state.plugins || []).find((plugin) => pluginRefKey(plugin) === form.targetPlugin);
    if (eventSink) {
      const { destination, format } = record.checks.target.result.sink;
      summary.append(h("dt", { text: "事件输出" }), h("dd", { text: `${destination} · ${format} · 至少一次` }));
    }
    if (targetPlugin?.outputLevel) {
      summary.append(h("dt", { text: "输出等级声明" }), h("dd", {}, h("span", { class: "badge ok", text: targetPlugin.outputLevel })));
    }
    body.appendChild(h("div", { class: "card sync-summary-card" }, summary));
    if (record.mapping?.hasExistingRows) {
      body.appendChild(h("div", { class: "notice warn" },
        h("div", {}, h("strong", { text: "目标端覆盖与删除：" }),
          "目标表已有数据；启动基线的单个目标事务会覆盖全部源键并删除目标端多余行。")));
    }
    if (form.mode === "full_and_incremental") {
      body.appendChild(h("div", { class: "notice info" },
        h("div", {}, "建立全量基线后，增量轮询的最短等待为 ", h("strong", { text: `${record.pollIntervalMs} ms` }),
          "。暂停会在当前批次目标提交完成后生效。日志断档时停止并给出诊断，不会跳过缺口。")));
    }
    body.appendChild(drainHelpDetails({ testId: "sync-drain-help" }));
    const wizardBlockers = record.wizard?.blockers || [];
    if (wizardBlockers.length) body.appendChild(syncBlockerList(wizardBlockers));
    body.appendChild(h("div", { class: "actions-row" },
      h("button", { class: "btn ghost", type: "button", onClick: () => go("sync", { syncId: record.id, step: 4 }), text: "上一步" }),
      h("button", { class: "btn primary", type: "button", "data-testid": "sync-start-button",
        disabled: busy || record.wizard?.readyToStart !== true || state.syncFormDirty,
        onClick: syncStart }, icon("play", 18), busy ? "正在启动同步…" : "启动同步")));
  }
  card.appendChild(body);
  if (!canWrite() || record.groupParent) {
    card.querySelectorAll("input, select, textarea, .btn.primary, [data-testid=sync-table-check-button]").forEach((control) => { control.disabled = true; });
  }
  viewEl.appendChild(card);
}

function syncMetric(label, value, testid) {
  return h("div", { class: "sync-metric" },
    h("span", { class: "sync-metric-label", text: label }),
    h("strong", { "data-testid": testid, text: value }));
}

function renderCalibrationPanel() {
  const calibration = state.syncCalibration;
  if (!calibration) return null;
  const scope = calibration.preview?.scope || {};
  const card = h("section", { class: "card card-pad stack sync-calibration", "data-testid": "sync-calibration-panel" });
  card.appendChild(h("div", { class: "row between" },
    h("h2", {}, icon("warning", 24), "校准范围预览"),
    h("span", { class: "badge danger", text: "需要明确确认" })));
  card.appendChild(h("div", { class: "notice warn" },
    icon("warning", 18),
    h("div", {}, h("strong", { text: "破坏性范围： " }),
      "将重新读取源表当前快照作为新基线，在目标表单事务内覆盖全部源键并删除目标端多余行；旧句柄保持失效。确认前尚未执行。" )));
  card.appendChild(h("dl", { class: "kv" },
    h("dt", { text: "受影响表" }), h("dd", { class: "mono", "data-testid": "sync-calibration-table", text: scope.affectedTable || "—" }),
    h("dt", { text: "源端读取" }), h("dd", { text: scope.source?.readsAllRows ? `重读源表全部行 · 新快照 ${scope.source?.newSnapshotId || "—"}` : "—" }),
    h("dt", { text: "目标端覆盖" }), h("dd", { text: scope.target?.overwritesMatchingKeys ? "覆盖目标表全部源键（目标已有键值会被源快照覆盖）" : "—" }),
    h("dt", { text: "目标端删除" }), h("dd", { "data-testid": "sync-calibration-delete", text: scope.target?.deletesExtraTargetRows ? "删除目标表中源端不存在的主键行（目标多余行）" : "—" }),
    h("dt", { text: "上一代次" }), h("dd", { class: "mono", text: `generation ${scope.lineage?.previousGeneration ?? "—"} · 目标 seq ${scope.lineage?.previousAppliedSeq ?? "—"} · head ${scope.lineage?.previousAppliedHead || "—"}` }),
    h("dt", { text: "旧写入" }), h("dd", { text: scope.lineage?.oldHandlesRemainStale ? "旧源句柄与旧目标批次保持失效，不能继续写入。" : "—" }),
    h("dt", { text: "不会改变" }), h("dd", { text: (scope.notAffected || []).join("；") || "—" })));
  card.appendChild(h("p", { class: "small muted", text: `确认令牌仅对本次校准范围有效，过期时间：${formatTime(calibration.expiresAtMs)}。` }));
  card.appendChild(h("div", { class: "actions-row" },
    h("button", { class: "btn danger", type: "button", "data-testid": "sync-calibrate-confirm", disabled: state.syncBusy, onClick: syncConfirmCalibration },
      icon("heal", 18), state.syncBusy ? "正在提交校准…" : "确认重新校准（覆盖并删除多余行）"),
    h("button", { class: "btn ghost", type: "button", "data-testid": "sync-calibrate-cancel", disabled: state.syncBusy, onClick: cancelSyncCalibration, text: "取消" })));
  return card;
}

function syncDiagnosticTone(status) {
  if (status === "error") return "danger";
  if (status === "waiting" || status === "pausing" || status === "paused") return "warn";
  if (status === "incomplete") return "muted";
  return "ok";
}

function syncDiagnosticLiveText(live) {
  if (!live?.state) return "";
  return `当前子作业 ${live.jobId || "—"}：${live.state}${live.reason ? ` · 等待原因 ${live.reason}` : ""}${live.waitedMs !== undefined ? ` · 已等待 ${live.waitedMs} ms` : ""}`;
}

function syncDiagnosticIssuesNodes(record, diagnostics) {
  const pendingOutput = Boolean(record.progress?.checkpoint?.pendingOutput);
  const canCalibrate = record.checks?.target?.result?.sink?.mappingMode !== "event-v1" && (record.status === "paused" || record.status === "failed") && !pendingOutput;
  const nodes = [];
  for (const item of diagnostics.issues || []) {
    const tone = item.severity === "error" ? "error" : item.severity === "warning" ? "warn" : "info";
    const nextFromActions = Array.isArray(item.actions) && item.actions.length
      ? item.actions.map((action) => action.title || action.id).filter(Boolean).join("；")
      : "";
    const g = errorGuidance({ code: item.code, message: item.message, path: item.path }, {
      object: `同步任务 ${record.id} · 表 ${record.table || "—"}`,
      impact: item.severity === "error"
        ? "当前问题阻断同步继续推进；已提交的目标数据与检查点保持原样。"
        : item.severity === "warning"
          ? "同步可能等待或需要处理；未确认的批次不会被跳过。"
          : "信息提示，当前未修改目标数据。",
      next: nextFromActions || blockerNext(item),
    });
    const box = h("div", { class: `notice ${tone}`, "data-testid": `sync-issue-${item.code}` },
      icon(item.severity === "error" || item.severity === "warning" ? "warning" : "info", 18),
      h("div", { class: "stack sync-issue" },
        h("div", {}, h("strong", { class: "mono", text: item.code || "issue" }), item.message ? ` · ${item.message}` : ""),
        item.path ? h("div", { class: "small mono", text: item.path }) : null,
        errorFacts(g, { compact: true }),
        Array.isArray(item.actions) && item.actions.length
          ? h("ul", { class: "sync-actions" }, ...item.actions.map((action) => h("li", { text: action.title || action.id })))
          : null));
    const actions = new Set((item.actions || []).map((action) => action.id));
    const mayResume = actions.has("resume")
      && (record.status === "paused" || (record.status === "failed" && pendingOutput));
    const mayCalibrate = canCalibrate
      && (item.code === "paused" || item.code === "binlog_gap" || item.code === "schema_change_blocked");
    if (canWrite() && !record.retirement && (mayResume || mayCalibrate)) {
      const quick = h("div", { class: "row" });
      if (mayResume) {
        quick.appendChild(h("button", { class: "btn small primary", type: "button", "data-testid": "sync-issue-resume", disabled: state.syncBusy, onClick: syncResume },
          icon("play", 14), pendingOutput ? "按原决议重试" : "恢复同步"));
      }
      if (mayCalibrate && permitted("syncs.calibrate")) {
        quick.appendChild(h("button", { class: "btn small outlined", type: "button", "data-testid": "sync-issue-calibrate", disabled: state.syncBusy, onClick: openSyncCalibration }, icon("heal", 14), "查看校准范围"));
      }
      if (quick.childNodes.length) box.querySelector(".sync-issue").appendChild(quick);
    }
    nodes.push(box);
  }
  return nodes;
}

function renderSyncIssuesInto(container, record, diagnostics) {
  if (!container) return;
  const signature = JSON.stringify({
    issues: diagnostics.issues || [],
    status: record.status,
    canWrite: canWrite(),
  });
  if (container.dataset.syncSignature === signature) return;
  container.replaceChildren(...syncDiagnosticIssuesNodes(record, diagnostics));
  container.dataset.syncSignature = signature;
}

function syncHistoryNodes(record) {
  return (record.history || []).slice(-8).reverse().map((entry) => h("li", {},
    h("span", { class: "mono small muted", text: formatTime(entry.atMs) }),
    h("span", { class: "mono small", text: entry.event }),
    h("span", { class: "small", text: entry.message || "" }),
    entry.jobId ? h("span", { class: "mono small muted", text: entry.jobId }) : null));
}

function renderSyncHistoryInto(container, record) {
  if (!container) return;
  const entries = (record.history || []).slice(-8).reverse();
  const signature = JSON.stringify(entries.map((entry) => [entry.seq, entry.atMs, entry.event, entry.message || "", entry.jobId || ""]));
  if (container.dataset.syncSignature === signature) return;
  container.replaceChildren(...syncHistoryNodes(record));
  container.dataset.syncSignature = signature;
}

function syncCheckpointLabel(checkpoint) {
  if (!checkpoint) return "未启用";
  if (checkpoint.pendingOutput) return "输出待确认";
  return checkpoint.checkpointId ? "输出已确认" : "尚无决议";
}

function syncCheckpointIdText(checkpoint) {
  if (!checkpoint) return "—";
  return checkpoint.checkpointId ? `#${checkpoint.checkpointId}` : "#0（尚无决议）";
}

function capacityText(record) {
  const data = record.lifecycle;
  if (!data) return "未取得共享存储用量";
  const { policy, usage } = data;
  return [data.warning ? "容量预警" : "共享暂存", usage.items + " / " + (usage.maxItems ?? policy.max_items) + " 项",
    usage.bytes.toLocaleString() + " / " + (usage.maxBytes ?? policy.max_bytes).toLocaleString() + " 字节",
    "检查点保留 " + data.checkpointHistory + " 批",
    policy.dry_run ? "仅预演回收" : "回收宽限 " + policy.grace_seconds + " 秒",
    "持久暂存，不是可丢缓存"].join(" · ");
}

const retirementLabels = { stop: "排空并停止", delete: "移入回收站", takeover: "接管" };
async function retirementAction(action, confirmation) {
  const record = state.sync;
  await runSyncBusy(async () => {
    const body = confirmation
      ? { requestId: confirmation.requestId, confirm: confirmation.token, scopeDigest: confirmation.preview.scopeDigest }
      : { dryRun: true, scopeDigest: record.scopeDigest };
    const response = await api.syncAction(record.id, action, body);
    if (!confirmation) {
      state.syncCalibration = { action, preview: response.result.preview, ...response.result.confirmation, requestId: syncRequestId(action) };
    } else {
      state.sync = response.result;
      state.syncCalibration = null;
      state.syncDiagnosis = null;
    }
  });
}

function retirementControls(record, actions) {
  if (!record.lifecycle || record.groupParent || !canWrite()
      || !["paused", "completed", "failed"].includes(record.status)
      || record.progress?.checkpoint?.pendingOutput || record.members?.some((m) => m.pendingOutput)) return;
  if (record.retirement) actions.replaceChildren();
  const choices = record.retirement === "deleted" ? ["takeover"]
    : record.retirement === "stopped" ? ["takeover", "delete"] : ["stop"];
  for (const action of choices) {
    if (!permitted("syncs." + action)) continue;
    actions.append(h("button", { class: "btn outlined", type: "button", "data-testid": "sync-" + action,
      disabled: state.syncBusy, onClick: () => retirementAction(action), text: retirementLabels[action] + "…" }));
  }
}

function retirementPanel(record) {
  const scope = state.syncCalibration;
  if (!scope?.action) return;
  const label = retirementLabels[scope.action];
  const card = h("section", { class: "card card-pad stack", "aria-label": label + "范围", "data-testid": "retirement-preview" },
    h("h2", { text: label + " · " + record.name }),
    h("p", { text: scope.action === "stop"
      ? "排空并停止不会提交新批次；仅在任务已暂停、已完成或失败，且无在途批次、无“输出待确认”批次时可用。目标数据、目标账本（去重用途）、写入栅栏、检查点与审计记录都会保留。"
      : "保留目标数据、目标账本（去重用途）、写入栅栏、检查点和审计记录。接管沿用原任务身份，确认后仍需手动恢复。" }),
    scope.action === "stop" ? drainHelpDetails({ testId: "retirement-drain-help" }) : null,
    h("ul", {}, scope.preview.affected.map((m) => h("li", {
      text: [m.id, m.table || "任务组", "代次 " + m.generation, "目标序号 " + m.seq,
        m.checkpoint && "检查点 #" + m.checkpoint.checkpointId].filter(Boolean).join(" · ") }))),
    h("p", { class: "small muted", text: "确认有效期至 " + formatTime(scope.expiresAtMs) }),
    h("div", { class: "actions" },
      h("button", { type: "button", class: "btn danger", "data-testid": "retirement-confirm", disabled: state.syncBusy,
        onClick: () => retirementAction(scope.action, scope), text: "确认" + label }),
      h("button", { type: "button", class: "btn ghost", disabled: state.syncBusy, onClick: cancelSyncCalibration, text: "取消" })));
  viewEl.append(card);
}

function updateSyncDashboardDom(record) {
  setSyncText("sync-capacity", capacityText(record));
  if (!document.querySelector('[data-testid="sync-progress"]')) return false;
  const progress = record.progress || {};
  const base = progress.base || {};
  const incremental = progress.incremental || {};
  const applied = progress.applied || {};
  const source = progress.source || {};
  const lag = progress.lag || {};
  const checkpoint = progress.checkpoint || null;
  const baseNote = base.state === "done" ? "精确测量值（基线提交后）" : base.state === "pending" ? "尚未开始" : base.state === "failed" ? "基线失败" : "读取/写入中（提交后给出精确值）";
  setSyncBadge("sync-status", syncStatusLabel(record.retirement || record.status), syncStatusTone(record.status));
  setSyncText("sync-summary-line", `${record.id} · ${syncModeLabel(record.mode)} · ${record.table || "未选表"} · Worker ${record.workerId || "—"} · 代次 ${progress.generation ?? "—"}`);
  setSyncBadge("sync-phase", syncPhaseLabel(progress.phase), "info");
  setSyncText("sync-active-job", `阶段：${syncPhaseLabel(progress.phase)}${progress.activeJobId ? ` · 子作业 ${progress.activeJobId}` : ""}`);
  setSyncBadge("sync-checkpoint-pending", syncCheckpointLabel(checkpoint),
    !checkpoint ? "muted" : checkpoint.pendingOutput ? "warn" : checkpoint.checkpointId ? "ok" : "info");
  setSyncText("sync-checkpoint-run", checkpoint?.runId || "—");
  setSyncText("sync-checkpoint-id", syncCheckpointIdText(checkpoint));
  setSyncText("sync-checkpoint-manifest", checkpoint?.manifestDigest || "—");
  setSyncText("sync-checkpoint-plan", checkpoint?.planDigest || "—");
  setSyncText("sync-base-rows", base.rowsRead === null || base.rowsRead === undefined ? "—" : String(base.rowsRead));
  setSyncText("sync-base-shards", base.shards === null || base.shards === undefined ? "—" : String(base.shards));
  setSyncText("sync-applied-seq", String(applied.seq ?? 0));
  setSyncText("sync-applied-rows", String(applied.rows ?? 0));
  setSyncText("sync-applied-written", String(applied.written ?? 0));
  setSyncText("sync-applied-deleted", String(applied.deleted ?? 0));
  setSyncText("sync-schema-version", String(applied.schemaVersion ?? 0));
  setSyncText("sync-generation", String(progress.generation ?? 0));
  setSyncText("sync-base-note-text", baseNote + "。" + (base.completedAtMs ? ` 基线完成于 ${formatTime(base.completedAtMs)}。` : ""));
  setSyncText("sync-incremental-batches", String(incremental.batches ?? 0));
  setSyncText("sync-incremental-transactions", String(incremental.transactions ?? 0));
  setSyncText("sync-incremental-changes", String(incremental.changes ?? 0));
  setSyncText("sync-incremental-empty", String(incremental.emptyBatches ?? 0));
  setSyncText("sync-last-batch-changes", String(incremental.lastBatchChanges ?? 0));
  setSyncText("sync-last-commit", formatTime(applied.lastCommitAtMs));
  setSyncBadge("sync-lag-state", syncLagLabel(lag.state), syncLagTone(lag.state));
  setSyncText("sync-lag-backlog-batches", String(lag.backlogBatches ?? 0));
  setSyncText("sync-lag-backlog-changes", String(lag.backlogChanges ?? 0));
  setSyncText("sync-lag-current-ms", formatDuration(lag.endToEndLagMs));
  setSyncText("sync-lag-last-ms", formatDuration(lag.lastEndToEndLagMs));
  setSyncText("sync-source-ack", lag.clockInvalid ? "时钟异常" : formatDuration(lag.sourceToAckMs));
  setSyncText("sync-source-gap", lag.sourceGapBytes == null ? "—" : lag.sourceGapBytes.toLocaleString() + " B");
  setSyncText("sync-lag-meta", `测量方法：${lag.method || "source_batch_finish_to_target_commit"} · 来源快照 ${source.snapshotId || "—"} · 最近源句柄 ${source.handle || "—"}`);
  setSyncText("sync-source-position", formatPosition(source.position));
  setSyncText("sync-poll-interval", `${source.pollIntervalMs ?? record.pollIntervalMs} ms`);
  setSyncText("sync-source-finished", formatTime(source.finishedAtMs));
  setSyncText("sync-last-handle", applied.lastHandle || "—");

  const diagnostics = state.syncDiagnosis || record.diagnostics || {};
  setSyncBadge("sync-diagnostic-status", diagnostics.status || "—", syncDiagnosticTone(diagnostics.status));
  setSyncText("sync-diagnostic-summary", diagnostics.summary || "—");
  renderSyncIssuesInto(document.querySelector('[data-testid="sync-diagnostic-issues"]'), record, diagnostics);
  const live = document.querySelector('[data-testid="sync-diagnostic-live"]');
  if (live) {
    const liveText = syncDiagnosticLiveText(diagnostics.live);
    if (live.textContent !== liveText) live.textContent = liveText;
    live.classList.toggle("hidden", !liveText);
  }
  setSyncText("sync-last-valid-json", JSON.stringify(diagnostics.lastValid || {}, null, 2));
  renderSyncHistoryInto(document.querySelector('[data-testid="sync-history"]'), record);
  return true;
}

function groupPolicyText(record) {
  return [policyText(record.scheduling), amount(record.scheduling.perUnit),
    "单次插件时限 " + (record.scheduling.timeoutMs ?? 60000) + " ms",
    "每表最多 " + record.rangeShards + " 个主键范围分片",
    record.autoIncludeTables ? "自动纳入新表" : "固定表清单"].join(" · ");
}

function renderGroupDashboard(record) {
  const actions = h("div", { class: "head-actions" });
  if (canWrite() && ["running", "pausing"].includes(record.status)) {
    const waiting = record.status === "pausing";
    actions.append(h("button", { class: "btn", type: "button", "data-testid": "sync-pause",
      disabled: state.syncBusy || waiting, onClick: syncPause }, icon("pause"), waiting ? "等待各表暂停" : "暂停全部"));
  } else if (canWrite() && ["paused", "failed"].includes(record.status)) {
    actions.append(h("button", { class: "btn primary", type: "button", "data-testid": "sync-resume",
      disabled: state.syncBusy, onClick: syncResume }, icon("play"), record.status === "failed" ? "修复后重试" : "恢复全部"));
  }
  retirementControls(record, actions);
  viewEl.append(h("div", { class: "page-head sync-head detail-head" },
    h("div", {},
      h("div", { class: "row" },
        backLink(syncListReturnHash(), "sync-back", "返回同步任务"),
        h("span", { class: "badge " + syncStatusTone(record.status), "data-testid": "sync-status", text: syncStatusLabel(record.retirement || record.status) })),
      h("h1", { text: record.name }),
      h("p", { class: "small muted", text: [record.id, record.group.total + " 张表", syncModeLabel(record.mode)].join(" · ") })),
    actions));
  viewEl.append(renderSyncTabs(record));
  retirementPanel(record);
  viewEl.append(syncConnectionsPanel(record));
  const dashboard = h("section", { class: "stack", "data-testid": "group-progress", "aria-label": "各表进度", id: "sync-progress-section" });
  viewEl.append(dashboard);
  for (const error of [state.syncError, record.progress?.lastError].filter(Boolean)) {
    dashboard.append(errorNotice(error, {
      title: "多表同步错误",
      testId: "group-error",
      object: `同步组 ${record.id}`,
      impact: "至少一张成员表未完成；各表独立提交，未完成成员不会跳过失败批次。",
      next: "打开失败成员查看诊断，按成员提示修复后重试或恢复。",
    }));
  }
  if (record.status === "failed" && !record.retirement) dashboard.append(h("p", { class: "notice warn",
    text: "请打开失败成员查看诊断。输出待确认时，恢复会按原决议重试原批次。若自动纳表预检失败，请先修复目标空表及字段，再重试。" }));
  dashboard.append(h("div", { class: "sync-metric-grid" }, ["running", "paused", "completed", "failed"].map((key) =>
    syncMetric(syncStatusLabel(key), record.group[key], "group-" + key))),
  h("div", { class: "card card-pad stack" },
    h("h2", { text: "表与检查点" }),
    h("p", { class: "small muted", text: "各表按批次独立提交。打开表名可查看位点、分片和故障诊断。" }),
    h("p", { class: "small muted", "data-testid": "sync-storage-note", text: "共享暂存是跨主机可恢复的持久暂存，不是可丢缓存；目标账本记录已应用批次与键，用于幂等去重，清理必须按保留策略。" }),
    drainHelpDetails({ testId: "group-drain-help" }),
    h("div", { class: "group-rows" }, record.members.map((member) => {
      const prefix = "group-" + member.id + "-";
      return h("article", { class: "group-row", "data-testid": "group-member-" + member.table },
        h("div", {},
          h("a", { class: "mono", href: routeHash("sync", { syncId: member.id }), text: member.table }),
          member.progress?.lastError?.jobId ? h("a", { class: "small sync-member-job-link", href: routeHash("job", { jobId: member.progress.lastError.jobId, back: location.hash || routeHash("sync", { syncId: record.id }) }), "data-testid": `group-member-job-${member.id}`, text: "失败作业与恢复" }) : null,
          h("div", { class: "small muted", "data-testid": prefix + "phase" })),
        h("div", { class: "group-state" }, h("span", { "data-testid": prefix + "status" }),
          h("div", { class: "small muted", "data-testid": prefix + "worker" })),
        h("div", {}, h("span", { "data-testid": prefix + "base" }),
          h("div", { class: "small muted", "data-testid": prefix + "lag" })),
        h("div", {}, h("span", { "data-testid": prefix + "checkpoint" }),
          h("div", { class: "small muted", "data-testid": prefix + "applied" }),
          h("div", { class: "small muted", "data-testid": prefix + "capacity" })),
        h("div", { class: "notice error", hidden: true, "data-testid": prefix + "error" }));
    }))),
  h("details", { class: "card card-pad sync-detail" },
    disclosureSummary({ text: "调度与同步范围" }), h("p", { class: "small", text: groupPolicyText(record) }),
    h("pre", { text: JSON.stringify({ source: record.source, target: record.target, scheduling: record.scheduling }, null, 2) })));
  updateGroupDashboard(record);
}

function updateGroupDashboard(record) {
  if (viewEl.querySelectorAll(".group-row").length !== record.members.length) return false;
  for (const key of ["running", "paused", "completed", "failed"]) setSyncText("group-" + key, record.group[key]);
  for (const member of record.members) {
    const prefix = "group-" + member.id + "-";
    const live = member.diagnostics?.live;
    const problem = member.progress?.lastError || member.wizard?.blockers?.find((b) => b.code !== "mapping_unconfirmed" && b.code !== "check_running" && member.status === "draft");
    const error = viewEl.querySelector('[data-testid="' + prefix + 'error"]');
    if (!error) return false;
    error.hidden = !problem;
    if (problem) {
      setSyncText(prefix + "error", [
        problem.code, problem.path, problem.message,
        `对象：成员 ${member.table || member.id}`,
        "影响：该表未继续推进，其他表独立提交",
        `下一步：${blockerNext(problem)}`,
      ].filter(Boolean).join(" · "));
    }
    setSyncText(prefix + "phase", syncPhaseLabel(member.phase));
    setSyncBadge(prefix + "status", syncStatusLabel(member.retirement || member.status), syncStatusTone(member.status));
    const usage = member.lifecycle?.usage;
    setSyncText(prefix + "capacity", usage
      ? (member.lifecycle.warning ? "容量预警 " : "共享暂存 ") + usage.items + " / " + (usage.maxItems ?? member.lifecycle.policy.max_items) + " 项"
      : "未取得共享存储用量");
    setSyncText(prefix + "worker", live?.assignments?.map((a) => a.worker).join("、") || live?.reason || "动态调度");
    setSyncText(prefix + "base", "基线 " + (member.progress?.base?.rowsRead ?? 0) + " 行 · " + (member.progress?.base?.shards ?? 0) + " 分片");
    setSyncText(prefix + "lag", member.lag?.endToEndLagMs == null ? syncLagLabel(member.lag?.state) : "批次确认 " + formatDuration(member.lag.endToEndLagMs));
    setSyncBadge(prefix + "checkpoint", syncCheckpointLabel(member.progress?.checkpoint), member.pendingOutput ? "warn" : "muted");
    setSyncText(prefix + "applied", "已应用 #" + member.appliedSeq + " · 增量 " + member.incrementalChanges);
  }
  return true;
}

function renderSyncDashboard(record) {
  const progress = record.progress || {};
  const base = progress.base || {};
  const incremental = progress.incremental || {};
  const applied = progress.applied || {};
  const source = progress.source || {};
  const lag = progress.lag || {};
  const checkpoint = progress.checkpoint || null;
  const pendingOutput = Boolean(checkpoint?.pendingOutput);
  const canCalibrate = record.checks?.target?.result?.sink?.mappingMode !== "event-v1" && (record.status === "paused" || record.status === "failed") && !pendingOutput;
  const headerActions = h("div", { class: "head-actions" });
  if (!canWrite()) {
    headerActions.appendChild(h("span", { class: "badge muted", text: "只读" }));
  } else if (record.status === "running") {
    headerActions.appendChild(h("button", { class: "btn", type: "button", "data-testid": "sync-pause", disabled: state.syncBusy, onClick: syncPause },
      icon("pause", 18), state.syncBusy ? "处理中…" : "暂停"));
  } else if (record.status === "pausing") {
    headerActions.appendChild(h("button", { class: "btn", type: "button", "data-testid": "sync-pause-pending", disabled: true }, icon("pause", 18), "正在等待安全暂停点"));
  } else if (record.status === "paused") {
    headerActions.appendChild(h("button", { class: "btn primary", type: "button", "data-testid": "sync-resume", disabled: state.syncBusy, onClick: syncResume },
      icon("play", 18), state.syncBusy ? "处理中…" : (pendingOutput ? "按原决议重试" : "恢复")));
  } else if (record.status === "failed" && pendingOutput) {
    headerActions.appendChild(h("button", { class: "btn primary", type: "button", "data-testid": "sync-retry-pending", disabled: state.syncBusy, onClick: syncResume },
      icon("replay", 18), state.syncBusy ? "正在重试原决议…" : "按原决议重试"));
  }
  if (canWrite() && !record.retirement && record.status === "failed" && !pendingOutput && checkpoint) {
    headerActions.append(h("button", { class: "btn primary", type: "button", disabled: state.syncBusy, onClick: syncResume, text: "修复后重试" }));
  }
  if (permitted("syncs.calibrate") && !record.retirement && canCalibrate) {
    headerActions.appendChild(h("button", { class: "btn outlined", type: "button", "data-testid": "sync-calibrate-open", disabled: state.syncBusy, onClick: openSyncCalibration },
      icon("heal", 18), "校准…"));
  }
  if (record.retirement) headerActions.replaceChildren();
  retirementControls(record, headerActions);
  headerActions.appendChild(h("button", { class: "btn ghost", type: "button", "data-testid": "sync-diagnose-refresh", disabled: state.syncBusy, onClick: syncDiagnose },
    icon("bug", 18), "诊断"));
  viewEl.appendChild(h("div", { class: "page-head sync-head detail-head" },
    h("div", {},
      h("div", { class: "row sync-title-row" },
        backLink(syncListReturnHash(), "sync-back", "返回同步任务"),
        h("span", { class: `badge ${syncStatusTone(record.status)}`, "data-testid": "sync-status" },
          icon(record.status === "running" ? "sync" : record.status === "completed" ? "check" : record.status === "failed" ? "warning" : "pause", 14),
          h("span", { text: syncStatusLabel(record.retirement || record.status) }))),
      h("h1", { text: record.name || record.id }),
      h("p", { class: "muted small mono", "data-testid": "sync-summary-line", text: `${record.id} · ${syncModeLabel(record.mode)} · ${record.table || "未选表"} · Worker ${record.workerId || "—"} · 代次 ${progress.generation ?? "—"}` })),
    headerActions));
  viewEl.appendChild(renderSyncTabs(record));
  const errors = [];
  if (state.syncError) errors.push({ code: state.syncError.code, path: state.syncError.path, message: state.syncError.message });
  if (record.status === "failed" && record.progress?.lastError) {
    const last = record.progress.lastError;
    errors.push({ code: last.code, path: last.path, message: last.message });
  }
  for (const error of errors) {
    const hint = syncErrorHint(error.code);
    viewEl.appendChild(errorNotice({ code: error.code || "request_failed", message: error.message, path: error.path }, {
      title: "同步执行错误",
      testId: record.status === "failed" && error.code === record.progress?.lastError?.code ? "sync-last-error" : "sync-error",
      object: `同步任务 ${record.id} · 表 ${record.table || "—"}`,
      impact: "当前批次未确认完成，后续批次不会越过该批；已提交的目标数据、目标账本与检查点保持原样。",
      next: hint || "打开诊断核对源端、目标端与 Worker，修复后按页面提供的操作重试或恢复。",
    }));
  }
  if (record.progress?.lastError?.jobId) {
    viewEl.appendChild(h("div", { class: "row sync-failure-job-row" },
      h("a", { class: "btn small primary", href: routeHash("job", { jobId: record.progress.lastError.jobId, back: location.hash || routeHash("sync", { syncId: record.id }) }), "data-testid": "sync-failure-job-link" }, icon("activity", 14), "查看失败作业、批次与恢复入口")));
  }
  if (record.status === "paused" && !record.retirement) {
    viewEl.appendChild(h("div", { class: "notice info", "data-testid": "sync-paused-notice" },
      icon("pause", 18), h("div", {}, h("strong", { text: "已暂停 · " }),
        "已在批次边界停止轮询，不再拉取新批次；恢复会从最后已提交的源句柄继续，不会跳过源变更。停止（排空）只在无在途批次、无“输出待确认”时可用，不会提交新批次。")));
  }
  if (pendingOutput) {
    viewEl.appendChild(h("div", { class: "notice warn", "data-testid": "sync-pending-output" },
      icon("warning", 18),
      h("div", {}, h("strong", { title: "旧称：目标提交待确认", text: `输出待确认 · 检查点 ${syncCheckpointIdText(checkpoint)} ` }),
        "原提交决议已持久化，但目标事务结果尚未确认。保留原批次句柄、目标表与用于去重的目标账本；请核对共享批次、目标结构与权限，修复后按原决议重试同一批次，待确认期间禁止校准、停止或移入回收站。")));
  }
  viewEl.appendChild(drainHelpDetails({ testId: "sync-drain-help" }));
  if (state.syncCalibration?.action) retirementPanel(record);
  else if (state.syncCalibration) viewEl.appendChild(renderCalibrationPanel());
  const dashboard = h("div", { class: "sync-dashboard" });
  const checkpointTone = !checkpoint ? "muted" : pendingOutput ? "warn" : checkpoint.checkpointId ? "ok" : "info";
  const checkpointCard = h("section", { class: "card card-pad stack sync-checkpoint", "data-testid": "sync-checkpoint", id: "sync-checkpoint-section" });
  checkpointCard.appendChild(h("div", { class: "row between" },
    h("h2", {}, icon("check", 22), "检查点决议"),
    h("span", { class: `badge ${checkpointTone}`, "data-testid": "sync-checkpoint-pending", text: syncCheckpointLabel(checkpoint) })));
  if (checkpoint) {
    if (record.lifecycle) checkpointCard.append(h("p", { class: "small", "data-testid": "sync-capacity", text: capacityText(record) }));
    checkpointCard.append(h("p", { class: "small muted", "data-testid": "sync-storage-note",
      text: "共享暂存是跨主机可恢复的持久暂存，不是可丢缓存；目标账本记录已应用批次与键，用于幂等去重，清理必须按保留策略，不能按时间猜测删除。" }));
    checkpointCard.appendChild(h("dl", { class: "kv sync-checkpoint-kv" },
      h("dt", { text: "运行 ID" }), h("dd", { class: "mono", "data-testid": "sync-checkpoint-run", text: checkpoint.runId || "—" }),
      h("dt", { text: "检查点编号" }), h("dd", { class: "mono", "data-testid": "sync-checkpoint-id", text: syncCheckpointIdText(checkpoint) }),
      h("dt", { text: "结果清单摘要" }), h("dd", { class: "mono small", "data-testid": "sync-checkpoint-manifest", text: checkpoint.manifestDigest || "—" }),
      h("dt", { text: "计划摘要" }), h("dd", { class: "mono small", "data-testid": "sync-checkpoint-plan", text: checkpoint.planDigest || "—" })));
    checkpointCard.appendChild(h("p", { class: "small muted", text: pendingOutput
      ? "提交决议已持久化，目标确认尚未完成：保留原句柄、目标表与账本，只允许按原决议重试同一批次；待确认期间不能校准。"
      : "共享检查点已持久化提交决议，目标确认后才推进到下一批次。" }));
  } else {
    checkpointCard.appendChild(h("p", { class: "small muted", text: "当前任务未启用共享检查点：仅 Rust 原生插件配对并启用共享存储时记录决议与输出确认。" }));
  }
  dashboard.appendChild(checkpointCard);
  dashboard.appendChild(syncConnectionsPanel(record));
  const progressCard = h("section", { class: "card card-pad stack", "data-testid": "sync-progress", id: "sync-progress-section" });
  progressCard.appendChild(h("div", { class: "row between" },
    h("h2", {}, icon("sync", 22), "进度与延迟"),
    h("span", { class: "badge info", "data-testid": "sync-phase", text: syncPhaseLabel(progress.phase) })));
  const baseNote = base.state === "done" ? "精确测量值（基线提交后）" : base.state === "pending" ? "尚未开始" : base.state === "failed" ? "基线失败" : "读取/写入中（提交后给出精确值）";
  progressCard.appendChild(h("div", { class: "sync-phase-block" },
    h("div", { class: "small muted", "data-testid": "sync-active-job", text: `阶段：${syncPhaseLabel(progress.phase)}${progress.activeJobId ? ` · 子作业 ${progress.activeJobId}` : ""}` }),
    h("div", { class: "sync-metric-grid" },
      syncMetric("全量已读取行数", base.rowsRead === null || base.rowsRead === undefined ? "—" : String(base.rowsRead), "sync-base-rows"),
      syncMetric("全量分片数", base.shards === null || base.shards === undefined ? "—" : String(base.shards), "sync-base-shards"),
      syncMetric("目标已提交序号（seq）", String(applied.seq ?? 0), "sync-applied-seq"),
      syncMetric("累计处理目标行", String(applied.rows ?? 0), "sync-applied-rows"),
      syncMetric("累计写入/覆盖行", String(applied.written ?? 0), "sync-applied-written"),
      syncMetric("累计删除行", String(applied.deleted ?? 0), "sync-applied-deleted"),
      syncMetric("目标模式版本", String(applied.schemaVersion ?? 0), "sync-schema-version"),
      syncMetric("应用代次", String(progress.generation ?? 0), "sync-generation"))));
  progressCard.appendChild(h("div", { class: "notice", "data-testid": "sync-base-note" },
    h("div", {}, h("strong", { text: "全量进度说明： " }), h("span", { "data-testid": "sync-base-note-text", text: baseNote + "。" + (base.completedAtMs ? ` 基线完成于 ${formatTime(base.completedAtMs)}。` : "" ) }))));
  progressCard.appendChild(h("div", { class: "section-title" }, h("h3", { text: "增量与目标提交" })));
  progressCard.appendChild(h("div", { class: "sync-metric-grid" },
    syncMetric("增量批次", String(incremental.batches ?? 0), "sync-incremental-batches"),
    syncMetric("增量事务", String(incremental.transactions ?? 0), "sync-incremental-transactions"),
    syncMetric("增量变更", String(incremental.changes ?? 0), "sync-incremental-changes"),
    syncMetric("空闲批次", String(incremental.emptyBatches ?? 0), "sync-incremental-empty"),
    syncMetric("最近批次变更", String(incremental.lastBatchChanges ?? 0), "sync-last-batch-changes"),
    syncMetric("最近提交时间", formatTime(applied.lastCommitAtMs), "sync-last-commit")));
  progressCard.appendChild(h("div", { class: "sync-lag-block", "data-testid": "sync-lag" },
    h("div", { class: "row" },
      h("h3", {}, "延迟"),
      h("span", { class: `badge ${syncLagTone(lag.state)}`, "data-testid": "sync-lag-state", text: syncLagLabel(lag.state) })),
    h("div", { class: "sync-metric-grid" },
      syncMetric("待应用批次数", String(lag.backlogBatches ?? 0), "sync-lag-backlog-batches"),
      syncMetric("待应用变更数", String(lag.backlogChanges ?? 0), "sync-lag-backlog-changes"),
      syncMetric("当前批次确认耗时", formatDuration(lag.endToEndLagMs), "sync-lag-current-ms"),
      syncMetric("最近非空批次耗时", formatDuration(lag.lastEndToEndLagMs), "sync-lag-last-ms"),
      syncMetric("源提交至确认", lag.clockInvalid ? "时钟异常" : formatDuration(lag.sourceToAckMs), "sync-source-ack"),
      syncMetric("日志位点差", lag.sourceGapBytes == null ? "—" : lag.sourceGapBytes.toLocaleString() + " B", "sync-source-gap")),
    h("p", { class: "small muted", text: "批次耗时从协调者收到源批次开始，源提交耗时从本批最后一笔相关事务提交开始，均计至目标确认。日志位点差按最近源采样与已确认位点计算，包含其他表。缺少测量时显示横线。" }),
    h("div", { class: "small muted", "data-testid": "sync-lag-meta", text: `测量方法：${lag.method || "source_batch_finish_to_target_commit"} · 来源快照 ${source.snapshotId || "—"} · 最近源句柄 ${source.handle || "—"}` })));
  progressCard.appendChild(h("dl", { class: "kv sync-source-kv" },
    h("dt", { text: "源位置" }), h("dd", { class: "mono", "data-testid": "sync-source-position", text: formatPosition(source.position) }),
    h("dt", { text: "轮询间隔" }), h("dd", { "data-testid": "sync-poll-interval", text: `${source.pollIntervalMs ?? record.pollIntervalMs} ms` }),
    h("dt", { text: "最近源批次完成" }), h("dd", { "data-testid": "sync-source-finished", text: formatTime(source.finishedAtMs) }),
    h("dt", { text: "目标账本当前/最近句柄（去重依据）" }), h("dd", { class: "mono", "data-testid": "sync-last-handle", text: applied.lastHandle || "—" })));
  dashboard.appendChild(progressCard);

  const diagnostics = state.syncDiagnosis || record.diagnostics || {};
  const diagnosticsCard = h("section", { class: "card card-pad stack", "data-testid": "sync-diagnostics", id: "sync-diagnostics-section" });
  diagnosticsCard.appendChild(h("div", { class: "row between" },
    h("h2", {}, icon("bug", 22), "诊断"),
    h("span", { class: `badge ${syncDiagnosticTone(diagnostics.status)}`, "data-testid": "sync-diagnostic-status", text: diagnostics.status || "—" })));
  diagnosticsCard.appendChild(h("p", { class: "muted", "data-testid": "sync-diagnostic-summary", text: diagnostics.summary || "—" }));
  const issuesContainer = h("div", { class: "stack", "data-testid": "sync-diagnostic-issues" });
  renderSyncIssuesInto(issuesContainer, record, diagnostics);
  diagnosticsCard.appendChild(issuesContainer);
  const liveText = syncDiagnosticLiveText(diagnostics.live);
  diagnosticsCard.appendChild(h("div", { class: `small muted ${liveText ? "" : "hidden"}`, "data-testid": "sync-diagnostic-live", text: liveText }));
  const lastValid = diagnostics.lastValid || {};
  diagnosticsCard.appendChild(h("details", { class: "sync-detail" },
    disclosureSummary({ text: "最后有效位点与句柄" }),
    h("pre", { class: "sync-json", "data-testid": "sync-last-valid-json", text: JSON.stringify(lastValid, null, 2) })));
  const historyList = h("ul", { class: "sync-history", "data-testid": "sync-history" });
  renderSyncHistoryInto(historyList, record);
  diagnosticsCard.appendChild(h("details", { class: "sync-detail" },
    disclosureSummary({ text: "最近历史（最多 8 条）" }),
    historyList));
  diagnosticsCard.appendChild(h("details", { class: "sync-detail" },
    disclosureSummary({ text: "同步配置与调度" }),
    h("pre", { class: "sync-json", text: JSON.stringify({
      id: record.id, name: record.name, revision: record.revision, workerId: record.workerId,
      source: record.source, target: record.target, table: record.table, mode: record.mode,
      mapping: record.mapping, scheduling: record.scheduling, pollIntervalMs: record.pollIntervalMs,
    }, null, 2) })));
  dashboard.appendChild(diagnosticsCard);
  viewEl.appendChild(dashboard);
}

const SYNC_DETAIL_TABS = [
  ["overview", "概览"],
  ["checkpoint", "检查点"],
  ["progress", "进度与延迟"],
  ["diagnostics", "诊断"],
  ["attempts", "运行尝试"],
];

function renderSyncTabs(record) {
  const current = state.route.tab || "overview";
  const back = state.route.back && state.route.back.startsWith("#/") ? state.route.back : null;
  return h("nav", { class: "sync-detail-tabs", role: "tablist", "aria-label": "同步任务详情分区", "data-testid": "sync-detail-tabs" },
    ...SYNC_DETAIL_TABS.map(([id, label]) => {
      const active = id === current;
      const href = id === "attempts"
        ? routeHash("job", { syncFilter: record.id, back: routeHash("sync", { syncId: record.id, back }) })
        : routeHash("sync", { syncId: record.id, tab: id === "overview" ? null : id, back });
      return h("a", {
        class: `node-tab sync-detail-tab${active ? " active" : ""}`,
        href,
        role: "tab",
        "aria-selected": String(active),
        "aria-current": active ? "page" : null,
        "data-testid": `sync-tab-${id}`,
      }, icon(id === "attempts" ? "activity" : id === "checkpoint" ? "shield" : id === "progress" ? "gauge" : id === "diagnostics" ? "bug" : "sync", 14), h("span", { text: label }));
    }));
}

function scrollToSyncTab(tab) {
  const target = { checkpoint: "sync-checkpoint-section", progress: "sync-progress-section", diagnostics: "sync-diagnostics-section", config: "sync-config-section" }[tab];
  if (!target) return;
  requestAnimationFrame(() => requestAnimationFrame(() => {
    document.getElementById(target)?.scrollIntoView({ block: "start", behavior: prefersReducedMotion() ? "auto" : "smooth" });
  }));
}

function renderSyncDetail() {
  if (!state.sync) {
    if (state.syncLoading) {
      viewEl.appendChild(h("div", { class: "card card-pad muted", text: "正在读取同步任务…" }));
      return;
    }
    if (state.syncError) {
      viewEl.appendChild(h("section", { class: "card card-pad stack", "data-testid": "sync-missing" },
        h("h1", { text: "无法打开同步任务" }),
        errorNotice(state.syncError, {
          title: "同步任务读取失败",
          testId: "sync-missing-error",
          object: `同步任务 ${state.route.syncId || "—"}`,
          impact: "无法显示该同步任务的配置、进度与诊断；不会修改任何目标数据。",
          next: ["sync_not_found", "resource_not_found"].includes(state.syncError.code)
            ? "返回同步任务列表，核对任务 ID、筛选条件或回收站后再打开。"
            : "确认当前会话与 Coordinator 可用后重试，或返回同步任务列表。",
        }),
        h("div", { class: "row" }, h("a", { class: "btn primary", href: syncListReturnHash(), text: "返回同步任务" }))));
    } else {
      viewEl.appendChild(h("div", { class: "card card-pad muted", text: "同步任务不存在。" }));
    }
    return;
  }
  const record = state.sync;
  if (state.route.back && state.route.back.startsWith("#/") && !state.route.back.startsWith("#/syncs")) {
    const label = state.route.back.startsWith("#/alerts") ? "返回告警详情"
      : state.route.back.startsWith("#/events") ? "返回事件检索"
      : state.route.back.startsWith("#/home") ? "返回运维工作台"
      : state.route.back.startsWith("#/job") ? "返回作业详情"
      : state.route.back.startsWith("#/node") ? "返回 Worker 任务"
        : state.route.back.startsWith("#/connection") ? "返回数据连接" : "返回上一页";
    viewEl.append(h("div", { class: "row sync-context-back" }, backLink(state.route.back, "sync-context-back", label)));
  }
  if (record.groupParent) {
    viewEl.append(backLink(routeHash("sync", { syncId: record.groupParent }), "group-parent",
      "返回群组 " + record.groupParent));
  }
  if (record.status === "draft") {
    viewEl.append(h("div", { class: "page-head" },
      h("div", {}, h("h1", { text: record.group ? "多表同步" : (record.name || "同步草稿") }),
        h("p", { class: "page-subtitle", text: "五步向导；未保存的表单离开前会提示，返回列表保留筛选与分页。" })),
      backLink(syncListReturnHash(), "sync-wizard-back", "返回同步任务")));
    if (record.connections) viewEl.append(syncConnectionsPanel(record));
    renderSyncWizard(record);
  } else if (record.group) {
    renderGroupDashboard(record);
  } else {
    renderSyncDashboard(record);
  }
}

/* ------------------------------- Boot ------------------------------- */

if ("scrollRestoration" in history) history.scrollRestoration = "manual";
let scrollPersistTimer = null;
window.addEventListener("scroll", () => {
  const key = location.hash || "#/";
  scrollMemory.set(key, Math.max(0, window.scrollY));
  if (scrollMemory.size > 40) scrollMemory.delete(scrollMemory.keys().next().value);
  if (!scrollPersistTimer) scrollPersistTimer = setTimeout(() => { scrollPersistTimer = null; persistScrollMemory(); }, 200);
}, { passive: true });
window.addEventListener("popstate", () => { popNavigation = true; });
window.addEventListener("hashchange", onRoute);
window.addEventListener("online", () => {
  if (state.draft && state.route.view === "builder" && state.dirty && !state.autosave.blocked && !state.conflict && canWrite()) {
    state.autosave.offline = false;
    updateSaveState();
    scheduleAutosave(120);
  }
});
window.addEventListener("offline", () => {
  if (state.draft && state.route.view === "builder" && state.dirty) {
    state.autosave.offline = true;
    updateSaveState();
  }
});
document.addEventListener("keydown", handleGlobalBuilderShortcuts);
window.addEventListener("beforeunload", (event) => {
  if (hasUnsavedChanges()) {
    rememberScrollNow();
    event.preventDefault();
    event.returnValue = "";
  }
});
document.getElementById("skip-main")?.addEventListener("click", () => {
  viewEl.focus({ preventScroll: true });
  viewEl.scrollIntoView({ block: "start" });
});
loadScrollMemory();
loadQueueCursors();
loadPins();
initAppearance();


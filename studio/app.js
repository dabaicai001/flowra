// Flowra Studio F06a — dependency-free single-page client.
// All plugin and draft text is inserted as text nodes, never as HTML.

const viewEl = document.getElementById("view");
const sessionEl = document.getElementById("session");
const bannerEl = document.getElementById("banner");
const toastEl = document.getElementById("toast");

const state = {
  boot: null,
  editRevision: 0,
  settingsOpen: false,
  bootError: null,
  plugins: [],
  catalogRevision: null,
  pluginDetails: new Map(),
  drafts: [],
  draft: null,
  selectedNodeId: null,
  nodes: [],
  nodesError: null,
  nodesLoading: false,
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
};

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

const ICON_PATHS = {
  transform: "M4 5h12V2l5 5-5 5V9H4zm16 10H8v-3l-5 5 5 5v-3h12z",
  table: "M3 3h18v18H3zm2 6v4h6V9zm8 0v4h6V9zm-8 6v4h6v-4zm8 0v4h6v-4z",
  add: "M19 13h-6v6h-2v-6H5v-2h6V5h2v6h6v2z",
  refresh: "M17.65 6.35A7.95 7.95 0 0 0 12 4a8 8 0 1 0 7.73 10h-2.08A6 6 0 1 1 12 6c1.66 0 3.14.69 4.22 1.78L13 11h7V4l-2.35 2.35z",
  save: "M17 3H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14c1.1 0 2-.9 2-2V7l-4-4zm-5 16c-1.66 0-3-1.34-3-3s1.34-3 3-3 3 1.34 3 3-1.34 3-3 3zm3-10H5V5h10v4z",
  play: "M8 5v14l11-7z",
  check: "M12 2a10 10 0 1 0 0 20 10 10 0 0 0 0-20zm-2 15-5-5 1.41-1.41L10 14.17l7.59-7.59L19 8l-9 9z",
  delete: "M6 19c0 1.1.9 2 2 2h8c1.1 0 2-.9 2-2V7H6v12zM19 4h-3.5l-1-1h-5l-1 1H5v2h14V4z",
  search: "M15.5 14h-.79l-.28-.27A6.47 6.47 0 0 0 16 9.5 6.5 6.5 0 1 0 9.5 16c1.61 0 3.09-.59 4.23-1.57l.27.28v.79l5 4.99L20.49 19l-4.99-5zm-6 0C7.01 14 5 11.99 5 9.5S7.01 5 9.5 5 14 7.01 14 9.5 11.99 14 9.5 14z",
  dns: "M20 13H4c-.55 0-1 .45-1 1v6c0 .55.45 1 1 1h16c.55 0 1-.45 1-1v-6c0-.55-.45-1-1-1zM7 19c-1.1 0-2-.9-2-2s.9-2 2-2 2 .9 2 2-.9 2-2 2zM20 3H4c-.55 0-1 .45-1 1v6c0 .55.45 1 1 1h16c.55 0 1-.45 1-1V4c0-.55-.45-1-1-1zM7 9c-1.1 0-2-.9-2-2s.9-2 2-2 2 .9 2 2-.9 2-2 2z",
  article: "M14 2H6c-1.1 0-2 .9-2 2v16c0 1.1.9 2 2 2h12c1.1 0 2-.9 2-2V8l-6-6zM6 20V4h7v5h5v11H6zm2-3h8v2H8v-2zm0-4h8v2H8v-2z",
  tune: "M3 17v2h6v-2H3zM3 5v2h10V5H3zm10 16v-2h8v-2h-8v-2h-2v6h2zM7 9v2H3v2h4v2h2V9H7zm14 4v-2H11v2h10zm-6-4h2V7h4V5h-4V3h-2v6z",
  close: "M19 6.41 17.59 5 12 10.59 6.41 5 5 6.41 10.59 12 5 17.59 6.41 19 12 13.41 17.59 19 19 17.59 13.41 12z",
  info: "M11 7h2v2h-2zm0 4h2v6h-2zm1-9C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm0 18c-4.41 0-8-3.59-8-8s3.59-8 8-8 8 3.59 8 8-3.59 8-8 8z",
  warning: "M1 21h22L12 2 1 21zm12-3h-2v-2h2v2zm0-4h-2v-4h2v4z",
};

function icon(name, size = 20) {
  const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  svg.setAttribute("class", "md-icon");
  svg.setAttribute("aria-hidden", "true");
  svg.setAttribute("focusable", "false");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("width", String(size));
  svg.setAttribute("height", String(size));
  const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
  path.setAttribute("fill", "currentColor");
  path.setAttribute("d", ICON_PATHS[name] || ICON_PATHS.info);
  svg.appendChild(path);
  return svg;
}

const MATERIAL_THEMES = [
  { id: "teal", label: "青瓷" },
  { id: "iris", label: "鸢尾" },
  { id: "amber", label: "琥珀" },
];

function applyMaterialTheme(id, { persist = false } = {}) {
  const theme = MATERIAL_THEMES.find((item) => item.id === id) || MATERIAL_THEMES[0];
  document.documentElement.dataset.theme = theme.id;
  const button = document.getElementById("theme-toggle");
  if (button) {
    const label = `Material You 配色：${theme.label}（点击切换）`;
    button.setAttribute("aria-label", label);
    button.title = label;
  }
  if (persist) {
    try { localStorage.setItem("flowra-studio-theme", theme.id); } catch { /* storage may be unavailable */ }
  }
}

function cycleMaterialTheme() {
  const current = document.documentElement.dataset.theme || "teal";
  const index = MATERIAL_THEMES.findIndex((item) => item.id === current);
  const next = MATERIAL_THEMES[(index + 1 + MATERIAL_THEMES.length) % MATERIAL_THEMES.length];
  applyMaterialTheme(next.id, { persist: true });
  setToast(`Material You 配色：${next.label}`, "ok");
}

async function apiRequest(method, path, body) {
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
  if (!response.ok || data.ok === false) throw new ApiError(data.error || { code: `http_${response.status}` }, response.status);
  return data;
}

const api = {
  studio: () => apiRequest("GET", "/api/v1/studio"),
  plugins: (cursor = null) => apiRequest("GET", `/api/v1/plugins?limit=200${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`),
  plugin: (id, version) => apiRequest("GET", `/api/v1/plugins/${encodeURIComponent(`${id}@${version}`)}`),
  nodes: () => apiRequest("GET", "/api/v1/nodes"),
  job: (id) => apiRequest("GET", `/api/v1/jobs/${encodeURIComponent(id)}`),
  drafts: () => apiRequest("GET", "/api/v1/drafts?limit=200"),
  draft: (id) => apiRequest("GET", `/api/v1/drafts/${encodeURIComponent(id)}`),
  createDraft: (payload) => apiRequest("POST", "/api/v1/drafts", payload),
  updateDraft: (id, payload) => apiRequest("PUT", `/api/v1/drafts/${encodeURIComponent(id)}`, payload),
  queue: (cursor) => apiRequest("GET", `/api/v1/scheduling/queue?cursor=${encodeURIComponent(cursor)}`),
  placement: (spec) => apiRequest("POST", "/api/v1/jobs/placement-preview", spec),
  validate: (spec) => apiRequest("POST", "/api/v1/jobs/validate", spec),
  preview: (spec) => apiRequest("POST", "/api/v1/jobs/preview", spec),
  cancelRun: (runId, requestId) => apiRequest("POST", `/api/v1/runs/${encodeURIComponent(runId)}/cancel`, { requestId }),
};

function parseRoute() {
  const raw = location.hash.replace(/^#\/?/, "");
  const [path, query = ""] = raw.split("?");
  const params = new URLSearchParams(query);
  const view = ["builder", "drafts", "queue", "nodes"].includes(path) ? path : "builder";
  return { view, draftId: params.get("draft"), nodeId: params.get("node") };
}

function routeHash(view, { draftId = null, nodeId = null } = {}) {
  const params = new URLSearchParams();
  if (draftId) params.set("draft", draftId);
  if (nodeId) params.set("node", nodeId);
  const query = params.toString();
  return `#/${view}${query ? `?${query}` : ""}`;
}

function go(view, options = {}, replace = false) {
  const target = routeHash(view, options);
  if (location.hash === target) {
    onRoute();
  } else if (replace) {
    history.replaceState(null, "", target);
    onRoute();
  } else {
    location.hash = target;
  }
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
  return { source: "数据源", transform: "转换算子" }[type] || type || "插件";
}

function placementLabel(placement) {
  return { connections: "数据源", operators: "算子" }[placement] || placement || "插件";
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

function canWrite() {
  return state.boot?.caller?.role === "admin";
}

function openDraft(draft) {
  state.samples.clear();
  state.validations.clear();
  clearAllPreviews();
  state.settingsOpen = false;
  state.policyLabels = null;
  state.draft = draft;
  draft.scheduling ??= structuredClone(state.boot.schedulingDefaults);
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
    openDraft(response.result.resource);
    state.selectedNodeId = state.route.nodeId || state.draft.nodes[0]?.id || null;
    await loadDraftDetails(state.draft);
    state.dirty = false;
    state.validations.clear();
    state.previews.forEach(clearPreviewTimer);
    state.previews.clear();
    state.versionPrompt = null;
    setBanner(null);
    render();
  } catch (error) {
    setBanner({ tone: "error", text: `重新加载草稿失败：${error.code} ${error.message || ""}` });
  }
}

function updateSession() {
  sessionEl.replaceChildren();
  if (state.bootError) {
    sessionEl.appendChild(h("span", { class: "pill" }, h("span", { class: "dot offline" }), "Studio 离线"));
    return;
  }
  const target = state.boot?.target;
  if (!target) return;
  sessionEl.append(h("span", { class: "pill", title: `${target.nodeId} · ${target.role} · 目录修订 ${state.catalogRevision}` },
    h("span", { class: "dot" }), target.identity, canWrite() ? "" : " · 只读"));
}

function updateNav() {
  document.querySelectorAll("[data-nav]").forEach((link) => {
    const active = link.dataset.nav === state.route.view;
    if (link.dataset.nav === "builder") link.href = routeHash("builder", { draftId: state.draft?.id, nodeId: state.selectedNodeId });
    link.classList.toggle("active", active);
    if (active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  });
}

function renderOffline() {
  const error = state.bootError;
  const action = h("button", { class: "btn primary", type: "button", onClick: retryBoot, text: "重新连接" });
  const code = error?.code || "service_unavailable";
  const detail = error?.message || "无法连接本地 Coordinator 的管理接口。";
  viewEl.replaceChildren(
    h("section", { class: "card card-pad stack", "data-testid": "offline-view" },
      h("h1", { text: "Studio 暂时无法连接 Coordinator" }),
      h("div", { class: "notice error" },
        h("div", {}, h("strong", { text: `${code} ` }), detail,
          h("div", { class: "small muted", text: "请确认 Coordinator 已启动、配置文件路径正确，且 management 配置与令牌文件有效。" }))),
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
async function init() {
  try {
    const response = await api.studio();
    state.boot = response.result;
    state.bootError = null;
    await Promise.all([refreshPlugins(), refreshDrafts(), refreshNodes()]);
    await onRoute();
  } catch (error) {
    state.bootError = error;
    state.boot = null;
    render();
  }
}

async function onRoute() {
  state.route = parseRoute();
  updateNav();
  if (state.bootError) { render(); return; }
  try {
    if (state.route.view === "builder") {
      if (!state.route.draftId && state.draft) {
        if (state.dirty && !confirm("放弃未保存的修改并返回首页？")) {
          go("builder", { draftId: state.draft.id }, true);
          return;
        }
        state.dirty = false;
        state.draft = null;
        state.selectedNodeId = null;
        clearAllPreviews();
      }
      if (state.route.draftId) {
        if (!state.draft || state.draft.id !== state.route.draftId) {
          if (state.dirty && !confirm("放弃未保存的修改并打开另一份草稿？")) {
            go("builder", { draftId: state.draft.id }, true);
            return;
          }
          state.loadingDraft = true;
          render();
          try {
            const requestedId = state.route.draftId;
            const response = await api.draft(requestedId);
            if (requestedId !== state.route.draftId) return;
            openDraft(response.result.resource);
            state.selectedNodeId = state.route.nodeId || state.draft.nodes[0]?.id || null;
            await loadDraftDetails(state.draft);
            state.dirty = false;
            state.versionPrompt = null;
          } catch (error) {
            state.draft = null;
            setBanner({ tone: "error", text: `打开草稿失败：${error.code} ${error.message || ""}` });
          } finally {
            state.loadingDraft = false;
          }
        } else if (state.route.nodeId) {
          state.selectedNodeId = state.route.nodeId;
        }
      }
      render();
    } else if (state.route.view === "queue") {
      render();
    } else if (state.route.view === "drafts") {
      await refreshDrafts();
      render();
    } else if (state.route.view === "nodes") {
      await refreshNodes();
      render();
    }
  } catch (error) {
    setBanner({ tone: "error", text: `加载失败：${error.code} ${error.message || ""}` });
    render();
  }
}

async function refreshNodes() {
  state.nodesLoading = true;
  state.nodesError = null;
  try {
    const response = await api.nodes();
    state.nodes = response.result.items || [];
  } catch (error) {
    state.nodesError = error;
    state.nodes = [];
  } finally {
    state.nodesLoading = false;
  }
}

function render() {
  updateNav();
  updateSession();
  renderBanner();
  renderToast();
  viewEl.replaceChildren();
  if (state.bootError) { renderOffline(); return; }
  if (state.route.view === "builder") renderBuilder();
  else if (state.route.view === "drafts") renderDrafts();
  else if (state.route.view === "queue") renderQueue();
  else renderNodes();
  if (!canWrite()) {
    viewEl.querySelectorAll("#save-draft, #btn-preview, [data-testid=remove-node], [data-testid=new-draft], .draft-name-input, [data-testid=version-select], [data-testid=plugin-form] :is(input,select)").forEach((control) => {
      control.disabled = true;
      control.title = "当前身份只读";
    });
  }
}

/* ------------------------------ Builder ------------------------------ */

const compact = matchMedia("(max-width: 1240px)");
compact.addEventListener("change", () => {
  const picker = document.querySelector(".picker");
  if (picker) picker.open = !compact.matches || !state.draft?.nodes.length;
});

function renderBuilder() {
  if (state.loadingDraft) {
    viewEl.append(h("p", { text: "正在打开草稿…" }));
    return;
  }
  const search = h("label", { class: "search-field" }, icon("search"),
    h("input", { class: "search-input", type: "search", placeholder: "搜索插件", "aria-label": "搜索插件目录", value: state.search,
      onInput: (event) => { state.search = event.target.value; renderCatalogList(); } }));
  const refresh = h("button", { class: "icon-button", onClick: refreshCatalogAndRender, title: "刷新目录", "aria-label": "刷新目录", "data-testid": "refresh-catalog" }, icon("refresh"));
  const catalog = h("aside", { class: "catalog-panel", "aria-label": "插件目录" },
    h("div", { class: "catalog-head" }, h("h2", { text: "插件目录" }), search, refresh),
    h("div", { class: "catalog-scroll", id: "catalog-scroll" }));
  if (!state.draft) {
    const start = h("section", { class: "start", "data-testid": "no-draft" },
      h("div", { class: "page-head" }, h("h1", { text: "节点编辑器" }),
        h("button", { class: "btn primary", onClick: newDraft, "data-testid": "new-draft" }, icon("add"), "新建草稿"),
        document.getElementById("flow-art").content.cloneNode(true)));
    if (state.drafts.length) {
      start.append(h("div", { class: "row between" }, h("h2", { text: "最近编辑" }),
        h("a", { class: "btn ghost", href: "#/drafts" }, "全部草稿")),
        h("div", { class: "recent" }, state.drafts.slice(0, 3).map((draft) =>
          h("a", { href: routeHash("builder", { draftId: draft.id }) }, icon("article"),
            h("div", {}, h("h3", { text: draft.name }), h("span", { class: "small muted", text: formatTime(draft.updatedAtMs) }))))));
    }
    start.append(catalog);
    viewEl.append(start);
  } else {
    const editor = h("section", { class: "editor-column", "aria-label": "草稿编辑" },
      renderNodeStrip(), renderNodePanel());
    const picker = h("details", { class: "picker", open: !compact.matches || !state.draft.nodes.length },
      h("summary", {}, icon("add"), "添加节点"), catalog);
    viewEl.append(renderDraftBar(), h("div", { class: "builder-grid" }, picker, editor));
  }
  renderCatalogList();
}

function pluginSymbol(type) {
  return h("span", { class: type === "source" ? "symbol source" : "symbol", "aria-hidden": "true" },
    icon(type === "source" ? "dns" : "transform"));
}

function renderCatalogList() {
  const scroll = document.getElementById("catalog-scroll");
  if (!scroll) return;
  scroll.replaceChildren();
  const query = state.search.trim().toLowerCase();
  const groups = new Map();
  for (const plugin of state.plugins) {
    if (query && ![plugin.name, plugin.id, plugin.version, plugin.category, plugin.description].some((v) => v?.toLowerCase().includes(query))) continue;
    const group = [placementLabel(plugin.placement), plugin.category].filter(Boolean).join(" · ");
    if (!groups.has(group)) groups.set(group, []);
    groups.get(group).push(plugin);
  }
  if (!groups.size) {
    scroll.append(h("div", { class: "empty-state" }, icon("search"), h("p", { text: state.plugins.length ? "没有匹配的插件" : "安装插件后刷新目录" })));
  }
  for (const [label, plugins] of groups) {
    const list = h("div", { class: "plugin-list" });
    scroll.append(h("h3", { class: "catalog-category", text: label }), list);
    for (const plugin of plugins) {
      const ref = `${plugin.id}@${plugin.version}`;
      list.append(h("article", { class: "plugin-card", "data-testid": `plugin-card-${ref}` },
        h("div", { class: "row" }, pluginSymbol(plugin.type),
          h("div", { class: "grow" }, h("h3", { text: plugin.name }), h("span", { class: "small muted", text: `v${plugin.version}` })),
          h("button", { class: "icon-button add-node", disabled: !plugin.enabled || !canWrite(), "data-testid": `add-node-${ref}`,
            "aria-label": `添加节点 ${plugin.name} v${plugin.version}`, title: "添加节点", onClick: () => addPluginNode(plugin) }, icon("add"))),
        !plugin.enabled && h("span", { class: "badge warn", text: "已停用" }),
        plugin.permissions?.length > 0 && h("span", { class: "badge warn", text: `需要权限 ${plugin.permissions.join("、")}` }),
        h("details", {}, h("summary", { text: plugin.description || pluginTypeLabel(plugin.type) }),
          h("div", { class: "mono" }, ref), h("div", { class: "mono" }, plugin.digest))));
    }
  }
}

async function refreshCatalogAndRender() {
  try {
    await Promise.all([refreshPlugins(), refreshDrafts(), refreshNodes()]);
    await loadDraftDetails(state.draft);
    setToast(`目录已刷新：${state.plugins.length} 个版本`, "ok");
    render();
  } catch (error) {
    setBanner({ tone: "error", text: `刷新目录失败：${error.code} ${error.message || ""}` });
  }
}

async function newDraft() {
  if (state.dirty && !confirm("放弃未保存的修改并新建草稿？")) return;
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
    await refreshDrafts();
    render();
    setToast("已创建草稿", "ok");
  } catch (error) {
    setBanner({ tone: "error", text: `新建草稿失败：${error.code} ${error.message || ""}` });
  }
}

function renderDraftBar() {
  const nameInput = h("input", { class: "draft-name-input", type: "text", maxlength: "120", value: state.draft.name, placeholder: "草稿名称", "aria-label": "草稿名称", "data-testid": "draft-name", onInput: (event) => { state.draft.name = event.target.value; markDirty(); } });
  const saveState = h("span", { class: "save-state", id: "save-state" });
  const saveButton = h("button", { class: "btn", type: "button", id: "save-draft", "data-testid": "save-draft", onClick: saveDraft }, icon("save", 18), h("span", { id: "save-draft-label", text: "保存草稿" }));
  const bar = h("div", { class: "card draft-bar" },
    nameInput,
    h("span", { class: "badge", id: "draft-revision", text: `修订 ${state.draft.revision}` }),
    h("button", { class: "icon-button", title: "新建草稿", "aria-label": "新建草稿", "data-testid": "new-draft", onClick: newDraft }, icon("add")),
    saveState,
    saveButton
  );
  queueMicrotask(updateSaveState);
  return bar;
}

function updateSaveState() {
  const el = document.getElementById("save-state");
  const button = document.getElementById("save-draft");
  if (el) {
    if (state.saving) { el.textContent = "正在保存…"; el.className = "save-state"; }
    else if (state.dirty) { el.textContent = "有未保存更改"; el.className = "save-state dirty"; }
    else { el.textContent = "已保存"; el.className = "save-state"; }
  }
  if (button) {
    button.disabled = state.saving || !canWrite();
    button.setAttribute("aria-busy", state.saving ? "true" : "false");
    const label = document.getElementById("save-draft-label");
    if (label) label.textContent = state.saving ? "保存中…" : "保存草稿";
  }
  const rev = document.getElementById("draft-revision");
  if (rev && state.draft) rev.textContent = `修订 ${state.draft.revision}`;
}

function markDirty() {
  state.editRevision++;
  state.dirty = true;
  updateSaveState();
}

async function saveDraft() {
  if (!state.draft || state.saving) return false;
  if (!state.draft.name || !state.draft.name.trim()) {
    setBanner({ tone: "error", text: "草稿名称不能为空。" });
    return false;
  }
  if (!validPolicy()) return false;
  const draft = state.draft;
  const revision = state.editRevision;
  state.saving = true;
  updateSaveState();
  try {
    const payload = { scheduling: draft.scheduling, name: state.draft.name, nodes: state.draft.nodes, edges: state.draft.edges || [], expectedRevision: state.draft.revision };
    const response = await api.updateDraft(state.draft.id, payload);
    if (draft !== state.draft) return false;
    draft.revision = response.result.revision;
    state.dirty = revision !== state.editRevision;
    setBanner(null);
    await refreshDrafts();
    updateSaveState();
    if (!state.dirty) setToast("草稿已保存", "ok");
    return true;
  } catch (error) {
    if (error.code === "draft_conflict") {
      setBanner({ tone: "error", text: "草稿已被其他会话更新，当前修改尚未保存。为避免覆盖，请重新加载草稿后再编辑。", action: "reload-draft" });
    } else {
      setBanner({ tone: "error", text: `保存失败：${error.code}${error.message ? ` — ${error.message}` : ""}` });
    }
    return false;
  } finally {
    state.saving = false;
    updateSaveState();
  }
}

function renderNodeStrip() {
  if (!state.draft.nodes.length) {
    return null;
  }
  const strip = h("div", { class: "nodes-strip", "aria-label": "草稿节点列表", "data-testid": "node-strip" });
  for (const node of state.draft.nodes) {
    const summary = state.plugins.find((p) => p.id === node.plugin.id && p.version === node.plugin.version);
    const name = summary ? summary.name : "未安装插件";
    const validation = state.validations.get(node.id);
    const preview = state.previews.get(node.id);
    let dotClass = "state-dot";
    if (validation?.status === "error" || preview?.status === "Failed") dotClass += " danger";
    else if (preview && !isTerminal(preview.status) && preview.status !== "error") dotClass += " warn";

    strip.appendChild(h("button", {
      class: `node-pill ${selectedNode()?.id === node.id ? "active" : ""}`,
      type: "button", "data-testid": `node-pill-${node.id}`,
      "aria-pressed": String(selectedNode()?.id === node.id), onClick: () => selectNode(node.id),
    }, h("span", { class: dotClass }), `${state.draft.nodes.indexOf(node) + 1} · ${name}`));
  }
  return strip;
}

function selectNode(id) {
  state.selectedNodeId = id;
  state.versionPrompt = null;
  history.replaceState(null, "", routeHash("builder", { draftId: state.draft.id, nodeId: id }));
  state.route = parseRoute();
  render();
}

function renderNodePanel() {
  const node = selectedNode();
  if (!node) {
    return h("div", { class: "card empty-state", "data-testid": "no-node-selected" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("add", 32)),
      h("h2", { text: "选择插件，添加第一个节点" }));
  }
  const detail = state.pluginDetails.get(`${node.plugin.id}@${node.plugin.version}`) || null;
  const panel = h("article", { class: "card card-pad node-panel", "data-testid": "node-panel" });
  const summary = state.plugins.find((p) => p.id === node.plugin.id && p.version === node.plugin.version);
  const title = summary?.name || node.plugin.id;
  const versions = state.plugins.filter((p) => p.id === node.plugin.id).map((p) => p.version);
  if (!versions.includes(node.plugin.version)) versions.unshift(node.plugin.version);
  const versionSelect = h("select", { class: "input", "aria-label": "插件版本", "data-testid": "version-select", onChange: (event) => requestVersionSwitch(node, event.target.value) },
    ...versions.map((version) => h("option", { value: version, selected: version === node.plugin.version, text: state.plugins.some((p) => p.id === node.plugin.id && p.version === version) ? `v${version}` : `v${version}（未安装）` })));
  const head = h("div", { class: "panel-head" },
    h("div", { class: "row" }, pluginSymbol(detail?.type), h("h2", { text: title })),
    h("div", { class: "row" }, versionSelect,
      h("button", { class: "icon-button remove", title: "移除节点", "aria-label": "移除节点", "data-testid": "remove-node", onClick: () => removeNode(node.id) }, icon("delete"))));
  panel.appendChild(head);

  if (state.versionPrompt && state.versionPrompt.nodeId === node.id) panel.appendChild(renderVersionPrompt());

  if (!detail) {
    panel.appendChild(h("div", { class: "notice warn", "data-testid": "missing-plugin" },
      h("div", {}, h("strong", { text: "插件版本未安装。 " }), "表单描述不可用，配置保持原样且不会重置。请安装对应 id@version 后点击“刷新目录”，或在上方切换到已安装版本。" )));
    panel.appendChild(renderRawConfig(node));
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

  panel.append(h("details", { class: "metadata" }, h("summary", { text: "节点详情" }),
    h("div", { class: "mono" }, state.draft.id, " / ", node.id),
    h("div", { class: "mono" }, `${node.plugin.id}@${node.plugin.version}`),
    fields.map((field) => h("div", { class: "small" }, `${field.label} · ${field.key} · ${field.component}`))));
  const preview = h("section", { class: "card card-pad preview-column" },
    h("div", { class: "row between" }, h("h2", { text: "数据预览" }),
      h("button", { class: "btn primary", type: "button", id: "btn-preview", "data-testid": "preview-button", onClick: () => startPreview(node.id) }, icon("play"), h("span", { id: "preview-label", text: "运行预览" }))),
    renderSampleInput(node, detail, sample),
    h("div", { class: "preview-panel", id: "preview-container", "data-testid": "preview-panel" }));
  const setup = h("div", { class: "setup" }, panel, renderSettings(node),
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

function validPolicy() {
  const form = document.getElementById("policy-form");
  if (!form || form.checkValidity()) return true;
  form.closest("details").open = true;
  form.reportValidity();
  return false;
}

function renderSettings(node) {
  const policy = state.draft.scheduling;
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
  const labels = field("labels", "匹配标签", input(state.policyLabels ?? Object.entries(placement.labels || {}).map(([k,v]) => k + "=" + v).join(", "), { placeholder: "如 zone=east, tier=dev" }), true);
  const sizing = h("div", { class: "row between wide" }, h("h3", { text: "每单元资源 · 1 个单元" }),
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
      policy.pool = pool.value;
      placement.mode = mode.value;
      placement.workerIds = workers;
      state.policyLabels = labels.value;
      if (valid) placement.labels = tags;
      for (const [key, control] of Object.entries(numbers)) perUnit[key] = control.valueAsNumber;
      policy.priority = priority.value;
      if (selected) policy.algorithm = { id: selected.id, version: selected.version };
      markDirty();
      state.validations.clear();
      for (const item of state.draft.nodes) invalidateForEdit(item.id);
    }
    summary.textContent = policyText(policy);
    resources.textContent = form.querySelector(":invalid") ? "请检查运行设置" : amount(perUnit);
  }
  form.addEventListener("input", () => sync(true));
  sync(false);
  return h("details", { class: "card settings", open: state.settingsOpen, onToggle: (e) => { if (e.target.isConnected) state.settingsOpen = e.target.open; } },
    h("summary", { "data-testid": "settings-toggle" }, icon("tune"), h("span", {}, h("h3", { text: "运行设置" }), summary, resources)),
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
    h("summary", { text: `候选节点 ${rows.length} · ${formatTime(result.snapshotAtMs)}` }), rows);
}

function blockedView(job) {
  return job.blocked?.nodes?.map((n) => h("div", { class: "small", text: n.worker + " " + shortage(n.free, job.perUnit) }));
}

async function renderQueue(cursor = 0) {
  const body = h("div", { class: "stack", role: "status", text: "正在读取队列…" });
  const refresh = h("button", { class: "btn", onClick: () => renderQueue() }, icon("refresh"), "刷新");
  viewEl.replaceChildren(h("div", { class: "page-head" }, h("h1", { text: "调度队列" }), refresh), body);
  try {
    const { result } = await api.queue(cursor);
    if (!body.isConnected) return;
    body.replaceChildren(h("p", { class: "muted", text: `${result.total} 个等待作业 · ${formatTime(result.snapshotAtMs)}` }));
    if (!result.total) body.append(h("div", { class: "card empty-state" }, h("div", { class: "empty-icon" }, icon("check")), h("h2", { text: "暂无等待作业" })));
    for (const job of result.items) {
      body.append(h("article", { class: "card card-pad stack", "data-testid": "queue-job" },
        h("div", { class: "row" }, h("span", { class: "badge info", text: "#" + job.position }), h("h3", { text: job.job_id }),
          h("span", { class: "badge warn", text: `已等待 ${Math.floor(job.waitedMs / 1000)} 秒` })),
        h("p", {}, waitReasonText(job.reason), blockedView(job)),
        h("div", { class: "muted" }, policyText(job), ` · 当前优先级 ${priorities[job.effectivePriority]} · ${job.units} × ${amount(job.perUnit)}`),
        h("details", {}, h("summary", { text: "运行详情" }), h("pre", { text: JSON.stringify(job, null, 2) }))));
    }
    if (result.nextCursor) body.append(h("button", { class: "btn", text: "下一页", onClick: () => renderQueue(result.nextCursor) }));
  } catch (error) {
    body.replaceChildren(h("div", { class: "notice error", text: `读取失败 · ${error.code}，请刷新重试` }));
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
      setToast("目标版本未安装，无法切换；请先安装插件并刷新目录。", "error");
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
    setBanner({ tone: "error", text: `读取插件版本失败：${error.code} ${error.message || ""}` });
  }
}

function confirmVersionSwitch() {
  const prompt = state.versionPrompt;
  const node = state.draft?.nodes.find((item) => item.id === prompt?.nodeId);
  if (!prompt || !node) return;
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
    if (remove) delete node.config[field.key];
    else node.config[field.key] = valueToStore;
    markDirty();
    invalidateForEdit(node.id);
  };
  if (field.component === "text") {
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
      summary.classList.add("error");
      summary.appendChild(h("div", { class: "code-line" }, h("span", { class: "badge danger", text: error.code || "invalid" }), error.path ? h("code", { text: error.path }) : null));
      if (error.message) summary.appendChild(h("div", { class: "small", text: error.message }));
      else summary.appendChild(h("div", { class: "small", text: "请根据标出的字段修正后重新校验。" }));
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
      slot.textContent = error ? `${error.code}${error.path ? ` · ${error.path}` : ""}${error.message ? ` — ${error.message}` : ""}` : "";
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
    previewButton.disabled = !canWrite() || validation?.status === "checking" || !detail || validation?.status === "error" || preview?.status === "submitting" || Boolean(active);
    previewButton.setAttribute("aria-busy", active ? "true" : "false");
    const label = document.getElementById("preview-label");
    if (label) label.textContent = active ? "预览进行中…" : "运行预览";
    previewButton.title = validation?.status === "error"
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
    body.appendChild(h("div", { class: "notice error" }, h("div", {}, h("strong", { text: `${preview.error?.code || "preview_failed"} ` }), preview.error?.path ? h("code", { text: preview.error.path }) : null, preview.error?.message ? ` — ${preview.error.message}` : "")));
    body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "重试预览" })));
  } else if (preview.status === "query_error") {
    body.appendChild(h("div", { class: "notice error" }, h("div", {}, h("strong", { text: "查询预览状态失败： " }), preview.error?.message || preview.error?.code || "未知错误")));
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
        h("details", { class: "job-details" }, h("summary", { text: "运行详情" }),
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
        job.run_id ? h("button", { class: "btn small danger", type: "button", onClick: () => cancelPreview(nodeId), text: "取消预览" }) : null));
    } else if (stateName === "Completed") {
      renderResult(body, job.result);
    } else if (stateName === "Failed") {
      const error = job.error || {};
      body.appendChild(h("div", { class: "notice error", "data-testid": "preview-error" },
        h("div", {}, h("strong", { text: `${error.code || "plugin_failed"} ` }), error.path ? h("code", { text: error.path }) : null, error.message ? ` — ${error.message}` : "")));
      body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "重试预览" })));
    } else if (stateName === "Cancelled") {
      body.appendChild(h("div", { class: "notice", text: "预览已取消，资源已释放。" }));
      body.appendChild(h("div", { class: "actions-row" }, h("button", { class: "btn small primary", type: "button", onClick: () => startPreview(nodeId), text: "再次预览" })));
    }
    if (job.result && stateName === "Completed") {
      body.appendChild(h("details", {}, h("summary", { text: "查看原始结果 JSON" }), h("pre", { text: JSON.stringify(job.result, null, 2) })));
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
    setToast(`取消预览失败：${error.code} ${error.message || ""}`, "error");
  }
}

function renderNodeStripRefresh() {
  const existing = document.querySelector("[data-testid='node-strip']");
  if (!existing || !state.draft) return;
  const replacement = renderNodeStrip();
  existing.replaceWith(replacement);
}

async function removeNode(nodeId) {
  if (!state.draft) return;
  const index = state.draft.nodes.findIndex((node) => node.id === nodeId);
  if (index < 0) return;
  state.draft.nodes.splice(index, 1);
  state.draft.edges = (state.draft.edges || []).filter((edge) => edge.from !== nodeId && edge.to !== nodeId);
  state.samples.delete(nodeId);
  state.validations.delete(nodeId);
  resetPreview(nodeId);
  state.selectedNodeId = state.draft.nodes[0]?.id || null;
  state.versionPrompt = null;
  markDirty();
  await saveDraft();
  history.replaceState(null, "", routeHash("builder", { draftId: state.draft.id, nodeId: state.selectedNodeId || undefined }));
  state.route = parseRoute();
  render();
}

async function addPluginNode(pluginSummary) {
  try {
    let detail = await getPluginDetail(pluginSummary);
    if (!detail) detail = await getPluginDetail({ id: pluginSummary.id, version: pluginSummary.version });
    if (!detail) throw new ApiError({ code: "plugin_not_found", message: "插件版本不在目录中。" });
    if (!state.draft) {
      const created = await api.createDraft({ name: `${pluginSummary.name} 草稿`, nodes: [], edges: [] });
      openDraft(created.result);
      state.dirty = false;
      state.validations.clear();
      clearAllPreviews();
    }
    const id = nodeIdFor("node");
    const index = state.draft.nodes.length;
    const node = {
      id,
      plugin: { id: detail.id, version: detail.version },
      config: {},
      position: { x: 40 + (index % 4) * 220, y: 40 + Math.floor(index / 4) * 130 },
    };
    state.draft.nodes.push(node);
    state.selectedNodeId = id;
    state.samples.delete(id);
    state.validations.delete(id);
    resetPreview(id);
    state.versionPrompt = null;
    state.dirty = true;
    const saved = await saveDraft();
    if (!saved) {
      render();
      return;
    }
    history.replaceState(null, "", routeHash("builder", { draftId: state.draft.id, nodeId: id }));
    state.route = parseRoute();
    await refreshDrafts();
    render();
    setToast(`已添加节点 ${pluginSummary.name} v${pluginSummary.version}`, "ok");
  } catch (error) {
    setBanner({ tone: "error", text: `添加节点失败：${error.code} ${error.message || ""}` });
    render();
  }
}

/* ------------------------------ Drafts ------------------------------ */

function renderDrafts() {
  viewEl.appendChild(h("div", { class: "page-head" },
    h("div", {},
      h("h1", { text: "草稿" })),
    h("div", { class: "head-actions" },
      h("button", { class: "btn", type: "button", onClick: async () => { await refreshDrafts(); render(); }, text: "刷新" }),
      h("button", { class: "btn primary", type: "button", onClick: newDraft, "data-testid": "new-draft", text: "新建草稿" }))));
  viewEl.appendChild(h("div", { class: "toolbar" }, h("span", { class: "muted small", text: `共 ${state.drafts.length} 个草稿` })));
  if (!state.drafts.length) {
    viewEl.appendChild(h("div", { class: "card empty-state", "data-testid": "drafts-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("article", 32)),
      h("h2", { text: "还没有草稿" }),
      h("div", { class: "actions" }, h("button", { class: "btn primary", type: "button", onClick: newDraft, "data-testid": "new-draft", text: "新建草稿" }))));
    return;
  }
  const list = h("div", { class: "draft-list", "data-testid": "draft-list" });
  for (const draft of state.drafts) {
    list.appendChild(h("article", { class: "card draft-card", "data-testid": `draft-card-${draft.id}` },
      h("div", { class: "row between" }, h("h3", { text: draft.name }), h("span", { class: "badge", text: `修订 ${draft.revision}` })),
      h("div", { class: "meta" }, icon("article"), h("span", { text: `${draft.nodeCount} 个节点` })),
      h("p", { class: "small muted", text: `最近更新：${formatTime(draft.updatedAtMs)}` }),
      h("div", { class: "card-actions" },
        h("a", { class: "btn primary small", href: routeHash("builder", { draftId: draft.id }), "data-testid": `open-draft-${draft.id}`, text: "打开草稿" }))));
  }
  viewEl.appendChild(list);
}

/* ------------------------------- Nodes ------------------------------- */

function renderNodes() {
  viewEl.appendChild(h("div", { class: "page-head" },
    h("div", {},
      h("h1", { text: "集群节点" })),
    h("div", { class: "head-actions" },
      h("button", { class: "btn", type: "button", onClick: async () => { await refreshNodes(); render(); }, "data-testid": "refresh-nodes", text: state.nodesLoading ? "刷新中…" : "刷新节点" }))));
  if (state.nodesError) {
    viewEl.appendChild(h("div", { class: "notice error" }, h("div", {}, h("strong", { text: `${state.nodesError.code} ` }), state.nodesError.message || "读取节点失败。")));
  }
  if (state.nodesLoading) {
    viewEl.appendChild(h("div", { class: "card card-pad muted", text: "正在读取节点…" }));
    return;
  }
  if (!state.nodes.length) {
    viewEl.appendChild(h("div", { class: "card empty-state", "data-testid": "nodes-empty" },
      h("div", { class: "empty-icon", "aria-hidden": "true" }, icon("dns", 32)),
      h("h2", { text: "暂无在线 Worker" }),
      h("p", { text: "启动 Worker 后刷新节点" })));
    return;
  }
  const grid = h("div", { class: "nodes-grid", "data-testid": "nodes-grid" });
  for (const node of state.nodes) {
    const resources = node.resources || {};
    const plugins = resources.plugins || [];
    const labels = resources.labels || {};
    const capabilities = resources.capabilities || [];
    const metrics = h("div", { class: "metric-row" },
      h("span", { class: "metric" }, "槽位 ", h("strong", { text: String(resources.slots ?? "—") })),
      h("span", { class: "metric" }, "CPU ", h("strong", { text: `${resources.cpuMillis ?? "—"}m` })),
      h("span", { class: "metric" }, "内存 ", h("strong", { text: `${resources.memoryMiB ?? "—"} MiB` })));
    grid.appendChild(h("article", { class: "card node-card", "data-testid": `node-card-${node.id}` },
      h("div", { class: "node-head" },
        h("div", { class: "node-identity" }, h("span", { class: "node-avatar", "aria-hidden": "true" }, icon("dns", 24)), h("h3", { class: "mono", text: node.id })),
        h("span", { class: "badge ok" }, icon("check", 14), h("span", { text: "在线" }))),
      metrics,
      h("dl", { class: "kv" },
        h("dt", { text: "资源池" }), h("dd", { text: resources.pool || "—" }),
        h("dt", { text: "标签" }), h("dd", { class: "chip-list" }, ...(Object.entries(labels).length ? Object.entries(labels).map(([key, value]) => h("span", { class: "badge", text: `${key}:${value}` })) : [h("span", { class: "muted", text: "无" })])),
        h("dt", { text: "能力" }), h("dd", { class: "chip-list" }, ...(capabilities.length ? capabilities.map((cap) => h("span", { class: "badge accent", text: cap })) : [h("span", { class: "muted", text: "无" })])),
        h("dt", { text: "已注册插件" }), h("dd", { class: "chip-list" }, ...(plugins.length ? plugins.map((plugin) => h("span", { class: "badge info mono", title: `摘要 ${plugin.digest}`, text: `${plugin.id}@${plugin.version}` })) : [h("span", { class: "muted", text: "尚未注册插件（安装插件后在 Worker 控制台执行 reload）" })]))),
      h("details", {}, h("summary", { text: "会话详情" }),
        h("div", { class: "mono", text: `${node.session} · seq ${node.seq}` }))
    ));
  }
  viewEl.appendChild(grid);
}

/* ------------------------------- Boot ------------------------------- */

window.addEventListener("hashchange", onRoute);
window.addEventListener("beforeunload", (event) => {
  if (state.dirty) { event.preventDefault(); event.returnValue = ""; }
});
let savedTheme = "teal";
try { savedTheme = localStorage.getItem("flowra-studio-theme") || "teal"; } catch { /* storage may be unavailable */ }
applyMaterialTheme(savedTheme);
document.getElementById("theme-toggle")?.addEventListener("click", cycleMaterialTheme);
init();

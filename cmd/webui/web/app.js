"use strict";

const state = {
  instances: [],
  filter: "ALL",
  selectedId: null,
  detailTimer: null,
};

const el = (id) => document.getElementById(id);

// --------------------------------------------------------------- rendering

function render() {
  renderStats();
  renderList();
}

function renderStats() {
  const counts = { RUNNING: 0, COMPLETED: 0, FAILED: 0 };
  for (const inst of state.instances) counts[inst.status] = (counts[inst.status] || 0) + 1;
  el("statAll").textContent = state.instances.length;
  el("statRunning").textContent = counts.RUNNING;
  el("statCompleted").textContent = counts.COMPLETED;
  el("statFailed").textContent = counts.FAILED;
}

// rowElements keeps one DOM node per instance id alive across renders, so a
// tick that doesn't change the data doesn't touch the DOM and doesn't
// replay the entrance animation on every row.
const rowElements = new Map();

function renderList() {
  const list = el("list");
  const filtered = state.filter === "ALL"
    ? state.instances
    : state.instances.filter((i) => i.status === state.filter);

  el("listEmpty").hidden = filtered.length > 0;

  const seen = new Set();
  for (const inst of filtered) {
    seen.add(inst.id);
    let row = rowElements.get(inst.id);
    if (!row) {
      row = createRow(inst.id);
      rowElements.set(inst.id, row);
    }
    updateRow(row, inst);
    list.appendChild(row.el);
  }

  for (const [id, row] of rowElements) {
    if (!seen.has(id)) {
      row.el.remove();
      rowElements.delete(id);
    }
  }
}

function createRow(id) {
  const rowEl = document.createElement("div");
  rowEl.className = "row row-enter";
  rowEl.dataset.id = id;
  rowEl.addEventListener("animationend", () => rowEl.classList.remove("row-enter"), { once: true });
  rowEl.addEventListener("click", () => selectInstance(id));

  const main = document.createElement("div");
  main.className = "row-main";
  const idEl = document.createElement("div");
  idEl.className = "row-id";
  const metaEl = document.createElement("div");
  metaEl.className = "row-meta";
  main.append(idEl, metaEl);

  const badgeEl = document.createElement("span");
  badgeEl.className = "badge";

  rowEl.append(main, badgeEl);
  return { el: rowEl, idEl, metaEl, badgeEl };
}

function updateRow(row, inst) {
  row.idEl.textContent = inst.id;
  row.metaEl.textContent = `${inst.workflow} · ${relativeTime(inst.created_at)}`;
  row.badgeEl.className = "badge " + inst.status;
  row.badgeEl.textContent = inst.status;
  row.el.classList.toggle("selected", inst.id === state.selectedId);
}

// ------------------------------------------------------------ detail panel

async function selectInstance(id) {
  state.selectedId = id;
  renderList();
  el("detailEmpty").hidden = true;
  el("detailContent").hidden = false;

  clearInterval(state.detailTimer);
  await loadDetail(id);
  state.detailTimer = setInterval(() => loadDetail(id), 1000);
}

async function loadDetail(id) {
  if (state.selectedId !== id) return;
  try {
    const res = await fetch(`/api/instances/${encodeURIComponent(id)}`);
    if (!res.ok) throw new Error((await res.json()).error || res.statusText);
    const detail = await res.json();
    if (state.selectedId === id) renderDetail(detail);
  } catch (err) {
    if (state.selectedId === id) showToast(`Failed to load ${id}: ${err.message}`, true);
  }
}

function renderDetail(d) {
  el("detailId").textContent = d.id;
  const statusEl = el("detailStatus");
  statusEl.textContent = d.status;
  statusEl.className = "badge " + d.status;

  el("detailWorkflow").textContent = d.workflow;
  el("detailCreated").textContent = formatTime(d.created_at);
  el("detailUpdated").textContent = formatTime(d.updated_at);
  el("detailEventCount").textContent = (d.history || []).length;

  el("detailInput").textContent = prettyJSON(d.input);
  el("detailResult").textContent = d.result ? prettyJSON(d.result) : "—";

  const errWrap = el("detailErrorWrap");
  if (d.error) {
    errWrap.hidden = false;
    el("detailError").textContent = d.error;
  } else {
    errWrap.hidden = true;
  }

  el("signalBtn").disabled = d.status !== "RUNNING";

  renderTimeline(d.id, d.history || []);

  if (state.detailTimer && d.status !== "RUNNING") {
    clearInterval(state.detailTimer);
    state.detailTimer = null;
  }
}

const EVENT_LABELS = {
  WorkflowStarted: "Workflow started",
  WorkflowCompleted: "Workflow completed",
  WorkflowFailed: "Workflow failed",
  ActivityScheduled: "Activity scheduled",
  ActivityCompleted: "Activity completed",
  ActivityFailed: "Activity failed",
  TimerStarted: "Timer started",
  TimerFired: "Timer fired",
  SignalReceived: "Signal received",
  SideEffect: "Side effect recorded",
};

// Event history is append-only (a durable-engine invariant: past events
// never change or get removed), so refreshing the timeline only ever needs
// to append what's new past the last-rendered count — never rebuild what's
// already on screen. That's what keeps it from re-animating every poll.
let timelineInstanceId = null;
let timelineRenderedCount = 0;

function renderTimeline(instanceId, history) {
  const tl = el("timeline");
  if (instanceId !== timelineInstanceId) {
    tl.innerHTML = "";
    timelineInstanceId = instanceId;
    timelineRenderedCount = 0;
  }
  if (history.length === timelineRenderedCount) return;

  for (const ev of history.slice(timelineRenderedCount)) {
    const li = document.createElement("li");
    li.className = "tl-item tl-enter" + (ev.error ? " err" : "") + (ev.type === "WorkflowCompleted" ? " done" : "");
    li.addEventListener("animationend", () => li.classList.remove("tl-enter"), { once: true });

    const head = document.createElement("div");
    head.className = "tl-head";
    const type = document.createElement("span");
    type.className = "tl-type";
    type.textContent = EVENT_LABELS[ev.type] || ev.type;
    head.appendChild(type);
    if (ev.cmd_id) {
      const cmd = document.createElement("span");
      cmd.className = "tl-cmd";
      cmd.textContent = `cmd ${ev.cmd_id}`;
      head.appendChild(cmd);
    }
    const time = document.createElement("span");
    time.className = "tl-time";
    time.textContent = formatTime(ev.ts);
    head.appendChild(time);
    li.appendChild(head);

    const detailText = eventDetail(ev);
    if (detailText) {
      const d = document.createElement("div");
      d.className = "tl-detail" + (ev.error ? " err" : "");
      d.textContent = detailText;
      li.appendChild(d);
    }
    tl.appendChild(li);
  }
  timelineRenderedCount = history.length;
  tl.scrollTop = tl.scrollHeight;
}

function eventDetail(ev) {
  if (ev.error) return "error: " + ev.error;
  if (ev.name) return ev.name;
  if (ev.payload) {
    const s = typeof ev.payload === "string" ? ev.payload : JSON.stringify(ev.payload);
    return s.length > 120 ? s.slice(0, 117) + "…" : s;
  }
  return "";
}

// -------------------------------------------------------------- SSE stream

function connectStream() {
  const conn = el("conn");
  const label = el("connLabel");
  const source = new EventSource("/api/stream");

  source.onopen = () => {
    conn.className = "conn live";
    label.textContent = "live";
  };
  source.onerror = () => {
    conn.className = "conn down";
    label.textContent = "reconnecting…";
  };
  source.onmessage = (evt) => {
    conn.className = "conn live";
    label.textContent = "live";
    try {
      state.instances = JSON.parse(evt.data) || [];
      render();
    } catch {
      /* ignore malformed frame */
    }
  };
}

// -------------------------------------------------------------- new order

function openModal() {
  el("newOrderBackdrop").hidden = false;
  el("newOrderForm").querySelector('input[name="customer_id"]').focus();
}
function closeModal() {
  el("newOrderBackdrop").hidden = true;
}

async function submitNewOrder(evt) {
  evt.preventDefault();
  const form = evt.target;
  const body = {
    customer_id: form.customer_id.value,
    amount: parseFloat(form.amount.value),
    sku: form.sku.value,
    qty: parseInt(form.qty.value, 10),
  };
  try {
    const res = await fetch("/api/instances", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok) throw new Error((await res.json()).error || res.statusText);
    const { id } = await res.json();
    closeModal();
    showToast(`Started ${id}`);
    selectInstance(id);
  } catch (err) {
    showToast(`Failed to start order: ${err.message}`, true);
  }
}

async function sendShipmentSignal() {
  if (!state.selectedId) return;
  const tracking = "WEB-" + Math.random().toString(36).slice(2, 8).toUpperCase();
  try {
    const res = await fetch(`/api/instances/${encodeURIComponent(state.selectedId)}/signal`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: "shipment_confirmed", payload: { tracking } }),
    });
    if (!res.ok && res.status !== 204) throw new Error((await res.json()).error || res.statusText);
    showToast(`Signalled shipment_confirmed (tracking ${tracking})`);
    loadDetail(state.selectedId);
  } catch (err) {
    showToast(`Signal failed: ${err.message}`, true);
  }
}

// ------------------------------------------------------------------ toast

let toastTimer = null;
function showToast(msg, isError = false) {
  const t = el("toast");
  t.textContent = msg;
  t.className = "toast" + (isError ? " error" : "");
  t.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => (t.hidden = true), 3500);
}

// ------------------------------------------------------------------ utils

function prettyJSON(v) {
  try {
    return JSON.stringify(typeof v === "string" ? JSON.parse(v) : v, null, 2);
  } catch {
    return String(v);
  }
}

function formatTime(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d)) return "—";
  return d.toLocaleTimeString([], { hour12: false }) + "." + String(d.getMilliseconds()).padStart(3, "0");
}

function relativeTime(iso) {
  const d = new Date(iso);
  if (isNaN(d)) return "";
  const seconds = Math.max(0, Math.floor((Date.now() - d.getTime()) / 1000));
  if (seconds < 5) return "just now";
  if (seconds < 60) return `${seconds}s ago`;
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) return `${minutes}m ago`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h ago`;
}

// ----------------------------------------------------------------- wiring

el("newOrderBtn").addEventListener("click", openModal);
el("newOrderCancel").addEventListener("click", closeModal);
el("newOrderBackdrop").addEventListener("click", (e) => {
  if (e.target === el("newOrderBackdrop")) closeModal();
});
el("newOrderForm").addEventListener("submit", submitNewOrder);
el("signalBtn").addEventListener("click", sendShipmentSignal);
el("filters").addEventListener("click", (e) => {
  const btn = e.target.closest(".chip");
  if (!btn) return;
  state.filter = btn.dataset.filter;
  el("filters").querySelectorAll(".chip").forEach((c) => c.classList.toggle("active", c === btn));
  renderList();
});

connectStream();
setInterval(renderList, 15000); // keep "Xs ago" labels fresh

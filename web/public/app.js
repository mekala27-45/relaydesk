const roleSelect = document.getElementById("roleSelect");
const actorInput = document.getElementById("actorInput");
const toastEl = document.getElementById("toast");

function headers() {
  const role = roleSelect.value.trim();
  const actor = actorInput.value.trim() || `${role}-local`;
  return {
    "Content-Type": "application/json",
    "X-Role": role,
    "X-Actor": actor,
  };
}

function showToast(msg, isErr = false) {
  toastEl.style.color = isErr ? "#f85149" : "#38bdf8";
  toastEl.textContent = msg;
}

function el(tag, attrs = {}, text = "") {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === "className") {
      node.className = v;
    } else {
      node.setAttribute(k, v);
    }
  }
  if (text !== "") {
    node.textContent = String(text);
  }
  return node;
}

async function api(url, opts = {}) {
  const res = await fetch(url, { ...opts, headers: { ...headers(), ...(opts.headers || {}) } });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const message = Array.isArray(data.detail)
      ? data.detail.map(d => d.loc.at(-1) + " " + d.msg).join(", ")
      : data.detail;
    throw new Error(message || `HTTP ${res.status}`);
  }
  return data;
}

async function mintToken(workflowId, action) {
  const data = await api("/api/tokens", {
    method: "POST",
    body: JSON.stringify({ workflow_id: workflowId, action, ttl_seconds: 300 }),
  });
  return data.token;
}

function makeButton(label, cls, onClick) {
  const btn = el("button", { className: `btn ${cls}`, type: "button" }, label);
  btn.addEventListener("click", onClick);
  return btn;
}

let latest = 0;
async function refreshAll() {
  const generation = ++latest;
  const [metrics, wfs, audit] = await Promise.all([
    api("/api/metrics"),
    api("/api/workflows"),
    api("/api/audit?limit=25"),
  ]);

  if (generation !== latest) return;
  document.getElementById("kpiTotal").textContent = String(metrics.total_workflows);
  document.getElementById("kpiPending").textContent = String(metrics.by_state.PENDING_APPROVAL || 0);
  document.getElementById("kpiOk").textContent = String(metrics.by_state.SUCCEEDED || 0);
  document.getElementById("kpiDlq").textContent = String(metrics.by_state.DEAD_LETTERED || 0);
  document.getElementById("kpiOutbox").textContent = String(metrics.outbox_pending || 0);
  document.getElementById("kpiAudit").textContent = String(metrics.audit_events);

  const tbody = document.getElementById("wfBody");
  tbody.replaceChildren();
  if (!wfs.length) {
    const empty = el("tr");
    empty.appendChild(el("td", {colspan: "8", className: "empty"}, "Run the race or create a request to start the queue."));
    tbody.appendChild(empty);
  }
  for (const wf of wfs) {
    const tr = el("tr");
    tr.appendChild(el("td", {}, wf.id));
    tr.appendChild(el("td", {}, wf.title));
    tr.appendChild(el("td", {}, wf.target_service));
    tr.appendChild(el("td", {}, `#${wf.shard}`));

    const stateTd = el("td");
    stateTd.appendChild(el("span", { className: `state-pill state-${wf.state}` }, wf.state));
    tr.appendChild(stateTd);
    tr.appendChild(el("td", {}, `v${wf.version}`));
    tr.appendChild(el("td", {}, `${wf.attempts}/${wf.max_attempts}`));

    const actionTd = el("td");
    if (wf.state === "PENDING_APPROVAL") {
      actionTd.appendChild(makeButton("Approve", "ok", () => decideWf(wf.id, wf.version, "approve")));
      actionTd.appendChild(document.createTextNode(" "));
      actionTd.appendChild(makeButton("Reject", "bad", () => decideWf(wf.id, wf.version, "reject")));
    } else if (wf.state === "APPROVED" || wf.state === "RETRY_SCHEDULED") {
      actionTd.appendChild(makeButton("Dispatch OK", "ok", () => dispatchWf(wf.id, false)));
      actionTd.appendChild(document.createTextNode(" "));
      actionTd.appendChild(makeButton("Fail", "bad", () => dispatchWf(wf.id, true)));
    } else if (wf.state === "DEAD_LETTERED") {
      actionTd.appendChild(makeButton("Replay DLQ", "primary", () => replayWf(wf.id)));
    }
    tr.appendChild(actionTd);
    tbody.appendChild(tr);
  }

  const brDiv = document.getElementById("breakers");
  brDiv.replaceChildren();
  if (metrics.circuit_breakers.length === 0) {
    const row = el("div", { className: "breaker-row" });
    row.appendChild(el("span", {}, "No downstream targets yet"));
    row.appendChild(el("span", {}, "-"));
    brDiv.appendChild(row);
  } else {
    for (const b of metrics.circuit_breakers) {
      const row = el("div", { className: "breaker-row" });
      row.appendChild(el("span", {}, b.target_service));
      row.appendChild(
        el("span", { className: b.state === "OPEN" ? "bad" : "ok" }, `${b.state} (fails=${b.consecutive_failures})`)
      );
      brDiv.appendChild(row);
    }
  }

  const feed = document.getElementById("auditFeed");
  feed.replaceChildren();
  for (const ev of audit) {
    const li = el("li");
    li.appendChild(el("strong", {}, ev.action));
    li.appendChild(document.createTextNode(` ${ev.workflow_id} (${ev.role})`));
    li.appendChild(el("br"));
    const detail = ev.detail ? ` · ${ev.detail}` : "";
    li.appendChild(document.createTextNode(`${ev.from_state || "NEW"} -> ${ev.to_state}${detail}`));
    feed.appendChild(li);
  }
}

async function decideWf(id, ver, action) {
  try {
    const token = await mintToken(id, action);
    await api(`/api/workflows/${id}/${action}`, {
      method: "POST",
      body: JSON.stringify({
        expected_version: ver,
        detail: action === "approve" ? "Approved in console" : "Rejected in console",
        approval_token: token,
      }),
    });
    showToast(`${action === "approve" ? "Approved" : "Rejected"} ${id} with action-bound token`);
    refreshAll();
  } catch (e) {
    showToast(e.message, true);
  }
}

async function dispatchWf(id, fail) {
  try {
    const res = await api(`/api/workflows/${id}/dispatch`, {
      method: "POST",
      body: JSON.stringify({ simulate_failure: fail }),
    });
    showToast(`${id}: ${res.workflow.state} (engine=${res.planner.engine}, backoff=${res.planner.delay_ms}ms)`);
    refreshAll();
  } catch (e) {
    showToast(e.message, true);
  }
}

async function replayWf(id) {
  try {
    await api(`/api/workflows/${id}/replay`, { method: "POST" });
    showToast(`Replayed ${id} from DLQ`);
    refreshAll();
  } catch (e) {
    showToast(e.message, true);
  }
}

document.getElementById("createForm").addEventListener("submit", async (e) => {
  e.preventDefault();
  try {
    const res = await api("/api/workflows", {
      method: "POST",
      body: JSON.stringify({
        title: document.getElementById("wfTitle").value.trim(),
        target_service: document.getElementById("wfService").value.trim(),
        idempotency_key: document.getElementById("wfKey").value.trim(),
        payload: { source: "local-web-console" },
      }),
    });
    showToast(`${res.created ? "Created" : "Idempotent hit"} ${res.workflow.id} (shard #${res.workflow.shard}, ${res.planner.engine})`);
    e.target.reset();
    refreshAll();
  } catch (err) {
    showToast(err.message, true);
  }
});

let refreshTimer;
function queueRefresh() {
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(() => refreshAll().catch(err => showToast(err.message, true)), 80);
}

function connectSSE() {
  const badge = document.getElementById("sseStatus");
  const es = new EventSource("/api/events");
  es.onopen = () => {
    badge.textContent = "SSE: live";
    badge.classList.add("live");
  };
  es.addEventListener("connected", queueRefresh);
  es.onmessage = queueRefresh;
  for (const evt of [
    "workflow.created",
    "workflow.approved",
    "workflow.rejected",
    "workflow.succeeded",
    "workflow.retry_scheduled",
    "workflow.dead_lettered",
    "workflow.replayed",
  ]) {
    es.addEventListener(evt, queueRefresh);
  }
  es.onerror = () => {
    badge.textContent = "SSE: reconnecting";
    badge.classList.remove("live");
  };
}

refreshAll().catch(err => showToast(err.message, true));
connectSSE();

const raceButton = document.getElementById("raceButton");
const raceResult = document.getElementById("raceResult");
const cells = Array.from({length: 50}, () => el("span"));
document.getElementById("raceCells").append(...cells);

roleSelect.addEventListener("change", () => {
  raceButton.disabled = roleSelect.value !== "admin" || raceButton.dataset.busy === "true";
  raceButton.title = roleSelect.value !== "admin" ? "Switch to admin for the race" : "";
  queueRefresh();
});

raceButton.addEventListener("click", async () => {
  raceButton.dataset.busy = "true";
  raceButton.disabled = true;
  cells.forEach(cell => cell.className = "");
  raceResult.textContent = "Preparing 50 signed decisions…";
  try {
    const {workflow} = await api("/api/workflows", {
      method: "POST",
      body: JSON.stringify({
        title: "Refresh regional inventory", target_service: "inventory",
        idempotency_key: "race-" + crypto.randomUUID(),
        payload: {example: "race"}
      })
    });
    const requests = await Promise.all(cells.map(async (_, i) => {
      const identity = {"X-Role": "approver", "X-Actor": "reviewer-" + (i + 1)};
      const {token, version} = await api("/api/tokens", {
        method: "POST", headers: identity,
        body: JSON.stringify({workflow_id: workflow.id, action: "approve"})
      });
      if (version !== 1) throw new Error("This request changed before the race started.");
      return {method: "POST", headers: {...headers(), ...identity},
        body: JSON.stringify({expected_version: version, approval_token: token})};
    }));
    raceResult.textContent = "Sending approvals…";
    const results = await Promise.all(requests.map(async (opts, i) => {
      const url = "/api/workflows/" + workflow.id + "/approve";
      const status = await fetch(url, opts).then(r => r.status, () => 0);
      cells[i].className = status === 200 ? "won" : status === 409 ? "stale" : "failed";
      return status;
    }));
    const wins = results.filter(s => s === 200).length;
    const conflicts = results.filter(s => s === 409).length;
    const errors = results.length - wins - conflicts;
    const committed = await api("/api/workflows/" + workflow.id);
    raceResult.textContent = wins + " accepted · " + conflicts + " conflicts · " + errors + " errors";
    if (committed.approved_by) raceResult.textContent += " · " + committed.approved_by;
  } catch (err) {
    raceResult.textContent = err.message;
  } finally {
    raceButton.dataset.busy = "false";
    raceButton.disabled = roleSelect.value !== "admin";
    queueRefresh();
  }
});

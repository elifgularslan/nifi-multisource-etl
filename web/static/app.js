let STATE = null;
let NIFI_FLOW = null;

const VIEW_TITLES = {
  overview: [
    "Multi-Source ETL Architecture & Telemetry",
    "EC2-1 MongoDB (Expenses) + EC2-2 MySQL (Employee) → Converters → Apache NiFi → HDFS → HiveQL",
  ],
  pipeline: [
    "ETL Converters & Apache NiFi Flow Orchestration",
    "Schema transformation logs, NiFi processor definitions, and execution audit history",
  ],
  hdfs: [
    "Hadoop Distributed File System (HDFS) Explorer",
    "Browse raw NDJSON and curated Hive-ready CSV datasets under /user/swe307/",
  ],
  hiveql: [
    "Analytical Work with Apache HiveQL",
    "Interactive SQL/HiveQL workbench joining EC2-1 MongoDB Expenses with EC2-2 MySQL Employees",
  ],
  data: [
    "Source Data Explorer (MySQL Employee & MongoDB Expenses)",
    "Inspect cleaned employee profiles with avatars alongside normalized expense records",
  ],
};

function fmtUSD(v) {
  return "$" + Number(v || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

async function loadAll() {
  const [ovRes, nifiRes] = await Promise.all([
    fetch("/api/overview"),
    fetch("/api/nifi-flow"),
  ]);
  STATE = await ovRes.json();
  NIFI_FLOW = await nifiRes.json();
  renderAll();
}

function renderAll() {
  if (!STATE) return;
  const k = STATE.kpis;
  const lr = STATE.last_run;

  document.getElementById("kpi-emps").textContent = `${k.employees} Employees`;
  document.getElementById("kpi-depts").textContent = `${k.departments} Departments · Payroll ${fmtUSD(k.total_payroll_usd)}`;
  document.getElementById("kpi-exp-usd").textContent = fmtUSD(k.total_expenses_usd);
  document.getElementById("kpi-exp-cnt").textContent = `${k.expenses_count} docs · Pending ${fmtUSD(k.pending_expenses_usd)}`;
  document.getElementById("kpi-hdfs-files").textContent = `${k.hdfs_files} Files`;
  document.getElementById("kpi-hdfs-bytes").textContent = `${(lr.total_hdfs_bytes || 0).toLocaleString()} bytes in /user/swe307`;
  document.getElementById("kpi-latency").textContent = `${lr.duration_ms} ms`;
  document.getElementById("kpi-run-id").textContent = `${lr.run_id} · ${lr.status}`;

  document.getElementById("svg-mongo-cnt").textContent = `${k.expenses_count} documents`;
  document.getElementById("svg-mysql-cnt").textContent = `${k.employees} emps · ${k.departments} depts`;
  document.getElementById("svg-hdfs-cnt").textContent = `${k.hdfs_files} curated files`;

  document.getElementById("cfg-mongo").textContent = STATE.config.ec2_1_mongo.split("/")[0];
  document.getElementById("cfg-mysql").textContent = STATE.config.ec2_2_mysql.split("/")[0];
  document.getElementById("cfg-nifi").textContent = STATE.config.nifi;
  document.getElementById("hdfs-uri-badge").textContent = STATE.config.hdfs;

  renderDeptChart(STATE.charts.by_department);
  renderMonthlyChart(STATE.charts.by_month);
  renderPipelineStages();
  renderNifiProcessors();
  renderHistory();
  renderHdfsTable();
  renderPresets();
  renderEmployees();
  renderExpenses();
}

/* Pure SVG Grouped Bar Chart (Offline-Safe) */
function renderDeptChart(rows) {
  const box = document.getElementById("chart-dept");
  const maxVal = Math.max(...rows.map(r => Math.max(r.payroll, r.expenses)), 100);
  const w = 480, h = 230, padL = 44, padB = 36, padT = 36, padR = 16;
  const chartW = w - padL - padR;
  const chartH = h - padT - padB;
  const groupW = chartW / Math.max(rows.length, 1);

  let bars = "";
  rows.forEach((r, i) => {
    const gx = padL + i * groupW + groupW * 0.14;
    const bw = groupW * 0.32;
    const ph = (r.payroll / maxVal) * chartH;
    const eh = (r.expenses / maxVal) * chartH;

    bars += `
      <rect x="${gx}" y="${padT + chartH - ph}" width="${bw}" height="${ph}" rx="4" fill="#38bdf8" />
      <rect x="${gx + bw + 5}" y="${padT + chartH - eh}" width="${bw}" height="${eh}" rx="4" fill="#10b981" />
      <text x="${gx + bw}" y="${h - 14}" text-anchor="middle" fill="#cbd5e1" font-size="11" font-weight="600">${r.department}</text>
      <text x="${gx + bw / 2}" y="${padT + chartH - ph - 5}" text-anchor="middle" fill="#7dd3fc" font-size="9.5">$${Math.round(r.payroll)}</text>
      <text x="${gx + bw + 5 + bw / 2}" y="${padT + chartH - eh - 5}" text-anchor="middle" fill="#6ee7b7" font-size="9.5">$${Math.round(r.expenses)}</text>
    `;
  });

  box.innerHTML = `
    <svg viewBox="0 0 ${w} ${h}" style="width:100%;height:auto;">
      <line x1="${padL}" y1="${padT + chartH}" x2="${w - padR}" y2="${padT + chartH}" stroke="#334155" />
      <rect x="${padL}" y="2" width="10" height="10" rx="2" fill="#38bdf8"/>
      <text x="${padL + 15}" y="11" fill="#cbd5e1" font-size="11">Payroll (MySQL)</text>
      <rect x="${padL + 125}" y="2" width="10" height="10" rx="2" fill="#10b981"/>
      <text x="${padL + 140}" y="11" fill="#cbd5e1" font-size="11">Expenses (MongoDB)</text>
      ${bars}
    </svg>`;
}

/* Pure SVG Area/Line Chart (Offline-Safe) */
function renderMonthlyChart(rows) {
  const box = document.getElementById("chart-monthly");
  if (!rows.length) { box.innerHTML = ""; return; }
  const maxVal = Math.max(...rows.map(r => r.total_usd), 100);
  const w = 480, h = 220, padL = 44, padB = 34, padT = 24, padR = 20;
  const chartW = w - padL - padR;
  const chartH = h - padT - padB;

  const pts = rows.map((r, i) => {
    const x = padL + (i / Math.max(rows.length - 1, 1)) * chartW;
    const y = padT + chartH - (r.total_usd / maxVal) * chartH;
    return { x, y, r };
  });

  const linePath = pts.map((p, i) => `${i === 0 ? "M" : "L"} ${p.x.toFixed(1)} ${p.y.toFixed(1)}`).join(" ");
  const areaPath = `${linePath} L ${pts[pts.length - 1].x.toFixed(1)} ${padT + chartH} L ${pts[0].x.toFixed(1)} ${padT + chartH} Z`;

  const dots = pts.map(p => `
    <circle cx="${p.x}" cy="${p.y}" r="4.2" fill="#8b5cf6" stroke="#f8fafc" stroke-width="1.5"/>
    <text x="${p.x}" y="${p.y - 9}" text-anchor="middle" fill="#c4b5fd" font-size="9.5">$${Math.round(p.r.total_usd)}</text>
    <text x="${p.x}" y="${h - 10}" text-anchor="middle" fill="#94a3b8" font-size="9.5">${p.r.year_month.slice(5)}</text>
  `).join("");

  box.innerHTML = `
    <svg viewBox="0 0 ${w} ${h}" style="width:100%;height:auto;">
      <defs>
        <linearGradient id="areaGrad" x1="0" y1="0" x2="0" y2="1">
          <stop offset="0%" stop-color="#8b5cf6" stop-opacity="0.45"/>
          <stop offset="100%" stop-color="#8b5cf6" stop-opacity="0.02"/>
        </linearGradient>
      </defs>
      <line x1="${padL}" y1="${padT + chartH}" x2="${w - padR}" y2="${padT + chartH}" stroke="#334155" />
      <path d="${areaPath}" fill="url(#areaGrad)" />
      <path d="${linePath}" fill="none" stroke="#a78bfa" stroke-width="2.5" />
      ${dots}
    </svg>`;
}

function renderPipelineStages() {
  const el = document.getElementById("stages-container");
  const stages = (STATE.last_run && STATE.last_run.stages) || [];
  el.innerHTML = stages.map(s => `
    <div class="stage-card">
      <div class="stage-top">
        <div class="stage-title">${s.name}</div>
        <span class="status-badge ok">${s.status} · ${s.elapsed_ms} ms</span>
      </div>
      <div class="stage-meta">Port :${s.port} · ${s.records} records · ${s.source}</div>
      <ul class="stage-logs">
        ${s.logs.map(l => `<li>${l}</li>`).join("")}
      </ul>
    </div>
  `).join("");
}

function renderNifiProcessors() {
  const tbody = document.getElementById("nifi-proc-tbody");
  const procs = (NIFI_FLOW && NIFI_FLOW.flowContents && NIFI_FLOW.flowContents.processors) || [];
  tbody.innerHTML = procs.map(p => `
    <tr>
      <td><strong>${p.name}</strong></td>
      <td><code>${p.type.split(".").pop()}</code></td>
      <td>${p.schedulingPeriod || "Event-driven"}</td>
    </tr>
  `).join("");
}

function renderHistory() {
  const tbody = document.getElementById("history-tbody");
  tbody.innerHTML = (STATE.run_history || []).map(h => `
    <tr>
      <td><code>${h.run_id}</code></td>
      <td>${h.mode}</td>
      <td>${h.total_records}</td>
      <td>${h.total_hdfs_bytes.toLocaleString()} B</td>
      <td>${h.duration_ms} ms</td>
      <td><span class="status-badge ok">${h.status}</span></td>
    </tr>
  `).join("");
}

function renderHdfsTable() {
  const tbody = document.getElementById("hdfs-tbody");
  const files = STATE.hdfs_files || [];
  tbody.innerHTML = files.map((f, idx) => `
    <tr class="clickable" data-idx="${idx}">
      <td><code>${f.hdfs_path}</code></td>
      <td><span class="status-badge info">${f.format}</span></td>
      <td>${f.size_bytes.toLocaleString()} B</td>
      <td>${f.replication}x</td>
      <td>${f.source}</td>
      <td>${f.updated_at}</td>
    </tr>
  `).join("");

  tbody.querySelectorAll("tr").forEach(tr => {
    tr.addEventListener("click", () => {
      const f = files[Number(tr.dataset.idx)];
      document.getElementById("hdfs-preview-title").textContent = `HDFS Block Preview — ${f.hdfs_path}`;
      document.getElementById("hdfs-preview-code").textContent = f.preview;
    });
  });

  if (files.length) {
    document.getElementById("hdfs-preview-title").textContent = `HDFS Block Preview — ${files[0].hdfs_path}`;
    document.getElementById("hdfs-preview-code").textContent = files[0].preview;
  }
}

let presetsRendered = false;
function renderPresets() {
  if (presetsRendered) return;
  presetsRendered = true;
  const bar = document.getElementById("preset-queries");
  const presets = STATE.preset_queries || [];
  bar.innerHTML = presets.map((q, idx) => `
    <button class="preset-btn ${idx === 0 ? "active" : ""}" data-idx="${idx}">${q.title}</button>
  `).join("");

  bar.querySelectorAll(".preset-btn").forEach(btn => {
    btn.addEventListener("click", () => {
      bar.querySelectorAll(".preset-btn").forEach(b => b.classList.remove("active"));
      btn.classList.add("active");
      const q = presets[Number(btn.dataset.idx)];
      document.getElementById("hiveql-editor").value = q.sql;
      document.getElementById("hive-query-desc").textContent = q.description;
      executeHiveQL();
    });
  });

  if (presets.length) {
    document.getElementById("hiveql-editor").value = presets[0].sql;
    document.getElementById("hive-query-desc").textContent = presets[0].description;
    executeHiveQL();
  }
}

async function executeHiveQL() {
  const sql = document.getElementById("hiveql-editor").value;
  const res = await fetch("/api/hiveql", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ sql }),
  });
  const data = await res.json();
  const thead = document.getElementById("hiveql-thead");
  const tbody = document.getElementById("hiveql-tbody");
  const meta = document.getElementById("hiveql-meta");

  if (data.error) {
    meta.textContent = `Error: ${data.error}`;
    thead.innerHTML = "";
    tbody.innerHTML = `<tr><td style="color:#fb7185;">${data.error}</td></tr>`;
    return;
  }

  meta.textContent = `${data.row_count} rows returned in ${data.elapsed_ms} ms · ${data.engine}`;
  thead.innerHTML = `<tr>${data.columns.map(c => `<th>${c}</th>`).join("")}</tr>`;
  tbody.innerHTML = data.rows.map(r => `
    <tr>${data.columns.map(c => `<td>${r[c] === null ? "NULL" : r[c]}</td>`).join("")}</tr>
  `).join("");
}

function renderEmployees() {
  const grid = document.getElementById("emp-grid");
  grid.innerHTML = (STATE.employees || []).map(e => `
    <div class="emp-card">
      <img class="emp-avatar" src="/images/${e.img}" alt="${e.ename}" />
      <div>
        <div class="emp-name">${e.ename} <span style="color:#64748b;font-weight:500;">#${e.empno}</span></div>
        <div class="emp-role">${e.job} · ${e.dname} (${e.loc})</div>
        <div class="emp-nums">Sal: $${e.sal} · Exp: $${e.total_expenses}</div>
      </div>
    </div>
  `).join("");
}

function renderExpenses() {
  const tbody = document.getElementById("expenses-tbody");
  tbody.innerHTML = (STATE.expenses || []).map(x => `
    <tr>
      <td><code>${x.expense_id}</code></td>
      <td><strong>${x.ename || x.empno}</strong></td>
      <td>${x.dname || x.deptno}</td>
      <td>${x.category}</td>
      <td>${x.expense_date}</td>
      <td>${x.payment_method}</td>
      <td><strong>${fmtUSD(x.amount_usd)}</strong></td>
      <td><span class="status-badge ${x.status === "APPROVED" ? "ok" : "pending"}">${x.status}</span></td>
    </tr>
  `).join("");
}

/* Navigation & Actions */
function activateView(view) {
  const btn = document.querySelector(`.nav-item[data-view="${view}"]`);
  if (!btn) return;
  document.querySelectorAll(".nav-item").forEach(b => b.classList.remove("active"));
  btn.classList.add("active");
  document.querySelectorAll(".view").forEach(v => v.classList.remove("active"));
  document.getElementById(`view-${view}`).classList.add("active");
  document.getElementById("page-title").textContent = VIEW_TITLES[view][0];
  document.getElementById("page-subtitle").textContent = VIEW_TITLES[view][1];
}

document.querySelectorAll(".nav-item").forEach(btn => {
  btn.addEventListener("click", () => activateView(btn.dataset.view));
});

const initialView = new URLSearchParams(window.location.search).get("view");
if (initialView && VIEW_TITLES[initialView]) {
  activateView(initialView);
}

document.getElementById("btn-run-etl").addEventListener("click", async () => {
  const btn = document.getElementById("btn-run-etl");
  const mode = document.getElementById("etl-mode-select").value;
  btn.disabled = true;
  btn.textContent = "Running ETL...";
  try {
    const res = await fetch("/api/run-etl", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ mode }),
    });
    const data = await res.json();
    STATE = data.overview;
    renderAll();
  } finally {
    btn.disabled = false;
    btn.innerHTML = '<span class="btn-spark">▶</span> Run ETL Pipeline';
  }
});

document.getElementById("btn-run-hiveql").addEventListener("click", executeHiveQL);

loadAll();

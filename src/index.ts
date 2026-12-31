import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
import express, { type NextFunction, type Request, type Response } from "express";

const envFile = path.resolve(process.cwd(), ".env");
if (fs.existsSync(envFile)) {
  process.loadEnvFile(envFile);
}

const PORT = Number.parseInt(process.env.PORT ?? "3000", 10);
const DB_PATH = process.env.DB_PATH?.trim() || path.resolve("data/stats.db");
const STATS_TOKEN = process.env.STATS_TOKEN?.trim() ?? "";
const DASHBOARD_USER = process.env.DASHBOARD_USER?.trim() ?? "";
const DASHBOARD_PASSWORD = process.env.DASHBOARD_PASSWORD?.trim() ?? "";
const ALLOWED_ORIGINS = (
  process.env.STATS_ALLOWED_ORIGINS ?? "https://adventure.land,http://adventure.land"
)
  .split(",")
  .map((value) => value.trim())
  .filter(Boolean);
const RETENTION_DAYS = Number.parseInt(process.env.STATS_RETENTION_DAYS ?? "90", 10);

if (!STATS_TOKEN) {
  console.error("STATS_TOKEN is required (see .env.example)");
  process.exit(1);
}
if (!Number.isFinite(PORT) || PORT <= 0) {
  console.error(`Invalid PORT: ${process.env.PORT}`);
  process.exit(1);
}
if (!DASHBOARD_USER || !DASHBOARD_PASSWORD) {
  console.warn("DASHBOARD_USER/DASHBOARD_PASSWORD are not set; dashboard and read API are disabled");
}

if (DB_PATH !== ":memory:") {
  fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
}

const db = new Database(DB_PATH);
db.pragma("journal_mode = WAL");
db.pragma("synchronous = NORMAL");
db.pragma("busy_timeout = 5000");

db.exec(`
  CREATE TABLE IF NOT EXISTS batches (
    batch_id TEXT PRIMARY KEY,
    received_at INTEGER NOT NULL
  );

  CREATE TABLE IF NOT EXISTS samples (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    character TEXT NOT NULL,
    scenario TEXT NOT NULL,
    session_id TEXT,
    metric TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('counter', 'gauge')),
    value REAL NOT NULL,
    ts INTEGER NOT NULL
  );

  CREATE INDEX IF NOT EXISTS idx_samples_lookup
    ON samples (character, scenario, metric, ts);
  CREATE INDEX IF NOT EXISTS idx_samples_ts
    ON samples (ts);
`);

const sampleColumns = db.prepare("PRAGMA table_info(samples)").all() as Array<{ name: string }>;
if (!sampleColumns.some((column) => column.name === "session_id")) {
  db.exec("ALTER TABLE samples ADD COLUMN session_id TEXT");
}
db.exec("CREATE INDEX IF NOT EXISTS idx_samples_session ON samples (character, session_id, ts)");

interface IngestBatch {
  batchId: string;
  sessionId: string | null;
  character: string;
  scenario: string;
  sentAt: number | null;
  counters: Record<string, number>;
  gauges: Record<string, number>;
}

interface PeriodFilter {
  fromTs?: number;
  toTs?: number;
  character?: string;
  scenario?: string;
}

interface SummaryResult {
  counters: Array<{
    character: string;
    scenario: string;
    metric: string;
    total: number;
    samples: number;
    lastTs: number;
  }>;
  gauges: Array<{
    character: string;
    scenario: string;
    metric: string;
    value: number;
    ts: number;
  }>;
}

interface SessionResult {
  character: string;
  scenario: string;
  sessionId: string;
  startTs: number;
  endTs: number;
  sampleCount: number;
  counters: Record<string, number>;
  gauges: Record<string, number>;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseMetricMap(value: unknown, field: string): Record<string, number> | string {
  if (value === undefined) return {};
  if (!isPlainObject(value)) return `${field} must be an object`;
  const entries = Object.entries(value);
  if (entries.length > 200) return `${field} has too many metrics (max 200)`;
  const result: Record<string, number> = {};
  for (const [name, raw] of entries) {
    if (!/^[a-zA-Z0-9_.:-]{1,80}$/.test(name)) {
      return `${field} has invalid metric name: ${name}`;
    }
    if (typeof raw !== "number" || !Number.isFinite(raw)) {
      return `${field}.${name} must be a finite number`;
    }
    result[name] = raw;
  }
  return result;
}

function parseBatch(body: unknown): IngestBatch | string {
  if (!isPlainObject(body)) return "body must be a JSON object";

  const batchId = typeof body.batchId === "string" ? body.batchId.trim() : "";
  if (!batchId || batchId.length > 128) return "batchId must be a non-empty string (max 128 chars)";

  const character = typeof body.character === "string" ? body.character.trim() : "";
  if (!character || character.length > 100) return "character must be a non-empty string (max 100 chars)";

  const scenario = typeof body.scenario === "string" ? body.scenario.trim() : "";
  if (!scenario || scenario.length > 100) return "scenario must be a non-empty string (max 100 chars)";

  const sessionId =
    typeof body.sessionId === "string" && body.sessionId.trim()
      ? body.sessionId.trim().slice(0, 128)
      : null;

  const counters = parseMetricMap(body.counters, "counters");
  if (typeof counters === "string") return counters;

  const gauges = parseMetricMap(body.gauges, "gauges");
  if (typeof gauges === "string") return gauges;

  if (Object.keys(counters).length === 0 && Object.keys(gauges).length === 0) {
    return "batch contains no metrics";
  }

  const sentAt =
    typeof body.sentAt === "number" && Number.isFinite(body.sentAt) ? body.sentAt : null;

  return { batchId, sessionId, character, scenario, sentAt, counters, gauges };
}

const insertBatch = db.prepare(
  "INSERT OR IGNORE INTO batches (batch_id, received_at) VALUES (?, ?)",
);
const insertSample = db.prepare(
  `INSERT INTO samples (batch_id, character, scenario, session_id, metric, kind, value, ts)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
);

const ingestTx = db.transaction((batch: IngestBatch, receivedAt: number) => {
  const batchResult = insertBatch.run(batch.batchId, receivedAt);
  if (batchResult.changes === 0) {
    return { duplicate: true, inserted: 0 };
  }

  let inserted = 0;
  for (const [metric, value] of Object.entries(batch.counters)) {
    insertSample.run(
      batch.batchId,
      batch.character,
      batch.scenario,
      batch.sessionId,
      metric,
      "counter",
      value,
      receivedAt,
    );
    inserted++;
  }
  for (const [metric, value] of Object.entries(batch.gauges)) {
    insertSample.run(
      batch.batchId,
      batch.character,
      batch.scenario,
      batch.sessionId,
      metric,
      "gauge",
      value,
      receivedAt,
    );
    inserted++;
  }
  return { duplicate: false, inserted };
});

function tokensEqual(a: string, b: string): boolean {
  const left = Buffer.from(a);
  const right = Buffer.from(b);
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

function extractBearer(req: Request): string {
  const header = req.header("authorization") ?? "";
  return header.startsWith("Bearer ") ? header.slice("Bearer ".length).trim() : "";
}

function extractBasic(req: Request): { user: string; password: string } | null {
  const header = req.header("authorization") ?? "";
  if (!header.startsWith("Basic ")) return null;
  try {
    const decoded = Buffer.from(header.slice("Basic ".length).trim(), "base64").toString("utf8");
    const separator = decoded.indexOf(":");
    if (separator === -1) return null;
    return { user: decoded.slice(0, separator), password: decoded.slice(separator + 1) };
  } catch {
    return null;
  }
}

function authorizeIngest(req: Request, res: Response, next: NextFunction): void {
  const token = extractBearer(req);
  if (!token || !tokensEqual(token, STATS_TOKEN)) {
    res.status(401).json({ ok: false, error: "unauthorized" });
    return;
  }
  next();
}

function authorizeView(req: Request, res: Response, next: NextFunction): void {
  if (!DASHBOARD_USER || !DASHBOARD_PASSWORD) {
    res.status(503).json({ ok: false, error: "dashboard is disabled (DASHBOARD_USER/DASHBOARD_PASSWORD not set)" });
    return;
  }

  const bearer = extractBearer(req);
  if (bearer && tokensEqual(bearer, STATS_TOKEN)) {
    next();
    return;
  }

  const basic = extractBasic(req);
  if (
    basic &&
    tokensEqual(basic.user, DASHBOARD_USER) &&
    tokensEqual(basic.password, DASHBOARD_PASSWORD)
  ) {
    next();
    return;
  }

  if (req.path.startsWith("/api/")) {
    res.status(401).json({ ok: false, error: "unauthorized" });
    return;
  }
  res.setHeader("WWW-Authenticate", 'Basic realm="adventure-land-stats", charset="UTF-8"');
  res.status(401).send("Authentication required");
}

function firstQueryValue(value: unknown): string | undefined {
  if (typeof value === "string") return value.trim() || undefined;
  if (Array.isArray(value) && typeof value[0] === "string") return value[0].trim() || undefined;
  return undefined;
}

function parseEpochQuery(value: unknown): number | undefined {
  const raw = firstQueryValue(value);
  if (!raw) return undefined;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function parsePeriod(req: Request): PeriodFilter {
  return {
    fromTs: parseEpochQuery(req.query.from),
    toTs: parseEpochQuery(req.query.to),
    character: firstQueryValue(req.query.character),
    scenario: firstQueryValue(req.query.scenario),
  };
}

function buildWhere(period: PeriodFilter, extra?: { kind?: string; metric?: string; alias?: string }): {
  where: string;
  params: unknown[];
} {
  const prefix = extra?.alias ? `${extra.alias}.` : "";
  const filters: string[] = [];
  const params: unknown[] = [];
  if (extra?.kind) {
    filters.push(`${prefix}kind = ?`);
    params.push(extra.kind);
  }
  if (extra?.metric) {
    filters.push(`${prefix}metric = ?`);
    params.push(extra.metric);
  }
  if (period.character) {
    filters.push(`${prefix}character = ?`);
    params.push(period.character);
  }
  if (period.scenario) {
    filters.push(`${prefix}scenario = ?`);
    params.push(period.scenario);
  }
  if (period.fromTs !== undefined) {
    filters.push(`${prefix}ts >= ?`);
    params.push(period.fromTs);
  }
  if (period.toTs !== undefined) {
    filters.push(`${prefix}ts < ?`);
    params.push(period.toTs);
  }
  return { where: filters.length > 0 ? filters.join(" AND ") : "1 = 1", params };
}

function getSummary(period: PeriodFilter): SummaryResult {
  const counterWhere = buildWhere(period, { kind: "counter" });
  const counterRows = db
    .prepare(
      `SELECT character, scenario, metric,
              SUM(value) AS total,
              COUNT(*) AS samples,
              MAX(ts) AS lastTs
       FROM samples
       WHERE ${counterWhere.where}
       GROUP BY character, scenario, metric
       ORDER BY character, scenario, metric`,
    )
    .all(...counterWhere.params) as SummaryResult["counters"];

  const gaugeWhere = buildWhere(period, { kind: "gauge", alias: "s" });
  const gaugeWhereInner = buildWhere(period, { kind: "gauge" });
  const gaugeRows = db
    .prepare(
      `SELECT s.character, s.scenario, s.metric, s.value, s.ts
       FROM samples s
       JOIN (
         SELECT character, scenario, metric, MAX(id) AS id
         FROM samples
         WHERE ${gaugeWhereInner.where}
         GROUP BY character, scenario, metric
       ) latest ON latest.id = s.id
       ORDER BY s.character, s.scenario, s.metric`,
    )
    .all(...gaugeWhere.params) as SummaryResult["gauges"];

  return { counters: counterRows, gauges: gaugeRows };
}

function getSessions(period: PeriodFilter): SessionResult[] {
  const sessionWhere = buildWhere(period);
  const rows = db
    .prepare(
      `SELECT character, scenario,
              COALESCE(session_id, 'legacy') AS sessionId,
              MIN(ts) AS startTs,
              MAX(ts) AS endTs,
              COUNT(*) AS sampleCount
       FROM samples
       WHERE ${sessionWhere.where}
       GROUP BY character, scenario, COALESCE(session_id, 'legacy')
       ORDER BY endTs DESC`,
    )
    .all(...sessionWhere.params) as Array<{
    character: string;
    scenario: string;
    sessionId: string;
    startTs: number;
    endTs: number;
    sampleCount: number;
  }>;

  const sessions = new Map<string, SessionResult>();
  for (const row of rows) {
    const key = `${row.character}\u0000${row.scenario}\u0000${row.sessionId}`;
    sessions.set(key, { ...row, counters: {}, gauges: {} });
  }

  const counterWhere = buildWhere(period, { kind: "counter" });
  const counterRows = db
    .prepare(
      `SELECT character, scenario,
              COALESCE(session_id, 'legacy') AS sessionId,
              metric,
              SUM(value) AS total
       FROM samples
       WHERE ${counterWhere.where}
       GROUP BY character, scenario, COALESCE(session_id, 'legacy'), metric`,
    )
    .all(...counterWhere.params) as Array<{
    character: string;
    scenario: string;
    sessionId: string;
    metric: string;
    total: number;
  }>;
  for (const row of counterRows) {
    const key = `${row.character}\u0000${row.scenario}\u0000${row.sessionId}`;
    const session = sessions.get(key);
    if (session) session.counters[row.metric] = row.total;
  }

  const gaugeWhereInner = buildWhere(period, { kind: "gauge" });
  const gaugeRows = db
    .prepare(
      `SELECT s.character, s.scenario,
              COALESCE(s.session_id, 'legacy') AS sessionId,
              s.metric, s.value, s.ts
       FROM samples s
       JOIN (
         SELECT character, scenario, COALESCE(session_id, 'legacy') AS sessionId,
                metric, MAX(id) AS id
         FROM samples
         WHERE ${gaugeWhereInner.where}
         GROUP BY character, scenario, COALESCE(session_id, 'legacy'), metric
       ) latest ON latest.id = s.id
       ORDER BY s.ts DESC`,
    )
    .all(...gaugeWhereInner.params) as Array<{
    character: string;
    scenario: string;
    sessionId: string;
    metric: string;
    value: number;
    ts: number;
  }>;
  for (const row of gaugeRows) {
    const key = `${row.character}\u0000${row.scenario}\u0000${row.sessionId}`;
    const session = sessions.get(key);
    if (session) session.gauges[row.metric] = row.value;
  }

  return Array.from(sessions.values());
}

function escapeHtml(value: unknown): string {
  return String(value)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#39;");
}

function formatUtc(ts: number): string {
  return new Date(ts).toISOString().replace("T", " ").slice(0, 19);
}

function formatDuration(ms: number): string {
  const totalSeconds = Math.max(0, Math.round(ms / 1000));
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;
  if (hours > 0) return `${hours}h ${minutes}m`;
  if (minutes > 0) return `${minutes}m ${seconds}s`;
  return `${seconds}s`;
}

function formatNumber(value: number): string {
  if (Number.isInteger(value)) return value.toLocaleString("en-US");
  return value.toLocaleString("en-US", { maximumFractionDigits: 2 });
}

function dateInputValue(ms: number): string {
  return new Date(ms).toISOString().slice(0, 10);
}

function parseDateInput(value: unknown): number | undefined {
  const raw = firstQueryValue(value);
  if (!raw || !/^\d{4}-\d{2}-\d{2}$/.test(raw)) return undefined;
  const parsed = Date.parse(`${raw}T00:00:00.000Z`);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function renderPivotTable(
  title: string,
  rows: Array<{ character: string; metric: string; value: number }>,
): string {
  if (rows.length === 0) {
    return `<section class="card"><h2>${escapeHtml(title)}</h2><p class="muted">Нет данных</p></section>`;
  }
  const characters = Array.from(new Set(rows.map((row) => row.character))).sort();
  const metrics = Array.from(new Set(rows.map((row) => row.metric))).sort();
  const valueByCharacter = new Map<string, Map<string, number>>();
  for (const row of rows) {
    let map = valueByCharacter.get(row.character);
    if (!map) {
      map = new Map();
      valueByCharacter.set(row.character, map);
    }
    map.set(row.metric, row.value);
  }

  const head = `<tr><th>Персонаж</th>${metrics.map((metric) => `<th>${escapeHtml(metric)}</th>`).join("")}</tr>`;
  const body = characters
    .map((character) => {
      const map = valueByCharacter.get(character) ?? new Map();
      return `<tr><td>${escapeHtml(character)}</td>${metrics
        .map((metric) => {
          const value = map.get(metric);
          return `<td class="num">${value === undefined ? "—" : formatNumber(value)}</td>`;
        })
        .join("")}</tr>`;
    })
    .join("");

  return `<section class="card"><h2>${escapeHtml(title)}</h2><div class="table-wrap"><table><thead>${head}</thead><tbody>${body}</tbody></table></div></section>`;
}

function renderSessionsTable(sessions: SessionResult[]): string {
  if (sessions.length === 0) {
    return `<section class="card"><h2>Сессии</h2><p class="muted">Нет сессий за выбранный период</p></section>`;
  }
  const rows = sessions
    .map((session) => {
      const counters = Object.entries(session.counters)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([name, value]) => `${name}=${formatNumber(value)}`)
        .join(", ");
      const gauges = Object.entries(session.gauges)
        .sort(([a], [b]) => a.localeCompare(b))
        .map(([name, value]) => `${name}=${formatNumber(value)}`)
        .join(", ");
      return `<tr>
        <td>${escapeHtml(session.character)}</td>
        <td>${escapeHtml(session.scenario)}</td>
        <td class="mono">${escapeHtml(session.sessionId.slice(0, 8))}</td>
        <td class="mono">${formatUtc(session.startTs)}</td>
        <td class="mono">${formatUtc(session.endTs)}</td>
        <td class="num">${formatDuration(session.endTs - session.startTs)}</td>
        <td class="num">${session.sampleCount}</td>
        <td class="metrics">${counters || "—"}</td>
        <td class="metrics">${gauges || "—"}</td>
      </tr>`;
    })
    .join("");

  return `<section class="card">
    <h2>Сессии <span class="muted small">(время в UTC)</span></h2>
    <div class="table-wrap">
      <table>
        <thead><tr>
          <th>Персонаж</th><th>Сценарий</th><th>Сессия</th><th>Начало</th><th>Конец</th>
          <th>Длительность</th><th>Семплов</th><th>Счётчики</th><th>Последние гейджи</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  </section>`;
}

function renderDashboardPage(period: PeriodFilter, fromDate: string, toDate: string, metric: string): string {
  const summary = getSummary(period);
  const sessions = getSessions(period);

  const characters = Array.from(
    new Set([
      ...summary.counters.map((row) => row.character),
      ...summary.gauges.map((row) => row.character),
      ...sessions.map((row) => row.character),
    ]),
  ).sort();

  const metricKinds: Record<string, string> = {};
  for (const row of summary.counters) metricKinds[row.metric] = "counter";
  for (const row of summary.gauges) metricKinds[row.metric] = "gauge";
  const allMetrics = Object.keys(metricKinds).sort();
  const selectedMetric = allMetrics.includes(metric) ? metric : (allMetrics.includes("gold") ? "gold" : allMetrics[0] ?? "");

  const characterOptions = characters
    .map(
      (name) =>
        `<option value="${escapeHtml(name)}"${name === period.character ? " selected" : ""}>${escapeHtml(name)}</option>`,
    )
    .join("");
  const metricOptions = allMetrics
    .map(
      (name) =>
        `<option value="${escapeHtml(name)}"${name === selectedMetric ? " selected" : ""}>${escapeHtml(name)} (${metricKinds[name]})</option>`,
    )
    .join("");

  const counterRows = summary.counters.map((row) => ({
    character: row.character,
    metric: row.metric,
    value: row.total,
  }));
  const gaugeRows = summary.gauges.map((row) => ({
    character: row.character,
    metric: row.metric,
    value: row.value,
  }));

  const chartConfig = {
    fromTs: period.fromTs ?? null,
    toTs: period.toTs ?? null,
    character: period.character ?? null,
    metric: selectedMetric,
    kind: metricKinds[selectedMetric] ?? null,
    characters,
  };

  return `<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Adventure Land Stats</title>
  <style>
    :root { color-scheme: dark; --bg:#10131a; --card:#171b25; --border:#283040; --text:#e6e9ef; --muted:#8b93a7; --accent:#6ea8fe; }
    * { box-sizing: border-box; }
    body { margin:0; padding:24px; background:var(--bg); color:var(--text); font: 14px/1.45 system-ui, -apple-system, "Segoe UI", sans-serif; }
    h1 { margin:0 0 16px; font-size:22px; }
    h2 { margin:0 0 12px; font-size:16px; }
    .muted { color:var(--muted); }
    .small { font-size:12px; font-weight:400; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:16px; margin-bottom:16px; }
    form.filters { display:flex; flex-wrap:wrap; gap:12px; align-items:flex-end; }
    label { display:flex; flex-direction:column; gap:4px; font-size:12px; color:var(--muted); }
    input, select, button { background:#0d1017; color:var(--text); border:1px solid var(--border); border-radius:6px; padding:6px 8px; font:inherit; }
    button { cursor:pointer; background:#1d2a44; border-color:#2a3d63; }
    button:hover { background:#26375a; }
    .table-wrap { overflow-x:auto; }
    table { border-collapse:collapse; width:100%; font-size:13px; }
    th, td { border-bottom:1px solid var(--border); padding:6px 8px; text-align:left; vertical-align:top; }
    th { color:var(--muted); font-weight:600; sticky: top; white-space:nowrap; }
    td.num, th.num { text-align:right; font-variant-numeric:tabular-nums; white-space:nowrap; }
    td.mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; white-space:nowrap; font-size:12px; }
    td.metrics { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size:12px; min-width:220px; }
    .charts { display:grid; grid-template-columns:repeat(auto-fit, minmax(340px, 1fr)); gap:16px; }
    .chart-box { background:#0d1017; border:1px solid var(--border); border-radius:8px; padding:10px; }
    .chart-box h3 { margin:0 0 6px; font-size:13px; font-weight:600; }
    canvas { width:100%; height:180px; display:block; }
  </style>
</head>
<body>
  <h1>Adventure Land Stats</h1>
  <section class="card">
    <form class="filters" method="get" action="/">
      <label>С даты (UTC)<input type="date" name="from" value="${escapeHtml(fromDate)}"></label>
      <label>По дату (UTC)<input type="date" name="to" value="${escapeHtml(toDate)}"></label>
      <label>Персонаж
        <select name="character"><option value="">все</option>${characterOptions}</select>
      </label>
      <label>Метрика графика
        <select name="metric" onchange="this.form.submit()">${metricOptions || '<option value="">нет метрик</option>'}</select>
      </label>
      <button type="submit">Показать</button>
    </form>
  </section>

  ${renderPivotTable("Счётчики за период (сумма)", counterRows)}
  ${renderPivotTable("Гейджи (последние значения)", gaugeRows)}
  <section class="card">
    <h2>График: ${escapeHtml(selectedMetric || "—")}</h2>
    <div class="charts" id="charts"></div>
  </section>
  ${renderSessionsTable(sessions)}

  <script>
    const STATS_CONFIG = ${JSON.stringify(chartConfig).replaceAll("<", "\\u003c")};
    function drawChart(canvas, samples) {
      const dpr = window.devicePixelRatio || 1;
      const width = canvas.clientWidth || 600;
      const height = canvas.clientHeight || 180;
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
      const ctx = canvas.getContext("2d");
      ctx.scale(dpr, dpr);
      ctx.clearRect(0, 0, width, height);
      if (!samples || samples.length === 0) {
        ctx.fillStyle = "#8b93a7";
        ctx.font = "12px system-ui, sans-serif";
        ctx.fillText("нет данных", 10, 22);
        return;
      }
      const pad = { left: 52, right: 12, top: 12, bottom: 24 };
      const plotW = Math.max(1, width - pad.left - pad.right);
      const plotH = Math.max(1, height - pad.top - pad.bottom);
      const xs = samples.map(s => s.ts);
      const ys = samples.map(s => s.value);
      const minX = Math.min(...xs);
      const maxX = Math.max(...xs);
      let minY = Math.min(...ys);
      let maxY = Math.max(...ys);
      if (minY === maxY) { minY -= 1; maxY += 1; }
      const xOf = t => pad.left + (maxX === minX ? 0.5 : (t - minX) / (maxX - minX)) * plotW;
      const yOf = v => pad.top + (1 - (v - minY) / (maxY - minY)) * plotH;
      ctx.strokeStyle = "#283040";
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, pad.top);
      ctx.lineTo(pad.left, pad.top + plotH);
      ctx.lineTo(pad.left + plotW, pad.top + plotH);
      ctx.stroke();
      ctx.fillStyle = "#8b93a7";
      ctx.font = "11px ui-monospace, monospace";
      ctx.fillText(String(Number(maxY.toFixed(2))), 4, pad.top + 8);
      ctx.fillText(String(Number(minY.toFixed(2))), 4, pad.top + plotH);
      ctx.fillText(new Date(minX).toISOString().slice(11, 16), pad.left, height - 6);
      const maxLabel = new Date(maxX).toISOString().slice(11, 16);
      ctx.fillText(maxLabel, pad.left + plotW - ctx.measureText(maxLabel).width, height - 6);
      ctx.strokeStyle = "#6ea8fe";
      ctx.lineWidth = 1.6;
      ctx.beginPath();
      samples.forEach((s, i) => {
        const x = xOf(s.ts);
        const y = yOf(s.value);
        if (i === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
      });
      ctx.stroke();
      if (samples.length <= 120) {
        ctx.fillStyle = "#6ea8fe";
        for (const s of samples) {
          ctx.beginPath();
          ctx.arc(xOf(s.ts), yOf(s.value), 2, 0, Math.PI * 2);
          ctx.fill();
        }
      }
    }
    async function loadCharts() {
      const container = document.getElementById("charts");
      if (!STATS_CONFIG.metric || STATS_CONFIG.characters.length === 0) {
        container.innerHTML = '<p class="muted">Нет данных для графика</p>';
        return;
      }
      const characters = STATS_CONFIG.character ? [STATS_CONFIG.character] : STATS_CONFIG.characters;
      for (const character of characters) {
        const box = document.createElement("div");
        box.className = "chart-box";
        const title = document.createElement("h3");
        title.textContent = character;
        const canvas = document.createElement("canvas");
        box.append(title, canvas);
        container.append(box);
        const params = new URLSearchParams({ metric: STATS_CONFIG.metric, character, limit: "5000" });
        if (STATS_CONFIG.kind) params.set("kind", STATS_CONFIG.kind);
        if (STATS_CONFIG.fromTs !== null) params.set("from", String(STATS_CONFIG.fromTs));
        if (STATS_CONFIG.toTs !== null) params.set("to", String(STATS_CONFIG.toTs));
        try {
          const response = await fetch("/api/series?" + params.toString(), { credentials: "same-origin" });
          const data = await response.json();
          drawChart(canvas, data.samples || []);
        } catch (err) {
          drawChart(canvas, []);
        }
      }
    }
    loadCharts();
  </script>
</body>
</html>`;
}

const app = express();
app.disable("x-powered-by");

app.use((req, res, next) => {
  const origin = req.header("origin");
  const allowAll = ALLOWED_ORIGINS.includes("*");
  if (origin && (allowAll || ALLOWED_ORIGINS.includes(origin))) {
    res.setHeader(
      "Access-Control-Allow-Origin",
      allowAll && !ALLOWED_ORIGINS.includes(origin) ? "*" : origin,
    );
    res.setHeader("Vary", "Origin");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    res.setHeader("Access-Control-Max-Age", "86400");
  }
  if (req.method === "OPTIONS") {
    res.status(204).end();
    return;
  }
  next();
});

app.use(express.json({ limit: "64kb" }));

app.get("/health", (_req, res) => {
  res.json({ ok: true, uptime_s: Math.round(process.uptime()) });
});

app.post("/api/ingest", authorizeIngest, (req, res) => {
  const parsed = parseBatch(req.body);
  if (typeof parsed === "string") {
    res.status(400).json({ ok: false, error: parsed });
    return;
  }

  const receivedAt = Date.now();
  const result = ingestTx(parsed, receivedAt);
  res.json({ ok: true, ts: receivedAt, ...result });
});

app.get("/api/summary", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  const summary = getSummary(period);
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: {
      character: period.character ?? null,
      scenario: period.scenario ?? null,
      from: period.fromTs ?? null,
      to: period.toTs ?? null,
    },
    ...summary,
  });
});

app.get("/api/sessions", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: {
      character: period.character ?? null,
      scenario: period.scenario ?? null,
      from: period.fromTs ?? null,
      to: period.toTs ?? null,
    },
    sessions: getSessions(period),
  });
});

app.get("/api/series", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  const metric = firstQueryValue(req.query.metric);
  const kind = firstQueryValue(req.query.kind);
  const limitRaw = firstQueryValue(req.query.limit);
  const limit = Math.min(Math.max(Number.parseInt(limitRaw ?? "200", 10) || 200, 1), 5000);

  if (!metric) {
    res.status(400).json({ ok: false, error: "metric query parameter is required" });
    return;
  }
  if (kind && kind !== "counter" && kind !== "gauge") {
    res.status(400).json({ ok: false, error: "kind must be 'counter' or 'gauge'" });
    return;
  }

  const query = buildWhere(period, { metric, kind });
  const rows = db
    .prepare(
      `SELECT id, character, scenario, session_id AS sessionId, metric, kind, value, ts
       FROM samples
       WHERE ${query.where}
       ORDER BY ts DESC, id DESC
       LIMIT ?`,
    )
    .all(...query.params, limit) as Array<{
    id: number;
    character: string;
    scenario: string;
    sessionId: string | null;
    metric: string;
    kind: string;
    value: number;
    ts: number;
  }>;

  rows.reverse();
  res.json({ ok: true, samples: rows });
});

app.get("/", authorizeView, (req, res) => {
  const todayUtc = Date.parse(`${new Date().toISOString().slice(0, 10)}T00:00:00.000Z`);
  const fromMs = parseDateInput(req.query.from) ?? todayUtc - 6 * 24 * 60 * 60 * 1000;
  const toMsStart = parseDateInput(req.query.to) ?? todayUtc;
  const toMs = toMsStart + 24 * 60 * 60 * 1000;
  const period: PeriodFilter = {
    fromTs: fromMs,
    toTs: toMs,
    character: firstQueryValue(req.query.character),
  };
  const metric = firstQueryValue(req.query.metric) ?? "gold";
  const fromDate = dateInputValue(fromMs);
  const toDate = dateInputValue(toMsStart);
  res.type("html").send(renderDashboardPage(period, fromDate, toDate, metric));
});

app.use((_req, res) => {
  res.status(404).json({ ok: false, error: "not found" });
});

app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
  if (err instanceof SyntaxError && "status" in err && (err as { status?: number }).status === 400) {
    res.status(400).json({ ok: false, error: "invalid JSON body" });
    return;
  }
  if (err instanceof Error && "type" in err && (err as { type?: string }).type === "entity.too.large") {
    res.status(413).json({ ok: false, error: "payload too large" });
    return;
  }
  console.error("Unhandled error:", err);
  res.status(500).json({ ok: false, error: "internal error" });
});

function cleanupOldSamples(): void {
  if (!Number.isFinite(RETENTION_DAYS) || RETENTION_DAYS <= 0) return;
  const cutoff = Date.now() - RETENTION_DAYS * 24 * 60 * 60 * 1000;
  const samples = db.prepare("DELETE FROM samples WHERE ts < ?").run(cutoff);
  db.prepare("DELETE FROM batches WHERE received_at < ?").run(cutoff);
  if (samples.changes > 0) {
    console.log(`[retention] removed ${samples.changes} samples older than ${RETENTION_DAYS}d`);
  }
}

cleanupOldSamples();
const cleanupTimer = setInterval(cleanupOldSamples, 6 * 60 * 60 * 1000);
cleanupTimer.unref();

const server = app.listen(PORT, "0.0.0.0", () => {
  console.log(`adventure-land-stats listening on :${PORT} (db: ${DB_PATH})`);
});

function shutdown(signal: string): void {
  console.log(`${signal} received, shutting down...`);
  server.close(() => {
    db.close();
    process.exit(0);
  });
  setTimeout(() => process.exit(1), 5000).unref();
}

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

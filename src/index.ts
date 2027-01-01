import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
import express, { type NextFunction, type Request, type Response } from "express";
import { computeCredibleSide, splitPriceClusters } from "./market_credible.js";

const envFile = path.resolve(process.cwd(), ".env");
if (fs.existsSync(envFile)) {
  process.loadEnvFile(envFile);
}

const PORT = Number.parseInt(process.env.PORT ?? "3000", 10);
const DB_PATH = process.env.DB_PATH?.trim() || path.resolve("data/stats.db");
const STATS_TOKEN = process.env.STATS_TOKEN?.trim() ?? "";
const PRICING_TOKEN = process.env.PRICING_TOKEN?.trim() ?? "";
const DASHBOARD_USER = process.env.DASHBOARD_USER?.trim() ?? "";
const DASHBOARD_PASSWORD = process.env.DASHBOARD_PASSWORD?.trim() ?? "";
const ALLOWED_ORIGINS = (
  process.env.STATS_ALLOWED_ORIGINS ?? "https://adventure.land,http://adventure.land"
)
  .split(",")
  .map((value) => value.trim())
  .filter(Boolean);
const RETENTION_DAYS = Number.parseInt(process.env.STATS_RETENTION_DAYS ?? "90", 10);
const INVENTORY_RETENTION_DAYS_RAW = Number.parseInt(
  process.env.STATS_INVENTORY_RETENTION_DAYS ?? "3",
  10,
);
const INVENTORY_RETENTION_DAYS =
  Number.isFinite(INVENTORY_RETENTION_DAYS_RAW) && INVENTORY_RETENTION_DAYS_RAW >= 0
    ? INVENTORY_RETENTION_DAYS_RAW
    : 3;
const MAX_INVENTORY_HOURS = 720;
const INVENTORY_RETENTION_HOURS =
  Number.isFinite(INVENTORY_RETENTION_DAYS) && INVENTORY_RETENTION_DAYS > 0
    ? Math.min(MAX_INVENTORY_HOURS, Math.max(1, INVENTORY_RETENTION_DAYS * 24))
    : 168;
const INVENTORY_RETENTION_LABEL =
  Number.isFinite(INVENTORY_RETENTION_DAYS) && INVENTORY_RETENTION_DAYS > 0
    ? `${INVENTORY_RETENTION_DAYS} дн.`
    : "без очистки";
const AUDIT_RELAY_TTL_MS = 10 * 60 * 1000;
const AUDIT_RELAY_MAX_ENTRIES = 20;
const AUDIT_RELAY_MAX_BYTES = 60000;
const AUDIT_RELAY_MAX_NONCES = 100;
const MARKET_RETENTION_DAYS_RAW = Number.parseInt(
  process.env.STATS_MARKET_RETENTION_DAYS ?? "30",
  10,
);
const MARKET_RETENTION_DAYS =
  Number.isFinite(MARKET_RETENTION_DAYS_RAW) && MARKET_RETENTION_DAYS_RAW > 0
    ? MARKET_RETENTION_DAYS_RAW
    : 30;
const auditRelay = new Map<string, { ts: number; data: unknown }>();
const auditRelayNonces = new Map<string, { ts: number; token: string }>();
function utf8ByteLength(value: string): number {
  return Buffer.byteLength(value, "utf8");
}
function pruneAuditRelayNonces(now = Date.now()): void {
  for (const [id, entry] of auditRelayNonces) {
    if (now - entry.ts > AUDIT_RELAY_TTL_MS) auditRelayNonces.delete(id);
  }
  while (auditRelayNonces.size > AUDIT_RELAY_MAX_NONCES) {
    const oldest = Array.from(auditRelayNonces.entries()).sort(
      (a, b) => a[1].ts - b[1].ts,
    )[0];
    if (!oldest) break;
    auditRelayNonces.delete(oldest[0]);
  }
}

function pruneAuditRelay(now = Date.now()): void {
  for (const [id, entry] of auditRelay) {
    if (now - entry.ts > AUDIT_RELAY_TTL_MS) auditRelay.delete(id);
  }
  while (auditRelay.size > AUDIT_RELAY_MAX_ENTRIES) {
    const oldest = Array.from(auditRelay.entries()).sort((a, b) => a[1].ts - b[1].ts)[0];
    if (!oldest) break;
    auditRelay.delete(oldest[0]);
  }
}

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

  CREATE TABLE IF NOT EXISTS session_meta (
    character TEXT NOT NULL,
    scenario TEXT NOT NULL,
    session_id TEXT NOT NULL,
    role TEXT,
    ctype TEXT,
    spot TEXT,
    comp TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (character, scenario, session_id)
  );
  CREATE INDEX IF NOT EXISTS idx_session_meta_spot ON session_meta (spot);
  CREATE INDEX IF NOT EXISTS idx_session_meta_comp ON session_meta (comp);

  CREATE TABLE IF NOT EXISTS anomalies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    character TEXT NOT NULL,
    session_id TEXT,
    code TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('info', 'warn', 'critical')),
    message TEXT NOT NULL,
    value REAL,
    threshold REAL,
    first_seen_at INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    resolved_at INTEGER
  );
  CREATE INDEX IF NOT EXISTS idx_anomalies_character_resolved
    ON anomalies (character, resolved_at);
  CREATE INDEX IF NOT EXISTS idx_anomalies_last_seen
    ON anomalies (last_seen_at);

  CREATE TABLE IF NOT EXISTS diag_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    character TEXT NOT NULL,
    session_id TEXT,
    type TEXT NOT NULL,
    detail TEXT,
    data_json TEXT
  );
  CREATE INDEX IF NOT EXISTS idx_diag_events_ts ON diag_events (ts);
  CREATE INDEX IF NOT EXISTS idx_diag_events_character_ts
    ON diag_events (character, ts);

  CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    character TEXT NOT NULL,
    session_id TEXT,
    kind TEXT NOT NULL,
    item TEXT NOT NULL,
    level INTEGER NOT NULL DEFAULT 0,
    qty INTEGER NOT NULL DEFAULT 1,
    unit_price REAL NOT NULL,
    total_price REAL NOT NULL,
    item_value REAL NOT NULL,
    cost_basis REAL,
    realized_pnl REAL,
    estimated_xp REAL NOT NULL,
    partner TEXT
  );
  CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades (ts);
  CREATE INDEX IF NOT EXISTS idx_trades_character_ts
    ON trades (character, ts);

  CREATE TABLE IF NOT EXISTS inventory_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    character TEXT NOT NULL,
    scenario TEXT,
    session_id TEXT,
    data_json TEXT NOT NULL
  );
  CREATE INDEX IF NOT EXISTS idx_inventory_snapshots_ts
    ON inventory_snapshots (ts);
  CREATE INDEX IF NOT EXISTS idx_inventory_snapshots_character_ts
    ON inventory_snapshots (character, ts);

  CREATE TABLE IF NOT EXISTS inventory_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    character TEXT NOT NULL,
    session_id TEXT,
    scope TEXT NOT NULL,
    change TEXT NOT NULL,
    item TEXT NOT NULL,
    qty REAL NOT NULL,
    source TEXT,
    reason TEXT
  );
  CREATE INDEX IF NOT EXISTS idx_inventory_events_ts
    ON inventory_events (ts);
  CREATE INDEX IF NOT EXISTS idx_inventory_events_character_ts
    ON inventory_events (character, ts);
`);

db.exec(`
  CREATE TABLE IF NOT EXISTS market_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    server TEXT NOT NULL,
    map TEXT,
    item TEXT NOT NULL,
    level INTEGER NOT NULL DEFAULT 0,
    stat TEXT NOT NULL DEFAULT '',
    side TEXT NOT NULL CHECK (side IN ('bid', 'ask', 'sale')),
    price REAL NOT NULL,
    qty REAL NOT NULL DEFAULT 1,
    seller TEXT,
    slot TEXT,
    rid TEXT,
    observer TEXT
  );
  CREATE INDEX IF NOT EXISTS idx_market_observations_lookup
    ON market_observations (server, item, level, stat, ts);
  CREATE INDEX IF NOT EXISTS idx_market_observations_ts
    ON market_observations (ts);
  CREATE INDEX IF NOT EXISTS idx_market_observations_global_ask
    ON market_observations (side, ts, item, level, stat);

  CREATE TABLE IF NOT EXISTS pricing_rules (
    item TEXT NOT NULL,
    level INTEGER NOT NULL DEFAULT 0,
    stat TEXT NOT NULL DEFAULT '',
    mode TEXT NOT NULL CHECK (mode IN ('auto', 'manual', 'hold')),
    reserve REAL,
    price REAL,
    max_qty INTEGER,
    note TEXT,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (item, level, stat)
  );
`);

const sampleColumns = db.prepare("PRAGMA table_info(samples)").all() as Array<{ name: string }>;
if (!sampleColumns.some((column) => column.name === "session_id")) {
  db.exec("ALTER TABLE samples ADD COLUMN session_id TEXT");
}
db.exec("CREATE INDEX IF NOT EXISTS idx_samples_session ON samples (character, session_id, ts)");

type AnomalySeverity = "info" | "warn" | "critical";

interface IngestAnomaly {
  code: string;
  severity: AnomalySeverity;
  message: string;
  value: number | null;
  threshold: number | null;
}

interface IngestDiagEvent {
  at: number;
  type: string;
  detail: string | null;
  data: Record<string, string | number | boolean> | null;
}

interface IngestTrade {
  ts: number;
  kind: string;
  item: string;
  level: number;
  qty: number;
  unitPrice: number;
  totalPrice: number;
  itemValue: number;
  costBasis: number | null;
  realizedPnl: number | null;
  estimatedXp: number;
  partner: string | null;
}

interface IngestInventoryEvent {
  ts: number;
  scope: string;
  change: string;
  item: string;
  qty: number;
  source: string | null;
  reason: string | null;
}

interface IngestBatch {
  batchId: string;
  sessionId: string | null;
  character: string;
  scenario: string;
  sentAt: number | null;
  counters: Record<string, number>;
  gauges: Record<string, number>;
  tags: Record<string, string>;
  /** null means the field was absent (legacy payload, do not resolve anomalies). */
  anomalies: IngestAnomaly[] | null;
  events: IngestDiagEvent[];
  trades: IngestTrade[];
  inventorySnapshot: string | null;
  inventoryEvents: IngestInventoryEvent[];
}

interface PeriodFilter {
  fromTs?: number;
  toTs?: number;
  character?: string;
  scenario?: string;
  comp?: string;
  spot?: string;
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

function parseTags(value: unknown): Record<string, string> | string {
  if (value === undefined) return Object.create(null) as Record<string, string>;
  if (!isPlainObject(value)) return "tags must be an object";
  const entries = Object.entries(value);
  if (entries.length > 16) return "tags has too many keys (max 16)";
  const result = Object.create(null) as Record<string, string>;
  for (const [rawKey, rawValue] of entries) {
    const key = rawKey.trim();
    if (!/^[a-zA-Z0-9_.:-]{1,32}$/.test(key)) {
      return `tags has invalid key: ${rawKey}`;
    }
    if (typeof rawValue !== "string") {
      return `tags.${key} must be a string`;
    }
    const val = rawValue.trim().slice(0, 80);
    if (val) result[key] = val;
  }
  return result;
}

function parseAnomalies(value: unknown): IngestAnomaly[] | string | null {
  if (value === undefined) return null;
  if (!Array.isArray(value)) return "anomalies must be an array";
  const result: IngestAnomaly[] = [];
  for (const raw of value.slice(0, 50)) {
    if (!isPlainObject(raw)) continue;
    const code = typeof raw.code === "string" ? raw.code.trim().slice(0, 80) : "";
    if (!/^[a-zA-Z0-9_.:-]{1,80}$/.test(code)) continue;
    const severity: AnomalySeverity =
      raw.severity === "info" || raw.severity === "warn" || raw.severity === "critical"
        ? raw.severity
        : "warn";
    const message = typeof raw.message === "string" ? raw.message.slice(0, 300) : "";
    const valueNum =
      typeof raw.value === "number" && Number.isFinite(raw.value) ? raw.value : null;
    const thresholdNum =
      typeof raw.threshold === "number" && Number.isFinite(raw.threshold)
        ? raw.threshold
        : null;
    result.push({ code, severity, message, value: valueNum, threshold: thresholdNum });
  }
  return result;
}

function parseDiagData(value: unknown): Record<string, string | number | boolean> | null {
  if (!isPlainObject(value)) return null;
  const out: Record<string, string | number | boolean> = {};
  let count = 0;
  for (const [key, raw] of Object.entries(value)) {
    if (count >= 20) break;
    if (!/^[a-zA-Z0-9_.:-]{1,40}$/.test(key)) continue;
    if (typeof raw === "string") {
      out[key] = raw.slice(0, 120);
    } else if (typeof raw === "number" && Number.isFinite(raw)) {
      out[key] = raw;
    } else if (typeof raw === "boolean") {
      out[key] = raw;
    } else {
      continue;
    }
    count++;
  }
  return count > 0 ? out : null;
}

function parseDiagEvents(value: unknown, now: number): IngestDiagEvent[] | string {
  if (value === undefined) return [];
  if (!Array.isArray(value)) return "events must be an array";
  const result: IngestDiagEvent[] = [];
  for (const raw of value.slice(0, 60)) {
    if (!isPlainObject(raw)) continue;
    const type = typeof raw.type === "string" ? raw.type.trim() : "";
    if (!/^[a-z][a-z0-9_]{0,39}$/.test(type)) continue;
    const at =
      typeof raw.at === "number" && Number.isFinite(raw.at) ? Math.trunc(raw.at) : now;
    const detail = typeof raw.detail === "string" ? raw.detail.slice(0, 300) : null;
    const data = parseDiagData(raw.data);
    result.push({ at, type, detail, data });
  }
  return result;
}

const TRADE_KINDS = new Set([
  "trade_buy",
  "trade_sell",
  "stand_sale",
  "npc_sell_resale",
  "merrit_parcel",
]);

function parseTrades(value: unknown, now: number): IngestTrade[] | string {
  if (value === undefined) return [];
  if (!Array.isArray(value)) return "trades must be an array";
  const result: IngestTrade[] = [];
  for (const raw of value.slice(0, 50)) {
    if (!isPlainObject(raw)) continue;
    const kind = typeof raw.kind === "string" ? raw.kind.trim() : "";
    if (!TRADE_KINDS.has(kind)) continue;
    const item = typeof raw.item === "string" ? raw.item.trim().slice(0, 80) : "";
    if (!item) continue;
    const rawTs =
      typeof raw.at === "number" && Number.isFinite(raw.at)
        ? raw.at
        : typeof raw.ts === "number" && Number.isFinite(raw.ts)
          ? raw.ts
          : now;
    const ts = Math.max(0, Math.trunc(rawTs));
    const levelRaw = Number(raw.level);
    const level = Number.isFinite(levelRaw)
      ? Math.min(12, Math.max(0, Math.floor(levelRaw)))
      : 0;
    const qtyRaw = Number(raw.qty);
    const qty = Number.isFinite(qtyRaw)
      ? Math.min(9999, Math.max(1, Math.floor(qtyRaw)))
      : 1;
    const num = (v: unknown, fallback = 0): number => {
      const n = Number(v);
      if (!Number.isFinite(n)) return fallback;
      return Math.min(1e12, Math.max(0, n));
    };
    const unitPrice = num(raw.unitPrice);
    const totalPrice =
      raw.totalPrice === undefined ? unitPrice * qty : num(raw.totalPrice, unitPrice * qty);
    const itemValue = num(raw.itemValue);
    const estimatedXp = num(raw.estimatedXp);
    const nullableNum = (v: unknown): number | null => {
      if (v === null || v === undefined) return null;
      const n = Number(v);
      if (!Number.isFinite(n)) return null;
      return Math.min(1e12, Math.max(-1e12, n));
    };
    const partner =
      typeof raw.partner === "string" && raw.partner.trim()
        ? raw.partner.trim().slice(0, 80)
        : null;
    result.push({
      ts,
      kind,
      item,
      level,
      qty,
      unitPrice,
      totalPrice,
      itemValue,
      costBasis: nullableNum(raw.costBasis),
      realizedPnl: nullableNum(raw.realizedPnl),
      estimatedXp,
      partner,
    });
  }
  return result;
}

function parseInventorySnapshot(value: unknown): { json: string | null } | string {
  if (value === undefined || value === null) return { json: null };
  if (!isPlainObject(value)) return "inventorySnapshot must be an object";
  let json: string;
  try {
    json = JSON.stringify(value);
  } catch {
    return "inventorySnapshot is not serializable";
  }
  if (utf8ByteLength(json) > 50000) {
    return "inventorySnapshot is too large (max 50000 bytes)";
  }
  return { json };
}

function parseInventoryEvents(value: unknown, now: number): IngestInventoryEvent[] | string {
  if (value === undefined) return [];
  if (!Array.isArray(value)) return "inventoryEvents must be an array";
  const result: IngestInventoryEvent[] = [];
  for (const raw of value.slice(0, 50)) {
    if (!isPlainObject(raw)) continue;
    const scope = typeof raw.scope === "string" ? raw.scope.trim().slice(0, 40) : "";
    const change = typeof raw.change === "string" ? raw.change.trim().slice(0, 40) : "";
    const item = typeof raw.item === "string" ? raw.item.trim().slice(0, 120) : "";
    if (!scope || !change || !item) continue;
    const rawAt =
      typeof raw.at === "number" && Number.isFinite(raw.at) ? Math.trunc(raw.at) : now;
    const at = Math.max(0, Math.min(now + 60_000, rawAt));
    if (typeof raw.qty !== "number" || !Number.isFinite(raw.qty)) continue;
    const qty = Math.max(-1e9, Math.min(1e9, raw.qty));
    const source =
      typeof raw.source === "string" && raw.source.trim()
        ? raw.source.trim().slice(0, 20)
        : null;
    const reason =
      typeof raw.reason === "string" && raw.reason.trim()
        ? raw.reason.trim().slice(0, 180)
        : null;
    result.push({ ts: at, scope, change, item, qty, source, reason });
  }
  return result;
}

function parseBatch(body: unknown, now = Date.now()): IngestBatch | string {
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

  const tags = parseTags(body.tags);
  if (typeof tags === "string") return tags;

  const sentAt =
    typeof body.sentAt === "number" && Number.isFinite(body.sentAt) ? body.sentAt : null;

  const anomalies = parseAnomalies(body.anomalies);
  if (typeof anomalies === "string") return anomalies;

  const events = parseDiagEvents(body.events, now);
  if (typeof events === "string") return events;

  const trades = parseTrades(body.trades, now);
  if (typeof trades === "string") return trades;

  const invSnapshotParsed = parseInventorySnapshot(body.inventorySnapshot);
  if (typeof invSnapshotParsed === "string") return invSnapshotParsed;
  const inventoryEvents = parseInventoryEvents(body.inventoryEvents, now);
  if (typeof inventoryEvents === "string") return inventoryEvents;

  const hasDiagnostics =
    (anomalies !== null && anomalies.length > 0) ||
    events.length > 0 ||
    trades.length > 0;
  const hasInventory =
    invSnapshotParsed.json !== null || inventoryEvents.length > 0;
  if (
    Object.keys(counters).length === 0 &&
    Object.keys(gauges).length === 0 &&
    !hasDiagnostics &&
    !hasInventory
  ) {
    return "batch contains no metrics";
  }

  return {
    batchId,
    sessionId,
    character,
    scenario,
    sentAt,
    counters,
    gauges,
    tags,
    anomalies,
    events,
    trades,
    inventorySnapshot: invSnapshotParsed.json,
    inventoryEvents,
  };
}

const insertBatch = db.prepare(
  "INSERT OR IGNORE INTO batches (batch_id, received_at) VALUES (?, ?)",
);
const insertSample = db.prepare(
  `INSERT INTO samples (batch_id, character, scenario, session_id, metric, kind, value, ts)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
);
const upsertSessionMeta = db.prepare(
  `INSERT INTO session_meta (character, scenario, session_id, role, ctype, spot, comp, updated_at)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?)
   ON CONFLICT(character, scenario, session_id) DO UPDATE SET
     role = COALESCE(excluded.role, session_meta.role),
     ctype = COALESCE(excluded.ctype, session_meta.ctype),
     spot = COALESCE(excluded.spot, session_meta.spot),
     comp = COALESCE(excluded.comp, session_meta.comp),
     updated_at = excluded.updated_at`,
);
const insertDiagEvent = db.prepare(
  `INSERT INTO diag_events (ts, character, session_id, type, detail, data_json)
   VALUES (?, ?, ?, ?, ?, ?)`,
);
const insertTrade = db.prepare(
  `INSERT INTO trades
     (ts, character, session_id, kind, item, level, qty, unit_price, total_price,
      item_value, cost_basis, realized_pnl, estimated_xp, partner)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
);
const insertInventorySnapshot = db.prepare(
  `INSERT INTO inventory_snapshots (ts, character, scenario, session_id, data_json)
   VALUES (?, ?, ?, ?, ?)`,
);
const insertInventoryEvent = db.prepare(
  `INSERT INTO inventory_events
     (ts, character, session_id, scope, change, item, qty, source, reason)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
);
const selectLatestInventorySnapshot = db.prepare(
  `SELECT ts, scenario, session_id, data_json
   FROM inventory_snapshots
   WHERE character = ?
   ORDER BY ts DESC, id DESC
   LIMIT 1`,
);
const selectActiveAnomaliesForCharacter = db.prepare(
  `SELECT id, code FROM anomalies
   WHERE character = ? AND resolved_at IS NULL
   ORDER BY id DESC`,
);
const insertAnomaly = db.prepare(
  `INSERT INTO anomalies
     (character, session_id, code, severity, message, value, threshold, first_seen_at, last_seen_at)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
);
const touchAnomaly = db.prepare(
  `UPDATE anomalies
   SET session_id = COALESCE(?, session_id),
       severity = ?,
       message = ?,
       value = ?,
       threshold = ?,
       last_seen_at = ?
   WHERE id = ?`,
);
const resolveAnomalyById = db.prepare(
  `UPDATE anomalies SET resolved_at = ? WHERE id = ?`,
);

function syncAnomalies(
  character: string,
  sessionId: string | null,
  anomalies: IngestAnomaly[],
  now: number,
): void {
  const existing = selectActiveAnomaliesForCharacter.all(character) as Array<{
    id: number;
    code: string;
  }>;
  const payloadByCode = new Map<string, IngestAnomaly>();
  for (const anomaly of anomalies) payloadByCode.set(anomaly.code, anomaly);

  const kept = new Map<string, number>();
  for (const row of existing) {
    if (!payloadByCode.has(row.code) || kept.has(row.code)) {
      resolveAnomalyById.run(now, row.id);
    } else {
      kept.set(row.code, row.id);
    }
  }
  for (const [code, anomaly] of payloadByCode) {
    const activeId = kept.get(code);
    if (activeId !== undefined) {
      touchAnomaly.run(
        sessionId,
        anomaly.severity,
        anomaly.message,
        anomaly.value,
        anomaly.threshold,
        now,
        activeId,
      );
    } else {
      insertAnomaly.run(
        character,
        sessionId,
        code,
        anomaly.severity,
        anomaly.message,
        anomaly.value,
        anomaly.threshold,
        now,
        now,
      );
    }
  }
}

let lastDiagPruneAt = 0;
function pruneDiagEvents(now = Date.now(), force = false): void {
  if (!force && now - lastDiagPruneAt < 60_000) return;
  lastDiagPruneAt = now;
  const cutoff = now - 24 * 60 * 60 * 1000;
  db.prepare("DELETE FROM diag_events WHERE ts < ?").run(cutoff);
  db.prepare(
    `DELETE FROM diag_events
     WHERE id IN (
       SELECT id FROM (
         SELECT id, ROW_NUMBER() OVER (PARTITION BY character ORDER BY ts DESC, id DESC) AS rn
         FROM diag_events
       ) WHERE rn > 500
     )`,
  ).run();
}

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
  if (batch.sessionId && Object.keys(batch.tags).length > 0) {
    upsertSessionMeta.run(
      batch.character,
      batch.scenario,
      batch.sessionId,
      batch.tags.role ?? null,
      batch.tags.ctype ?? null,
      batch.tags.spot ?? null,
      batch.tags.comp ?? null,
      receivedAt,
    );
  }
  if (batch.anomalies !== null) {
    syncAnomalies(batch.character, batch.sessionId, batch.anomalies, receivedAt);
  }
  for (const event of batch.events) {
    insertDiagEvent.run(
      event.at,
      batch.character,
      batch.sessionId,
      event.type,
      event.detail,
      event.data ? JSON.stringify(event.data) : null,
    );
  }
  for (const trade of batch.trades) {
    insertTrade.run(
      trade.ts,
      batch.character,
      batch.sessionId,
      trade.kind,
      trade.item,
      trade.level,
      trade.qty,
      trade.unitPrice,
      trade.totalPrice,
      trade.itemValue,
      trade.costBasis,
      trade.realizedPnl,
      trade.estimatedXp,
      trade.partner,
    );
    inserted++;
  }
  if (batch.inventorySnapshot) {
    insertInventorySnapshot.run(
      receivedAt,
      batch.character,
      batch.scenario,
      batch.sessionId,
      batch.inventorySnapshot,
    );
    inserted++;
  }
  for (const event of batch.inventoryEvents) {
    insertInventoryEvent.run(
      event.ts,
      batch.character,
      batch.sessionId,
      event.scope,
      event.change,
      event.item,
      event.qty,
      event.source,
      event.reason,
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

function authorizePricing(req: Request, res: Response, next: NextFunction): void {
  const token = extractBearer(req);
  if (!PRICING_TOKEN) {
    res.status(503).json({ ok: false, error: "PRICING_TOKEN is not configured" });
    return;
  }
  if (!token || !tokensEqual(token, PRICING_TOKEN)) {
    res.status(401).json({ ok: false, error: "unauthorized" });
    return;
  }
  next();
}

function authorizeRelayUpload(req: Request, res: Response, next: NextFunction): void {
  const token = extractBearer(req);
  if (token && tokensEqual(token, STATS_TOKEN)) {
    next();
    return;
  }
  const id =
    isPlainObject(req.body) && typeof req.body.id === "string"
      ? req.body.id.trim()
      : "";
  if (token && id) {
    pruneAuditRelayNonces();
    const session = auditRelayNonces.get(id);
    if (session && tokensEqual(token, session.token)) {
      next();
      return;
    }
  }
  res.status(401).json({ ok: false, error: "unauthorized" });
}

function authorizeView(req: Request, res: Response, next: NextFunction): void {
  const bearer = extractBearer(req);
  if (bearer && tokensEqual(bearer, STATS_TOKEN)) {
    next();
    return;
  }

  if (!DASHBOARD_USER || !DASHBOARD_PASSWORD) {
    res.status(503).json({ ok: false, error: "dashboard is disabled (DASHBOARD_USER/DASHBOARD_PASSWORD not set)" });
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
    comp: firstQueryValue(req.query.comp),
    spot: firstQueryValue(req.query.spot),
  };
}

function buildWhere(period: PeriodFilter, extra?: { kind?: string; metric?: string; alias?: string }): {
  where: string;
  params: unknown[];
} {
  const prefix = extra?.alias ? `${extra.alias}.` : "samples.";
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
  if (period.comp) {
    filters.push(
      `EXISTS (SELECT 1 FROM session_meta sm WHERE sm.character = ${prefix}character AND sm.scenario = ${prefix}scenario AND sm.session_id = ${prefix}session_id AND sm.comp = ?)`,
    );
    params.push(period.comp);
  }
  if (period.spot) {
    filters.push(
      `EXISTS (SELECT 1 FROM session_meta sm WHERE sm.character = ${prefix}character AND sm.scenario = ${prefix}scenario AND sm.session_id = ${prefix}session_id AND sm.spot = ?)`,
    );
    params.push(period.spot);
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

interface PartyCharacterRow {
  character: string;
  role: string | null;
  ctype: string | null;
  spot: string | null;
  comp: string | null;
  xpPerHour: number;
  netGoldPerHour: number;
  grossGoldPerHour: number;
  deaths: number;
  gearScoreStart: number | null;
  gearScoreEnd: number | null;
  gearScoreDelta: number;
  focusMismatchMs: number;
  uptimeS: number;
  lastTs: number;
}

interface PartyTotals {
  fighters: number;
  xpPerHour: number;
  merchantXpPerHour: number;
  grossGoldPerHour: number;
  netGoldPerHour: number;
  potionCostPerHour: number;
  deaths: number;
  deathsPerHour: number;
  gearScoreDelta: number;
  focusUptimePct: number | null;
}

interface PartyResult {
  availableTags: { comps: string[]; spots: string[] };
  totals: PartyTotals;
  characters: PartyCharacterRow[];
}

function getAvailableTags(period: PeriodFilter): { comps: string[]; spots: string[] } {
  const activeWhere = buildWhere({
    fromTs: period.fromTs,
    toTs: period.toTs,
    character: period.character,
    scenario: period.scenario,
  });
  const rows = db
    .prepare(
      `SELECT DISTINCT sm.comp AS comp, sm.spot AS spot
       FROM session_meta sm
       JOIN (
         SELECT DISTINCT character, scenario, session_id
         FROM samples
         WHERE ${activeWhere.where} AND session_id IS NOT NULL
       ) active
         ON active.character = sm.character
        AND active.scenario = sm.scenario
        AND active.session_id = sm.session_id`,
    )
    .all(...activeWhere.params) as Array<{ comp: string | null; spot: string | null }>;
  const comps = new Set<string>();
  const spots = new Set<string>();
  for (const row of rows) {
    if (row.comp && row.comp.trim()) comps.add(row.comp);
    if (row.spot && row.spot.trim()) spots.add(row.spot);
  }
  return {
    comps: Array.from(comps).sort((a, b) => a.localeCompare(b)),
    spots: Array.from(spots).sort((a, b) => a.localeCompare(b)),
  };
}

function getParty(period: PeriodFilter): PartyResult {
  const availableTags = getAvailableTags(period);
  const where = buildWhere(period);

  const spans = db
    .prepare(
      `SELECT character, MIN(ts) AS startTs, MAX(ts) AS endTs, COUNT(*) AS samples
       FROM samples
       WHERE ${where.where}
       GROUP BY character
       ORDER BY character`,
    )
    .all(...where.params) as Array<{
    character: string;
    startTs: number;
    endTs: number;
    samples: number;
  }>;

  if (spans.length === 0) {
    return {
      availableTags,
      totals: {
        fighters: 0,
        xpPerHour: 0,
        merchantXpPerHour: 0,
        grossGoldPerHour: 0,
        netGoldPerHour: 0,
        potionCostPerHour: 0,
        deaths: 0,
        deathsPerHour: 0,
        gearScoreDelta: 0,
        focusUptimePct: null,
      },
      characters: [],
    };
  }

  const gaugeWhere = buildWhere(period, { kind: "gauge" });
  const latestGaugeRows = db
    .prepare(
      `SELECT s.character, s.metric, s.value
       FROM samples s
       JOIN (
         SELECT character, metric, MAX(id) AS id
         FROM samples
         WHERE ${gaugeWhere.where}
         GROUP BY character, metric
       ) latest ON latest.id = s.id`,
    )
    .all(...gaugeWhere.params) as Array<{
    character: string;
    metric: string;
    value: number;
  }>;

  const firstGearWhere = buildWhere(period, { kind: "gauge", metric: "gear_score" });
  const firstGearRows = db
    .prepare(
      `SELECT s.character, s.value
       FROM samples s
       JOIN (
         SELECT character, MIN(id) AS id
         FROM samples
         WHERE ${firstGearWhere.where}
         GROUP BY character
       ) first ON first.id = s.id`,
    )
    .all(...firstGearWhere.params) as Array<{ character: string; value: number }>;

  const deathsWhere = buildWhere(period, { kind: "counter", metric: "deaths" });
  const deathRows = db
    .prepare(
      `SELECT character, SUM(value) AS total
       FROM samples
       WHERE ${deathsWhere.where}
       GROUP BY character`,
    )
    .all(...deathsWhere.params) as Array<{ character: string; total: number }>;

  const focusWhere = buildWhere(period, {
    kind: "counter",
    metric: "focus_mismatch_total_ms",
  });
  const focusRows = db
    .prepare(
      `SELECT character, SUM(value) AS total
       FROM samples
       WHERE ${focusWhere.where}
       GROUP BY character`,
    )
    .all(...focusWhere.params) as Array<{ character: string; total: number }>;

  const uptimeWhere = buildWhere(period, { kind: "gauge", metric: "uptime_s" });
  const uptimeRows = db
    .prepare(
      `SELECT character, COALESCE(session_id, 'legacy') AS sessionId,
              MAX(value) AS maxUptimeS
       FROM samples
       WHERE ${uptimeWhere.where}
       GROUP BY character, COALESCE(session_id, 'legacy')`,
    )
    .all(...uptimeWhere.params) as Array<{
    character: string;
    sessionId: string;
    maxUptimeS: number;
  }>;

  const metaRows = db
    .prepare(
      `SELECT sm.character, sm.role, sm.ctype, sm.spot, sm.comp, sm.updated_at
       FROM session_meta sm
       JOIN (
         SELECT DISTINCT character, scenario, session_id
         FROM samples
         WHERE ${where.where} AND session_id IS NOT NULL
       ) active
         ON active.character = sm.character
        AND active.scenario = sm.scenario
        AND active.session_id = sm.session_id
       ORDER BY sm.updated_at ASC`,
    )
    .all(...where.params) as Array<{
    character: string;
    role: string | null;
    ctype: string | null;
    spot: string | null;
    comp: string | null;
    updated_at: number;
  }>;

  const gaugesByCharacter = new Map<string, Map<string, number>>();
  for (const row of latestGaugeRows) {
    let map = gaugesByCharacter.get(row.character);
    if (!map) {
      map = new Map();
      gaugesByCharacter.set(row.character, map);
    }
    map.set(row.metric, row.value);
  }
  const firstGearByCharacter = new Map<string, number>();
  for (const row of firstGearRows) firstGearByCharacter.set(row.character, row.value);
  const deathsByCharacter = new Map<string, number>();
  for (const row of deathRows) deathsByCharacter.set(row.character, row.total);
  const focusMismatchByCharacter = new Map<string, number>();
  for (const row of focusRows) {
    focusMismatchByCharacter.set(row.character, row.total ?? 0);
  }
  const uptimeByCharacter = new Map<string, number>();
  for (const row of uptimeRows) {
    uptimeByCharacter.set(
      row.character,
      (uptimeByCharacter.get(row.character) ?? 0) + Number(row.maxUptimeS ?? 0),
    );
  }
  const metaByCharacter = new Map<
    string,
    { role: string | null; ctype: string | null; spot: string | null; comp: string | null }
  >();
  for (const row of metaRows) {
    metaByCharacter.set(row.character, {
      role: row.role,
      ctype: row.ctype,
      spot: row.spot,
      comp: row.comp,
    });
  }

  type InternalCharacter = PartyCharacterRow & {
    isMerchant: boolean;
    merchantXpPerHour: number;
    potionCostPerHour: number;
    startTs: number;
    endTs: number;
  };
  const internal: InternalCharacter[] = [];

  for (const span of spans) {
    const gauges = gaugesByCharacter.get(span.character) ?? new Map<string, number>();
    const meta = metaByCharacter.get(span.character);
    const role = meta?.role ?? null;
    const ctype = meta?.ctype ?? null;
    const hasMerchantXp = gauges.has("merchant_xp_per_hour");
    const isMerchant =
      role === "merchant" ||
      ctype === "merchant" ||
      (!gauges.has("xp_per_hour") && hasMerchantXp);
    const merchantXpPerHour = gauges.get("merchant_xp_per_hour") ?? 0;
    const heroXpPerHour = gauges.get("xp_per_hour") ?? 0;
    const gearStart = firstGearByCharacter.get(span.character) ?? null;
    const gearEnd = gauges.has("gear_score") ? (gauges.get("gear_score") as number) : null;
    const gearDelta = gearStart !== null && gearEnd !== null ? gearEnd - gearStart : 0;

    internal.push({
      character: span.character,
      role: role ?? (isMerchant ? "merchant" : null),
      ctype: ctype ?? (isMerchant ? "merchant" : null),
      spot: meta?.spot ?? null,
      comp: meta?.comp ?? null,
      xpPerHour: isMerchant ? merchantXpPerHour : heroXpPerHour,
      netGoldPerHour: gauges.get("net_gold_per_hour") ?? 0,
      grossGoldPerHour: gauges.get("gold_per_hour") ?? 0,
      deaths: deathsByCharacter.get(span.character) ?? 0,
      gearScoreStart: gearStart,
      gearScoreEnd: gearEnd,
      gearScoreDelta: gearDelta,
      focusMismatchMs: focusMismatchByCharacter.get(span.character) ?? 0,
      uptimeS: uptimeByCharacter.get(span.character) ?? 0,
      lastTs: span.endTs,
      isMerchant,
      merchantXpPerHour,
      potionCostPerHour: gauges.get("potion_cost_per_hour") ?? 0,
      startTs: span.startTs,
      endTs: span.endTs,
    });
  }

  const fighterRows = internal.filter((row) => !row.isMerchant);
  const merchantRows = internal.filter((row) => row.isMerchant);
  const sum = (rows: InternalCharacter[], pick: (row: InternalCharacter) => number): number =>
    rows.reduce((total, row) => total + pick(row), 0);

  const partyHours = fighterRows.reduce((maxHours, row) => {
    const spanHours = Math.max(0, (row.endTs - row.startTs) / 3_600_000);
    const uptimeHours = Math.max(0, row.uptimeS / 3600);
    return Math.max(maxHours, spanHours, uptimeHours);
  }, 0);
  const totalDeaths = sum(fighterRows, (row) => row.deaths);
  const totalFocusMismatchMs = sum(fighterRows, (row) => row.focusMismatchMs);
  const totalUptimeMs = sum(fighterRows, (row) => row.uptimeS) * 1000;
  const focusUptimePct =
    totalUptimeMs > 0
      ? Math.min(
          100,
          Math.max(0, 100 * (1 - totalFocusMismatchMs / totalUptimeMs)),
        )
      : null;

  const totals: PartyTotals = {
    fighters: fighterRows.length,
    xpPerHour: sum(fighterRows, (row) => row.xpPerHour),
    merchantXpPerHour: sum(merchantRows, (row) => row.merchantXpPerHour),
    grossGoldPerHour: sum(fighterRows, (row) => row.grossGoldPerHour),
    netGoldPerHour: sum(fighterRows, (row) => row.netGoldPerHour),
    potionCostPerHour: sum(fighterRows, (row) => row.potionCostPerHour),
    deaths: totalDeaths,
    deathsPerHour: totalDeaths / Math.max(partyHours, 1 / 60),
    gearScoreDelta: sum(fighterRows, (row) => row.gearScoreDelta),
    focusUptimePct,
  };

  const characters: PartyCharacterRow[] = internal.map((row) => ({
    character: row.character,
    role: row.role,
    ctype: row.ctype,
    spot: row.spot,
    comp: row.comp,
    xpPerHour: row.xpPerHour,
    netGoldPerHour: row.netGoldPerHour,
    grossGoldPerHour: row.grossGoldPerHour,
    deaths: row.deaths,
    gearScoreStart: row.gearScoreStart,
    gearScoreEnd: row.gearScoreEnd,
    gearScoreDelta: row.gearScoreDelta,
    focusMismatchMs: row.focusMismatchMs,
    uptimeS: row.uptimeS,
    lastTs: row.lastTs,
  }));

  return { availableTags, totals, characters };
}

const STALE_AFTER_MS = 5 * 60_000;
const ACTIVE_FIGHTER_WINDOW_MS = 5 * 60_000;
const DAY_MS = 24 * 60 * 60_000;

interface AnomalyRow {
  id: number;
  character: string;
  session_id: string | null;
  code: string;
  severity: AnomalySeverity;
  message: string;
  value: number | null;
  threshold: number | null;
  first_seen_at: number;
  last_seen_at: number;
  resolved_at: number | null;
}

interface AnomalyView {
  id?: number;
  character: string;
  sessionId?: string | null;
  code: string;
  severity: AnomalySeverity;
  message: string;
  value: number | null;
  threshold: number | null;
  firstSeenAt: number;
  lastSeenAt: number;
  resolvedAt: number | null;
  source: "client" | "server";
}

interface DiagEventView {
  id: number;
  ts: number;
  character: string;
  sessionId: string | null;
  type: string;
  detail: string | null;
  data: Record<string, unknown> | null;
}

interface DiagnosticsReport {
  hours: number;
  active: AnomalyView[];
  recent: AnomalyView[];
  recentEvents: DiagEventView[];
  summary: {
    critical: number;
    warn: number;
    info: number;
    activeCount: number;
    activeFighters: number;
    staleCharacters: number;
  };
}

function mapAnomalyRow(row: AnomalyRow): AnomalyView {
  return {
    id: row.id,
    character: row.character,
    sessionId: row.session_id,
    code: row.code,
    severity: row.severity,
    message: row.message,
    value: row.value,
    threshold: row.threshold,
    firstSeenAt: row.first_seen_at,
    lastSeenAt: row.last_seen_at,
    resolvedAt: row.resolved_at,
    source: "client",
  };
}

function parseEventData(raw: string | null): Record<string, unknown> | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw);
    return isPlainObject(parsed) ? parsed : null;
  } catch {
    return null;
  }
}

function getServerDerivedAnomalies(
  now: number,
  characterFilter?: string,
): { anomalies: AnomalyView[]; activeFighters: number; staleCharacters: number } {
  const since24 = now - DAY_MS;
  const activityRows = db
    .prepare(
      `SELECT character, MAX(ts) AS lastTs
       FROM samples
       WHERE ts >= ?
       GROUP BY character
       ORDER BY character`,
    )
    .all(since24) as Array<{ character: string; lastTs: number }>;
  if (activityRows.length === 0) {
    return { anomalies: [], activeFighters: 0, staleCharacters: 0 };
  }

  const metaRows = db
    .prepare(
      `SELECT sm.character, sm.role, sm.ctype, sm.updated_at
       FROM session_meta sm
       JOIN (
         SELECT character, MAX(updated_at) AS max_updated
         FROM session_meta
         GROUP BY character
       ) latest
         ON latest.character = sm.character AND latest.max_updated = sm.updated_at`,
    )
    .all() as Array<{
    character: string;
    role: string | null;
    ctype: string | null;
    updated_at: number;
  }>;
  const metaByCharacter = new Map<string, { role: string | null; ctype: string | null }>();
  for (const row of metaRows) {
    metaByCharacter.set(row.character, { role: row.role, ctype: row.ctype });
  }

  const gaugeRows = db
    .prepare(
      `SELECT DISTINCT character, metric
       FROM samples
       WHERE ts >= ? AND kind = 'gauge'
         AND metric IN ('xp_per_hour', 'merchant_xp_per_hour')`,
    )
    .all(since24) as Array<{ character: string; metric: string }>;
  const xpChars = new Set<string>();
  const merchantXpChars = new Set<string>();
  for (const row of gaugeRows) {
    if (row.metric === "xp_per_hour") xpChars.add(row.character);
    else merchantXpChars.add(row.character);
  }

  const anomalies: AnomalyView[] = [];
  let activeFighters = 0;
  let staleCharacters = 0;
  const activeCutoff = now - ACTIVE_FIGHTER_WINDOW_MS;
  for (const row of activityRows) {
    const meta = metaByCharacter.get(row.character);
    const isMerchant =
      meta?.role === "merchant" ||
      meta?.ctype === "merchant" ||
      (merchantXpChars.has(row.character) && !xpChars.has(row.character));
    if (row.lastTs >= activeCutoff && !isMerchant) activeFighters++;
    const age = Math.max(0, now - row.lastTs);
    if (age > STALE_AFTER_MS) {
      staleCharacters++;
      anomalies.push({
        character: row.character,
        code: "stale_character",
        severity: "warn",
        message: `Нет данных от ${row.character} ${Math.round(age / 60_000)} мин`,
        value: age,
        threshold: STALE_AFTER_MS,
        firstSeenAt: row.lastTs,
        lastSeenAt: row.lastTs,
        resolvedAt: null,
        source: "server",
      });
    }
  }
  if (activeFighters < 3) {
    anomalies.push({
      character: "*",
      code: "active_fighters_low",
      severity: "warn",
      message: `Активных бойцов: ${activeFighters} (ожидается 3)`,
      value: activeFighters,
      threshold: 3,
      firstSeenAt: now,
      lastSeenAt: now,
      resolvedAt: null,
      source: "server",
    });
  }
  return {
    anomalies: characterFilter
      ? anomalies.filter((a) => a.character === characterFilter)
      : anomalies,
    activeFighters,
    staleCharacters,
  };
}

function getDiagnosticsReport(options: {
  hours: number;
  character?: string;
  type?: string;
  active?: boolean | null;
  now?: number;
}): DiagnosticsReport {
  const now = options.now ?? Date.now();
  const hours = Math.min(168, Math.max(1, Math.floor(options.hours)));
  const cutoff = now - hours * 60 * 60 * 1000;
  const character = options.character;
  const activeFilter = options.active ?? null;

  const activeFilters: string[] = ["resolved_at IS NULL"];
  const activeParams: unknown[] = [];
  if (character) {
    activeFilters.push("character = ?");
    activeParams.push(character);
  }
  const clientActiveRows = db
    .prepare(
      `SELECT id, character, session_id, code, severity, message, value, threshold,
              first_seen_at, last_seen_at, resolved_at
       FROM anomalies
       WHERE ${activeFilters.join(" AND ")}
       ORDER BY last_seen_at DESC, id DESC`,
    )
    .all(...activeParams) as AnomalyRow[];

  const recentFilters: string[] = ["resolved_at IS NOT NULL", "resolved_at >= ?"];
  const recentParams: unknown[] = [cutoff];
  if (character) {
    recentFilters.push("character = ?");
    recentParams.push(character);
  }
  const recentRows = db
    .prepare(
      `SELECT id, character, session_id, code, severity, message, value, threshold,
              first_seen_at, last_seen_at, resolved_at
       FROM anomalies
       WHERE ${recentFilters.join(" AND ")}
       ORDER BY resolved_at DESC, id DESC
       LIMIT 100`,
    )
    .all(...recentParams) as AnomalyRow[];

  const eventFilters: string[] = ["ts >= ?"];
  const eventParams: unknown[] = [cutoff];
  if (character) {
    eventFilters.push("character = ?");
    eventParams.push(character);
  }
  if (options.type) {
    eventFilters.push("type = ?");
    eventParams.push(options.type);
  }
  const eventRows = db
    .prepare(
      `SELECT id, ts, character, session_id, type, detail, data_json
       FROM diag_events
       WHERE ${eventFilters.join(" AND ")}
       ORDER BY ts DESC, id DESC
       LIMIT 50`,
    )
    .all(...eventParams) as Array<{
    id: number;
    ts: number;
    character: string;
    session_id: string | null;
    type: string;
    detail: string | null;
    data_json: string | null;
  }>;

  const serverDerived = getServerDerivedAnomalies(now, character);
  const active: AnomalyView[] =
    activeFilter === false
      ? []
      : [...clientActiveRows.map(mapAnomalyRow), ...serverDerived.anomalies];
  active.sort((a, b) => b.lastSeenAt - a.lastSeenAt);
  const recent = activeFilter === true ? [] : recentRows.map(mapAnomalyRow);
  const recentEvents: DiagEventView[] = eventRows.map((row) => ({
    id: row.id,
    ts: row.ts,
    character: row.character,
    sessionId: row.session_id,
    type: row.type,
    detail: row.detail,
    data: parseEventData(row.data_json),
  }));

  let critical = 0;
  let warn = 0;
  let info = 0;
  for (const anomaly of active) {
    if (anomaly.severity === "critical") critical++;
    else if (anomaly.severity === "warn") warn++;
    else info++;
  }
  return {
    hours,
    active,
    recent,
    recentEvents,
    summary: {
      critical,
      warn,
      info,
      activeCount: active.length,
      activeFighters: serverDerived.activeFighters,
      staleCharacters: serverDerived.staleCharacters,
    },
  };
}

interface TradeView {
  id: number;
  ts: number;
  character: string;
  sessionId: string | null;
  kind: string;
  item: string;
  level: number;
  qty: number;
  unitPrice: number;
  totalPrice: number;
  itemValue: number;
  costBasis: number | null;
  realizedPnl: number | null;
  estimatedXp: number;
  partner: string | null;
}

interface TradesSummary {
  count: number;
  buyCount: number;
  sellCount: number;
  volume: number;
  buySpend: number;
  sellRevenue: number;
  realizedPnl: number;
  estimatedXp: number;
  xpPer1kLoss: number;
}

interface TradesReport {
  hours: number;
  summary: TradesSummary;
  trades: TradeView[];
}

function getTradesReport(options: {
  hours: number;
  character?: string;
  kind?: string;
  now?: number;
}): TradesReport {
  const now = options.now ?? Date.now();
  const hours = Math.min(168, Math.max(1, Math.floor(options.hours)));
  const cutoff = now - hours * 60 * 60 * 1000;
  const filters: string[] = ["ts >= ?"];
  const params: unknown[] = [cutoff];
  if (options.character) {
    filters.push("character = ?");
    params.push(options.character);
  }
  if (options.kind) {
    filters.push("kind = ?");
    params.push(options.kind);
  }
  const where = filters.join(" AND ");
  const agg = db
    .prepare(
      `SELECT
         COUNT(*) AS count,
         COALESCE(SUM(CASE WHEN kind = 'trade_buy' THEN 1 ELSE 0 END), 0) AS buyCount,
         COALESCE(SUM(CASE WHEN kind IN ('trade_sell', 'stand_sale', 'npc_sell_resale') THEN 1 ELSE 0 END), 0) AS sellCount,
         COALESCE(SUM(total_price), 0) AS volume,
         COALESCE(SUM(CASE WHEN kind = 'trade_buy' THEN total_price ELSE 0 END), 0) AS buySpend,
         COALESCE(SUM(CASE WHEN kind IN ('trade_sell', 'stand_sale', 'npc_sell_resale') THEN total_price ELSE 0 END), 0) AS sellRevenue,
         COALESCE(SUM(COALESCE(realized_pnl, 0)), 0) AS realizedPnl,
         COALESCE(SUM(estimated_xp), 0) AS estimatedXp,
         COALESCE(SUM(CASE WHEN kind = 'trade_buy' THEN MAX(0, total_price - item_value * qty) ELSE 0 END), 0) AS netLoss
       FROM trades
       WHERE ${where}`,
    )
    .get(...params) as {
    count: number;
    buyCount: number;
    sellCount: number;
    volume: number;
    buySpend: number;
    sellRevenue: number;
    realizedPnl: number;
    estimatedXp: number;
    netLoss: number;
  };
  const netLoss = Number(agg.netLoss ?? 0);
  const estimatedXp = Number(agg.estimatedXp ?? 0);
  const xpPer1kLoss =
    netLoss > 0 ? Math.round((estimatedXp / netLoss) * 1000 * 100) / 100 : 0;

  const rows = db
    .prepare(
      `SELECT id, ts, character, session_id, kind, item, level, qty, unit_price,
              total_price, item_value, cost_basis, realized_pnl, estimated_xp, partner
       FROM trades
       WHERE ${where}
       ORDER BY ts DESC, id DESC
       LIMIT 100`,
    )
    .all(...params) as Array<{
    id: number;
    ts: number;
    character: string;
    session_id: string | null;
    kind: string;
    item: string;
    level: number;
    qty: number;
    unit_price: number;
    total_price: number;
    item_value: number;
    cost_basis: number | null;
    realized_pnl: number | null;
    estimated_xp: number;
    partner: string | null;
  }>;

  return {
    hours,
    summary: {
      count: Number(agg.count ?? 0),
      buyCount: Number(agg.buyCount ?? 0),
      sellCount: Number(agg.sellCount ?? 0),
      volume: Number(agg.volume ?? 0),
      buySpend: Number(agg.buySpend ?? 0),
      sellRevenue: Number(agg.sellRevenue ?? 0),
      realizedPnl: Number(agg.realizedPnl ?? 0),
      estimatedXp,
      xpPer1kLoss,
    },
    trades: rows.map((row) => ({
      id: row.id,
      ts: row.ts,
      character: row.character,
      sessionId: row.session_id,
      kind: row.kind,
      item: row.item,
      level: row.level,
      qty: row.qty,
      unitPrice: row.unit_price,
      totalPrice: row.total_price,
      itemValue: row.item_value,
      costBasis: row.cost_basis,
      realizedPnl: row.realized_pnl,
      estimatedXp: row.estimated_xp,
      partner: row.partner,
    })),
  };
}

interface InventoryEventView {
  id: number;
  ts: number;
  character: string;
  sessionId: string | null;
  scope: string;
  change: string;
  item: string;
  qty: number;
  source: string | null;
  reason: string | null;
}

interface InventoryReport {
  hours: number;
  snapshot: {
    ts: number;
    character: string;
    scenario: string | null;
    sessionId: string | null;
    data: Record<string, unknown> | null;
  } | null;
  events: InventoryEventView[];
  snapshotCount: number;
}

function getInventoryReport(options: {
  hours: number;
  character?: string;
  limit?: number;
  now?: number;
}): InventoryReport {
  const now = options.now ?? Date.now();
  const hours = Math.min(MAX_INVENTORY_HOURS, Math.max(1, Math.floor(options.hours)));
  const cutoff = now - hours * 60 * 60 * 1000;
  const limit = Math.min(500, Math.max(1, Math.floor(options.limit ?? 200)));
  const filters: string[] = ["ts >= ?"];
  const params: unknown[] = [cutoff];
  if (options.character) {
    filters.push("character = ?");
    params.push(options.character);
  }
  const where = filters.join(" AND ");
  const snapRow = db
    .prepare(
      `SELECT id, ts, character, scenario, session_id, data_json
       FROM inventory_snapshots
       WHERE ${where}
       ORDER BY ts DESC, id DESC
       LIMIT 1`,
    )
    .get(...params) as
    | {
        id: number;
        ts: number;
        character: string;
        scenario: string | null;
        session_id: string | null;
        data_json: string;
      }
    | undefined;
  let snapshotData: Record<string, unknown> | null = null;
  if (snapRow) {
    try {
      const parsed = JSON.parse(snapRow.data_json);
      snapshotData = isPlainObject(parsed) ? parsed : null;
    } catch {
      snapshotData = null;
    }
  }
  const countRow = db
    .prepare(`SELECT COUNT(*) AS count FROM inventory_snapshots WHERE ${where}`)
    .get(...params) as { count: number };
  const eventRows = db
    .prepare(
      `SELECT id, ts, character, session_id, scope, change, item, qty, source, reason
       FROM inventory_events
       WHERE ${where}
       ORDER BY ts DESC, id DESC
       LIMIT ?`,
    )
    .all(...params, limit) as Array<{
    id: number;
    ts: number;
    character: string;
    session_id: string | null;
    scope: string;
    change: string;
    item: string;
    qty: number;
    source: string | null;
    reason: string | null;
  }>;
  return {
    hours,
    snapshot: snapRow
      ? {
          ts: snapRow.ts,
          character: snapRow.character,
          scenario: snapRow.scenario,
          sessionId: snapRow.session_id,
          data: snapshotData,
        }
      : null,
    events: eventRows.map((row) => ({
      id: row.id,
      ts: row.ts,
      character: row.character,
      sessionId: row.session_id,
      scope: row.scope,
      change: row.change,
      item: row.item,
      qty: row.qty,
      source: row.source,
      reason: row.reason,
    })),
    snapshotCount: Number(countRow?.count ?? 0),
  };
}

function renderTradesCard(report: TradesReport): string {
  return `<section class="card trades-card" id="trades-card">
    <h2>Торговля и PnL <span class="muted small">за ${report.hours}ч</span></h2>
    <div id="trades-card-body">${renderTradesBody(report)}</div>
    <p class="muted small">Обновляется каждые 30 с</p>
  </section>`;
}

function renderTradesBody(report: TradesReport): string {
  const s = report.summary;
  const kpi = (label: string, value: string, cls = ""): string =>
    `<div class="kpi"><div class="label">${escapeHtml(label)}</div><div class="value ${cls}">${escapeHtml(value)}</div></div>`;
  const signed = (v: number): string => `${v >= 0 ? "+" : ""}${formatNumber(v)}`;
  const pnlClass = s.realizedPnl >= 0 ? "pnl-pos" : "pnl-neg";
  const kpis = [
    kpi("Сделок", formatNumber(s.count)),
    kpi("Buy / Sell", `${formatNumber(s.buyCount)} / ${formatNumber(s.sellCount)}`),
    kpi("Volume", formatNumber(s.volume)),
    kpi("Buy Spend", formatNumber(s.buySpend)),
    kpi("Sell Revenue", formatNumber(s.sellRevenue)),
    kpi("Realized PnL", signed(s.realizedPnl), pnlClass),
    kpi("Estimated XP", formatNumber(s.estimatedXp)),
    kpi("XP / 1k Loss", formatNumber(s.xpPer1kLoss)),
  ].join("");
  const rows = report.trades
    .slice(0, 30)
    .map((t) => {
      const realized =
        t.realizedPnl === null
          ? "—"
          : signed(t.realizedPnl);
      const cls =
        t.realizedPnl !== null && t.realizedPnl < 0
          ? "num pnl-neg"
          : t.realizedPnl !== null && t.realizedPnl > 0
            ? "num pnl-pos"
            : "num";
      return `<tr>
        <td class="mono">${formatUtc(t.ts)}</td>
        <td>${escapeHtml(t.character)}</td>
        <td class="mono">${escapeHtml(t.kind)}</td>
        <td>${escapeHtml(t.item)}${t.level ? `+${t.level}` : ""}</td>
        <td class="num">${formatNumber(t.qty)}</td>
        <td class="num">${formatNumber(t.unitPrice)}</td>
        <td class="num">${formatNumber(t.totalPrice)}</td>
        <td class="${cls}">${realized}</td>
        <td class="num">${formatNumber(t.estimatedXp)}</td>
        <td>${escapeHtml(t.partner ?? "")}</td>
      </tr>`;
    })
    .join("");
  const table = rows
    ? `<div class="table-wrap trades-scroll"><table>
        <thead><tr>
          <th>Время (UTC)</th><th>Персонаж</th><th>Тип</th><th>Предмет</th>
          <th class="num">Кол-во</th><th class="num">Цена</th><th class="num">Сумма</th>
          <th class="num">PnL</th><th class="num">Est. XP</th><th>Партнёр</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table></div>`
    : `<p class="muted">Сделок за период нет</p>`;
  return `${kpis}${table}<p class="muted small">XP / 1k Loss = estimated XP на 1000g переплаты над item_value по trade_buy.</p>`;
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

function formatSigned(value: number): string {
  return `${value >= 0 ? "+" : ""}${formatNumber(value)}`;
}

function renderSelectOptions(values: string[], selected?: string): string {
  const list = [...values];
  if (selected && !list.includes(selected)) list.push(selected);
  list.sort((a, b) => a.localeCompare(b));
  return list
    .map(
      (value) =>
        `<option value="${escapeHtml(value)}"${value === selected ? " selected" : ""}>${escapeHtml(value)}</option>`,
    )
    .join("");
}

function renderPartyCard(party: PartyResult): string {
  const totals = party.totals;
  const hasGearData = party.characters.some(
    (row) => row.gearScoreStart !== null || row.gearScoreEnd !== null,
  );
  const gearDeltaText = hasGearData ? formatSigned(totals.gearScoreDelta) : "—";
  const focusText =
    totals.focusUptimePct === null ? "—" : `${formatNumber(totals.focusUptimePct)}%`;
  const kpi = (label: string, value: string): string =>
    `<div class="kpi"><div class="label">${escapeHtml(label)}</div><div class="value">${escapeHtml(value)}</div></div>`;

  const rows = party.characters
    .map((row) => {
      const gearDelta =
        row.gearScoreStart !== null && row.gearScoreEnd !== null
          ? formatSigned(row.gearScoreDelta)
          : "—";
      const cellOrDash = (value: string | null): string =>
        value === null || value === "" ? "—" : escapeHtml(value);
      return `<tr>
        <td>${escapeHtml(row.character)}</td>
        <td>${cellOrDash(row.role)}</td>
        <td>${cellOrDash(row.ctype)}</td>
        <td class="mono">${cellOrDash(row.spot)}</td>
        <td class="mono">${cellOrDash(row.comp)}</td>
        <td class="num">${formatNumber(row.xpPerHour)}</td>
        <td class="num">${formatNumber(row.netGoldPerHour)}</td>
        <td class="num">${gearDelta}</td>
        <td class="num">${formatNumber(row.deaths)}</td>
      </tr>`;
    })
    .join("");

  const table =
    party.characters.length > 0
      ? `<div class="table-wrap"><table class="party-table">
          <thead><tr>
            <th>Персонаж</th><th>Роль</th><th>Класс</th><th>Спот</th><th>Состав</th>
            <th class="num">XP/h</th><th class="num">Net g/h</th><th class="num">Δ GS</th><th class="num">Смерти</th>
          </tr></thead>
          <tbody>${rows}</tbody>
        </table></div>`
      : `<p class="muted">Нет данных за выбранный период</p>`;

  return `<section class="card party-card">
    <h2>Пати / Эффективность <span class="muted small">бойцов: ${totals.fighters}</span></h2>
    <div class="kpi-grid">
      ${kpi("Total Party XP/h", formatNumber(totals.xpPerHour))}
      ${kpi("Total Net Gold/h", formatNumber(totals.netGoldPerHour))}
      ${kpi("Gross Gold/h", formatNumber(totals.grossGoldPerHour))}
      ${kpi("Potion Cost/h", formatNumber(totals.potionCostPerHour))}
      ${kpi("Merchant XP/h", formatNumber(totals.merchantXpPerHour))}
      ${kpi("Δ Gear Score", gearDeltaText)}
      ${kpi("Deaths", formatNumber(totals.deaths))}
      ${kpi("Deaths/h", formatNumber(totals.deathsPerHour))}
      ${kpi("Focus Uptime %", focusText)}
    </div>
    ${table}
  </section>`;
}

function renderDiagnosticsCard(diag: DiagnosticsReport): string {
  const summary = diag.summary;
  const problems = summary.critical + summary.warn;
  const badgeClass =
    problems === 0 ? "badge-ok" : summary.critical > 0 ? "badge-critical" : "badge-warn";
  const badgeText = problems === 0 ? "OK" : String(problems);
  const activeRows = diag.active
    .map(
      (a) => `<div class="diag-row">
        <span class="sev sev-${escapeHtml(a.severity)}">${escapeHtml(a.severity)}</span>
        <span class="diag-char">${escapeHtml(a.character)}</span>
        <span class="mono">${escapeHtml(a.code)}</span>
        <span class="diag-msg">${escapeHtml(a.message)}</span>
        <span class="muted mono">${formatUtc(a.lastSeenAt)}</span>
      </div>`,
    )
    .join("");
  const eventRows = diag.recentEvents
    .slice(0, 30)
    .map(
      (e) => `<tr>
        <td class="mono">${formatUtc(e.ts)}</td>
        <td>${escapeHtml(e.character)}</td>
        <td class="mono">${escapeHtml(e.type)}</td>
        <td>${escapeHtml(e.detail ?? "")}</td>
      </tr>`,
    )
    .join("");
  return `<section class="card diag-card" id="diagnostics-card">
    <h2>Диагностика и аномалии
      <span id="diag-badge" class="badge ${badgeClass}">${badgeText}</span>
      <span class="muted small" id="diag-summary">бойцов: ${summary.activeFighters} · устаревших: ${summary.staleCharacters} · всего: ${summary.activeCount}</span>
    </h2>
    <div id="diag-active" class="diag-list">${activeRows || '<p class="muted">Активных аномалий нет</p>'}</div>
    <details class="diag-details">
      <summary>Последние события (<span id="diag-events-count">${diag.recentEvents.length}</span>)</summary>
      <div class="diag-events" id="diag-events">
        ${eventRows ? `<table><thead><tr><th>Время (UTC)</th><th>Персонаж</th><th>Тип</th><th>Детали</th></tr></thead><tbody>${eventRows}</tbody></table>` : '<p class="muted">Нет событий за выбранный период</p>'}
      </div>
    </details>
    <p class="muted small">Обновляется каждые 30 с (Cave readiness — только информация, автовход отключён).</p>
  </section>`;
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
  const party = getParty(period);
  const diagnostics = getDiagnosticsReport({
    hours: 1,
    character: period.character ?? undefined,
  });
  const tradesReport = getTradesReport({
    hours: 24,
    character: period.character ?? undefined,
  });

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
  const compOptions = renderSelectOptions(party.availableTags.comps, period.comp);
  const spotOptions = renderSelectOptions(party.availableTags.spots, period.spot);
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
    comp: period.comp ?? null,
    spot: period.spot ?? null,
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
    .kpi-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(150px, 1fr)); gap:10px; margin-bottom:14px; }
    .kpi { background:#0d1017; border:1px solid var(--border); border-radius:8px; padding:10px 12px; }
    .kpi .label { color:var(--muted); font-size:11px; text-transform:uppercase; letter-spacing:.04em; }
    .kpi .value { font-size:18px; font-weight:650; margin-top:2px; font-variant-numeric:tabular-nums; }
    .party-card h2 .small { margin-left:8px; }
    .party-table td { font-size:12px; }
    .badge { display:inline-block; padding:2px 8px; border-radius:999px; font-size:12px; font-weight:700; margin-left:8px; vertical-align:middle; }
    .badge-ok { background:#12351f; color:#6ee7a0; border:1px solid #1f6b3f; }
    .badge-warn { background:#3a2a10; color:#f6c177; border:1px solid #7a551b; }
    .badge-critical { background:#3b1418; color:#ff8a8a; border:1px solid #7f232b; }
    .diag-card h2 .small { margin-left:8px; }
    .diag-list { display:flex; flex-direction:column; gap:6px; margin-bottom:10px; }
    .diag-row { display:flex; flex-wrap:wrap; gap:8px; align-items:baseline; background:#0d1017; border:1px solid var(--border); border-radius:6px; padding:6px 8px; font-size:12px; }
    .diag-char { font-weight:600; }
    .diag-msg { flex:1 1 220px; }
    .sev { font-size:11px; font-weight:700; text-transform:uppercase; padding:1px 6px; border-radius:4px; }
    .sev-info { background:#17263d; color:#8ec5ff; }
    .sev-warn { background:#3a2a10; color:#f6c177; }
    .sev-critical { background:#3b1418; color:#ff8a8a; }
    .diag-details summary { cursor:pointer; color:var(--muted); font-size:13px; margin:4px 0 8px; }
    .diag-events { max-height:240px; overflow:auto; border:1px solid var(--border); border-radius:6px; }
    .diag-events table { font-size:12px; }
    .diag-events th { position:sticky; top:0; background:var(--card); }
    .trades-card h2 .small { margin-left:8px; }
    .trades-scroll { max-height:280px; overflow:auto; border:1px solid var(--border); border-radius:6px; }
    .trades-scroll th { position:sticky; top:0; background:var(--card); }
    .pnl-pos { color:#6ee7a0; }
    .pnl-neg { color:#ff8a8a; }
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
      <label>Состав (comp)
        <select name="comp"><option value="">все</option>${compOptions}</select>
      </label>
      <label>Спот
        <select name="spot"><option value="">все</option>${spotOptions}</select>
      </label>
      <label>Метрика графика
        <select name="metric" onchange="this.form.submit()">${metricOptions || '<option value="">нет метрик</option>'}</select>
      </label>
      <button type="submit">Показать</button>
    </form>
  </section>

  ${renderPartyCard(party)}
  ${renderDiagnosticsCard(diagnostics)}
  ${renderTradesCard(tradesReport)}
  <section class="card inventory-card" id="inventory-card">
    <h2>Инвентарь и банк <span class="muted small">хранение ${escapeHtml(INVENTORY_RETENTION_LABEL)}</span></h2>
    <div id="inventory-card-body"><p class="muted">Загрузка…</p></div>
    <p class="muted small">Снапшоты раз в ~5 мин и события изменений инвентаря/банка/стенда.</p>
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
    const DIAG_FILTER = ${JSON.stringify({ character: period.character ?? null }).replaceAll("<", "\\u003c")};
    const TRADES_FILTER = ${JSON.stringify({ character: period.character ?? null }).replaceAll("<", "\\u003c")};
    const INVENTORY_FILTER = ${JSON.stringify({
      character: period.character ?? null,
      hours: INVENTORY_RETENTION_HOURS,
    }).replaceAll("<", "\\u003c")};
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
        if (STATS_CONFIG.comp) params.set("comp", STATS_CONFIG.comp);
        if (STATS_CONFIG.spot) params.set("spot", STATS_CONFIG.spot);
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
    function diagEsc(v) {
      return String(v === null || v === undefined ? "" : v).replace(/[&<>"']/g, function (c) {
        return {"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c];
      });
    }
    function diagTime(ts) {
      try { return new Date(ts).toISOString().replace("T", " ").slice(0, 19); } catch (e) { return ""; }
    }
    function renderDiagnostics(d) {
      const summary = d.summary || {};
      const problems = (summary.critical || 0) + (summary.warn || 0);
      const badge = document.getElementById("diag-badge");
      if (badge) {
        badge.textContent = problems === 0 ? "OK" : String(problems);
        badge.className = "badge " + (problems === 0 ? "badge-ok" : (summary.critical > 0 ? "badge-critical" : "badge-warn"));
      }
      const summaryEl = document.getElementById("diag-summary");
      if (summaryEl) {
        summaryEl.textContent = "бойцов: " + (summary.activeFighters || 0) + " · устаревших: " + (summary.staleCharacters || 0) + " · всего: " + (summary.activeCount || 0);
      }
      const activeEl = document.getElementById("diag-active");
      if (activeEl) {
        const rows = (d.active || []).map(function (a) {
          return '<div class="diag-row"><span class="sev sev-' + diagEsc(a.severity) + '">' + diagEsc(a.severity) + '</span>' +
            '<span class="diag-char">' + diagEsc(a.character) + '</span>' +
            '<span class="mono">' + diagEsc(a.code) + '</span>' +
            '<span class="diag-msg">' + diagEsc(a.message) + '</span>' +
            '<span class="muted mono">' + diagTime(a.lastSeenAt) + '</span></div>';
        }).join("");
        activeEl.innerHTML = rows || '<p class="muted">Активных аномалий нет</p>';
      }
      const events = d.recentEvents || [];
      const countEl = document.getElementById("diag-events-count");
      if (countEl) countEl.textContent = String(events.length);
      const eventsEl = document.getElementById("diag-events");
      if (eventsEl) {
        const rows = events.slice(0, 30).map(function (e) {
          return "<tr><td class=\"mono\">" + diagTime(e.ts) + "</td><td>" + diagEsc(e.character) + "</td><td class=\"mono\">" + diagEsc(e.type) + "</td><td>" + diagEsc(e.detail || "") + "</td></tr>";
        }).join("");
        eventsEl.innerHTML = rows
          ? '<table><thead><tr><th>Время (UTC)</th><th>Персонаж</th><th>Тип</th><th>Детали</th></tr></thead><tbody>' + rows + "</tbody></table>"
          : '<p class="muted">Нет событий за выбранный период</p>';
      }
    }
    async function loadDiagnostics() {
      const params = new URLSearchParams({ hours: "1" });
      if (DIAG_FILTER.character) params.set("character", DIAG_FILTER.character);
      try {
        const response = await fetch("/api/anomalies?" + params.toString(), { credentials: "same-origin" });
        if (!response.ok) return;
        renderDiagnostics(await response.json());
      } catch (err) {
        // keep previous card content
      }
    }
    loadDiagnostics();
    setInterval(loadDiagnostics, 30000);
    function tradeFmt(v) {
      const n = Number(v || 0);
      if (!isFinite(n)) return "0";
      return n.toLocaleString("en-US", { maximumFractionDigits: 2 });
    }
    function tradeSigned(v) {
      const n = Number(v || 0);
      return (n >= 0 ? "+" : "") + tradeFmt(n);
    }
    function renderTradesBody(d) {
      const s = d.summary || {};
      const pnl = Number(s.realizedPnl || 0);
      const kpi = function (label, value, cls) {
        return '<div class="kpi"><div class="label">' + diagEsc(label) + '</div><div class="value ' + (cls || "") + '">' + diagEsc(value) + '</div></div>';
      };
      const kpis = [
        kpi("Сделок", tradeFmt(s.count)),
        kpi("Buy / Sell", tradeFmt(s.buyCount) + " / " + tradeFmt(s.sellCount)),
        kpi("Volume", tradeFmt(s.volume)),
        kpi("Buy Spend", tradeFmt(s.buySpend)),
        kpi("Sell Revenue", tradeFmt(s.sellRevenue)),
        kpi("Realized PnL", tradeSigned(pnl), pnl >= 0 ? "pnl-pos" : "pnl-neg"),
        kpi("Estimated XP", tradeFmt(s.estimatedXp)),
        kpi("XP / 1k Loss", tradeFmt(s.xpPer1kLoss)),
      ].join("");
      const list = d.trades || [];
      const rows = list.slice(0, 30).map(function (t) {
        const rp = t.realizedPnl === null || t.realizedPnl === undefined ? null : Number(t.realizedPnl);
        const cls = rp !== null && rp < 0 ? "num pnl-neg" : (rp !== null && rp > 0 ? "num pnl-pos" : "num");
        const itemText = t.item + (t.level ? "+" + t.level : "");
        return "<tr><td class=\"mono\">" + diagTime(t.ts) + "</td><td>" + diagEsc(t.character) + "</td><td class=\"mono\">" + diagEsc(t.kind) + "</td><td>" + diagEsc(itemText) + "</td><td class=\"num\">" + tradeFmt(t.qty) + "</td><td class=\"num\">" + tradeFmt(t.unitPrice) + "</td><td class=\"num\">" + tradeFmt(t.totalPrice) + "</td><td class=\"" + cls + "\">" + (rp === null ? "—" : tradeSigned(rp)) + "</td><td class=\"num\">" + tradeFmt(t.estimatedXp) + "</td><td>" + diagEsc(t.partner || "") + "</td></tr>";
      }).join("");
      const table = rows
        ? '<div class="table-wrap trades-scroll"><table><thead><tr><th>Время (UTC)</th><th>Персонаж</th><th>Тип</th><th>Предмет</th><th class="num">Кол-во</th><th class="num">Цена</th><th class="num">Сумма</th><th class="num">PnL</th><th class="num">Est. XP</th><th>Партнёр</th></tr></thead><tbody>' + rows + "</tbody></table></div>"
        : '<p class="muted">Сделок за период нет</p>';
      return kpis + table + '<p class="muted small">XP / 1k Loss = estimated XP на 1000g переплаты над item_value по trade_buy.</p>';
    }
    async function loadTrades() {
      const params = new URLSearchParams({ hours: "24" });
      if (TRADES_FILTER.character) params.set("character", TRADES_FILTER.character);
      try {
        const response = await fetch("/api/trades?" + params.toString(), { credentials: "same-origin" });
        if (!response.ok) return;
        const data = await response.json();
        const el = document.getElementById("trades-card-body");
        if (el) el.innerHTML = renderTradesBody(data);
      } catch (err) {
        // keep previous card content
      }
    }
    loadTrades();
    setInterval(loadTrades, 30000);
    function invTable(headers, rows) {
      if (!rows || rows.length === 0) return '<p class="muted">Нет данных</p>';
      return '<div class="table-wrap trades-scroll"><table><thead><tr>' +
        headers.map(function (h) { return '<th>' + diagEsc(h) + '</th>'; }).join("") +
        '</tr></thead><tbody>' + rows.join("") + '</tbody></table></div>';
    }
    function invObj(v) {
      return v && typeof v === "object" && !Array.isArray(v) ? v : {};
    }
    function invArr(v) {
      return Array.isArray(v) ? v.filter(function (x) { return x && typeof x === "object"; }) : [];
    }
    function invLabels(v) {
      return Array.isArray(v) ? v.map(String).join(", ") : "";
    }
    function invName(it) {
      return String(it.name || "") + (it.level ? "+" + it.level : "") + (it.stat ? ":" + it.stat : "");
    }
    function invNum(v) {
      const n = Number(v);
      return Number.isFinite(n) ? n : 0;
    }
    function renderInventoryBody(d) {
      const s = invObj(d).snapshot || null;
      const events = invArr(invObj(d).events);
      const eventRows = events.slice(0, 60).map(function (e) {
        const sign = Number(e.qty) >= 0 ? "+" : "";
        return '<tr><td class="mono">' + diagEsc(diagTime(e.ts)) + '</td><td>' + diagEsc(e.character) + '</td><td>' +
          diagEsc(e.source || "") + '</td><td class="mono">' + diagEsc(String(e.scope || "") + " " + String(e.change || "")) + '</td><td>' +
          diagEsc(e.item) + '</td><td class="num">' + diagEsc(sign + tradeFmt(invNum(e.qty))) + '</td><td>' +
          diagEsc(e.reason || "") + '</td></tr>';
      });
      const eventsHtml = '<h3>Последние изменения</h3>' + invTable(
        ["Время (UTC)", "Персонаж", "Источник", "Действие", "Предмет", "Δ", "Причина"],
        eventRows
      );
      if (!s) {
        return '<p class="muted">Снапшотов инвентаря за период нет</p>' + eventsHtml;
      }
      const data = invObj(s.data);
      const bag = invObj(data.bag);
      const bank = invObj(data.bank);
      const trade = invObj(data.trade);
      const bagItems = invArr(bag.items);
      const bankItems = invArr(bank.items);
      const tradeItems = invArr(trade.listings);
      const outbox = invArr(data.outbox);
      const issues = invArr(data.issues);
      const kpi = function (label, value) {
        return '<div class="kpi"><div class="label">' + diagEsc(label) + '</div><div class="value">' + diagEsc(value) + '</div></div>';
      };
      const kpis = [
        kpi("Снапшот", diagTime(s.ts)),
        kpi("Персонаж", String(data.character || s.character || "") + (data.level ? " L" + data.level : "")),
        kpi("Карта", String(data.map || "") + (data.x !== undefined ? " (" + invNum(data.x) + "," + invNum(data.y) + ")" : "")),
        kpi("Золото", tradeFmt(invNum(data.gold))),
        kpi("Сумка", invNum(bag.used) + "/" + invNum(bag.total) + " (free " + invNum(bag.free) + ")"),
        kpi("Банк", invNum(bank.knownItems) + (bank.live ? "" : " (snapshot)")),
        kpi("Стенд", tradeItems.length + (trade.open ? " on" : "")),
        kpi("Outbox", String(outbox.length)),
        kpi("Issues", String(issues.length)),
      ].join("");
      const issueRows = issues.map(function (it) {
        return '<div class="diag-row"><span class="sev sev-' + (it.severity === "warn" ? "warn" : "info") + '">' +
          diagEsc(it.severity || "info") + '</span><span class="mono">' + diagEsc(it.code || "") +
          '</span><span class="diag-msg">' + diagEsc(it.detail || "") + '</span></div>';
      }).join("");
      const issuesHtml = issues.length
        ? '<h3>Issues (' + issues.length + ')</h3><div class="diag-list">' + issueRows + '</div>'
        : '<p class="muted">Issues: нет</p>';
      const bagRows = bagItems.map(function (it) {
        return '<tr><td>' + diagEsc(invName(it)) + '</td><td class="num">' + tradeFmt(invNum(it.qty)) + '</td><td class="num">' +
          tradeFmt(invNum(it.value)) + '</td><td>' + diagEsc(invLabels(it.labels)) + '</td></tr>';
      });
      const bankRows = bankItems.map(function (it) {
        return '<tr><td class="mono">' + diagEsc(it.pack || "") + '</td><td>' + diagEsc(invName(it)) +
          '</td><td class="num">' + tradeFmt(invNum(it.qty)) + '</td><td class="num">' + tradeFmt(invNum(it.value)) +
          '</td><td>' + diagEsc(invLabels(it.labels)) + '</td></tr>';
      });
      const tradeRows = tradeItems.map(function (it) {
        return '<tr><td class="mono">' + diagEsc(it.slot || "") + '</td><td>' + diagEsc(it.item || it.name || "") +
          '</td><td class="num">' + tradeFmt(invNum(it.qty)) + '</td><td class="num">' + tradeFmt(invNum(it.price)) +
          '</td><td>' + diagEsc(invLabels(it.labels)) + '</td></tr>';
      });
      const outboxText = outbox.length
        ? '<p class="muted small">Outbox: ' + outbox.map(function (o) {
            return diagEsc("#" + (o.id ?? "") + " -> " + (o.to ?? "") + " " + (o.item ?? "") + " (" + (o.slotKey ?? "") + ") age=" + (o.ageSec ?? "") + "s" + (o.improves === false ? " [NOT IMPROVING]" : ""));
          }).join(" · ") + '</p>'
        : "";
      const capturedAt = typeof bank.capturedAt === "string" ? bank.capturedAt : "";
      const capturedMs = Date.parse(capturedAt);
      return kpis + issuesHtml + outboxText +
        '<h3>Сумка</h3>' + invTable(["Предмет", "Кол-во", "Value", "Метки"], bagRows) +
        '<h3>Банк' + (Number.isFinite(capturedMs) ? ' <span class="muted small">@' + diagEsc(diagTime(capturedMs)) + '</span>' : '') + '</h3>' +
        invTable(["Пак", "Предмет", "Кол-во", "Value", "Метки"], bankRows) +
        '<h3>Стенд</h3>' + invTable(["Слот", "Предмет", "Кол-во", "Цена", "Метки"], tradeRows) +
        eventsHtml;
    }
    async function loadInventory() {
      const params = new URLSearchParams({ hours: String(INVENTORY_FILTER.hours), limit: "200" });
      if (INVENTORY_FILTER.character) params.set("character", INVENTORY_FILTER.character);
      const el = document.getElementById("inventory-card-body");
      try {
        const response = await fetch("/api/inventory?" + params.toString(), { credentials: "same-origin" });
        if (!response.ok) {
          if (el) el.innerHTML = '<p class="muted">Не удалось загрузить инвентарь (HTTP ' + response.status + ')</p>';
          return;
        }
        const data = await response.json();
        if (el) el.innerHTML = renderInventoryBody(data);
      } catch (err) {
        if (el) el.innerHTML = '<p class="muted">Не удалось загрузить инвентарь</p>';
      }
    }
    loadInventory();
    setInterval(loadInventory, 30000);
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

app.use(express.json({ limit: "128kb" }));

app.get("/health", (_req, res) => {
  res.json({ ok: true, uptime_s: Math.round(process.uptime()) });
});

app.post("/api/ingest", authorizeIngest, (req, res) => {
  const receivedAt = Date.now();
  const parsed = parseBatch(req.body, receivedAt);
  if (typeof parsed === "string") {
    res.status(400).json({ ok: false, error: parsed });
    return;
  }

  const result = ingestTx(parsed, receivedAt);
  pruneDiagEvents(receivedAt);
  res.json({ ok: true, ts: receivedAt, ...result });
});

app.post("/api/audit-relay/session", authorizeIngest, (_req, res) => {
  const now = Date.now();
  pruneAuditRelayNonces(now);
  const id = `audit_${crypto.randomBytes(8).toString("hex")}`;
  const token = crypto.randomBytes(24).toString("hex");
  auditRelayNonces.set(id, { ts: now, token });
  pruneAuditRelayNonces(now);
  res.json({ ok: true, id, token, expiresAt: now + AUDIT_RELAY_TTL_MS });
});

app.post("/api/audit-relay", authorizeRelayUpload, (req, res) => {
  if (!isPlainObject(req.body)) {
    res.status(400).json({ ok: false, error: "body must be a JSON object" });
    return;
  }
  const id = typeof req.body.id === "string" ? req.body.id.trim() : "";
  if (!/^[a-zA-Z0-9_-]{6,100}$/.test(id)) {
    res.status(400).json({ ok: false, error: "invalid relay id" });
    return;
  }
  if (req.body.data === undefined) {
    res.status(400).json({ ok: false, error: "data is required" });
    return;
  }
  let size = 0;
  try {
    size = utf8ByteLength(JSON.stringify(req.body.data));
  } catch {
    res.status(400).json({ ok: false, error: "data is not serializable" });
    return;
  }
  if (size > AUDIT_RELAY_MAX_BYTES) {
    res.status(413).json({ ok: false, error: "audit report too large" });
    return;
  }
  const now = Date.now();
  pruneAuditRelay(now);
  auditRelay.set(id, { ts: now, data: req.body.data });
  pruneAuditRelay(now);
  res.json({ ok: true, ts: now, bytes: size });
});

app.get("/api/audit-relay/:id", authorizeView, (req, res) => {
  const id = String(req.params.id ?? "").trim();
  const now = Date.now();
  pruneAuditRelay(now);
  const entry = auditRelay.get(id);
  if (!entry) {
    res.status(404).json({ ok: false, error: "not found" });
    return;
  }
  res.json({ ok: true, ts: entry.ts, data: entry.data });
});

function filtersResponse(period: PeriodFilter): Record<string, string | number | null> {
  return {
    character: period.character ?? null,
    scenario: period.scenario ?? null,
    from: period.fromTs ?? null,
    to: period.toTs ?? null,
    comp: period.comp ?? null,
    spot: period.spot ?? null,
  };
}

app.get("/api/summary", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  const summary = getSummary(period);
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: filtersResponse(period),
    ...summary,
  });
});

app.get("/api/sessions", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: filtersResponse(period),
    sessions: getSessions(period),
  });
});

app.get("/api/party", authorizeView, (req, res) => {
  const period = parsePeriod(req);
  const party = getParty(period);
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: filtersResponse(period),
    availableTags: party.availableTags,
    totals: party.totals,
    characters: party.characters,
  });
});

app.get("/api/anomalies", authorizeView, (req, res) => {
  const hoursRaw = firstQueryValue(req.query.hours);
  const hoursParsed = hoursRaw ? Number.parseInt(hoursRaw, 10) : 1;
  const hours = Number.isFinite(hoursParsed) ? Math.min(168, Math.max(1, hoursParsed)) : 1;
  const character = firstQueryValue(req.query.character);
  const type = firstQueryValue(req.query.type);
  const activeRaw = firstQueryValue(req.query.active);
  const active = activeRaw === "1" ? true : activeRaw === "0" ? false : null;
  const report = getDiagnosticsReport({ hours, character, type, active });
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: { hours, character: character ?? null, type: type ?? null, active },
    active: report.active,
    recent: report.recent,
    recentEvents: report.recentEvents,
    summary: report.summary,
  });
});

app.get("/api/trades", authorizeView, (req, res) => {
  const hoursRaw = firstQueryValue(req.query.hours);
  const hoursParsed = hoursRaw ? Number.parseInt(hoursRaw, 10) : 24;
  const hours = Number.isFinite(hoursParsed) ? Math.min(168, Math.max(1, hoursParsed)) : 24;
  const character = firstQueryValue(req.query.character);
  const kind = firstQueryValue(req.query.kind);
  const report = getTradesReport({ hours, character, kind });
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: { hours, character: character ?? null, kind: kind ?? null },
    summary: report.summary,
    trades: report.trades,
  });
});

app.get("/api/inventory", authorizeView, (req, res) => {
  const defaultHours = INVENTORY_RETENTION_HOURS;
  const hoursRaw = firstQueryValue(req.query.hours);
  const hoursParsed = hoursRaw ? Number.parseInt(hoursRaw, 10) : defaultHours;
  const hours = Number.isFinite(hoursParsed)
    ? Math.min(MAX_INVENTORY_HOURS, Math.max(1, hoursParsed))
    : defaultHours;
  const character = firstQueryValue(req.query.character);
  const limitRaw = firstQueryValue(req.query.limit);
  const limitParsed = limitRaw ? Number.parseInt(limitRaw, 10) : 200;
  const limit = Number.isFinite(limitParsed)
    ? Math.min(500, Math.max(1, limitParsed))
    : 200;
  const report = getInventoryReport({ hours, character, limit });
  res.json({
    ok: true,
    generatedAt: Date.now(),
    filters: { hours, character: character ?? null, limit },
    ...report,
  });
});

app.get("/api/inventory/latest", authorizeView, (req, res) => {
  const raw = firstQueryValue(req.query.characters) ?? "";
  const characters = Array.from(
    new Set(
      raw
        .split(",")
        .map((value) => value.trim())
        .filter((value) => /^[a-zA-Z0-9_-]{1,40}$/.test(value)),
    ),
  ).slice(0, 12);
  if (characters.length === 0) {
    res.status(400).json({ ok: false, error: "characters query parameter is required" });
    return;
  }
  const now = Date.now();
  const snapshotEntries: Array<[string, unknown]> = [];
  for (const name of characters) {
    const row = selectLatestInventorySnapshot.get(name) as
      | {
          ts: number;
          scenario: string | null;
          session_id: string | null;
          data_json: string;
        }
      | undefined;
    if (!row) continue;
    let data: unknown = null;
    try {
      const parsed = JSON.parse(row.data_json);
      data = isPlainObject(parsed) ? parsed : null;
    } catch {
      data = null;
    }
    snapshotEntries.push([
      name,
      {
        ts: row.ts,
        character: name,
        scenario: row.scenario,
        sessionId: row.session_id,
        ageMs: Math.max(0, now - row.ts),
        data,
      },
    ]);
  }
  res.json({ ok: true, generatedAt: now, snapshots: Object.fromEntries(snapshotEntries) });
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

interface MarketObservationInput {
  ts: number;
  server: string;
  map: string | null;
  item: string;
  level: number;
  stat: string;
  side: "bid" | "ask" | "sale";
  price: number;
  qty: number;
  seller: string | null;
  slot: string | null;
  rid: string | null;
  observer: string | null;
}

function parseMarketObservations(body: unknown, now: number): MarketObservationInput[] | string {
  if (!isPlainObject(body)) return "body must be an object";
  if (!Array.isArray(body.observations)) return "observations must be an array";
  const observer =
    typeof body.observer === "string" && body.observer.trim()
      ? body.observer.trim().slice(0, 80)
      : null;
  const out: MarketObservationInput[] = [];
  for (const raw of body.observations.slice(0, 1000)) {
    if (!isPlainObject(raw)) continue;
    const item = typeof raw.item === "string" ? raw.item.trim().slice(0, 80) : "";
    const server = typeof raw.server === "string" ? raw.server.trim().slice(0, 80) : "";
    const side = raw.side === "bid" || raw.side === "ask" || raw.side === "sale" ? raw.side : null;
    const price = Number(raw.price);
    if (!item || !server || !side || !Number.isFinite(price) || price <= 0) continue;
    const tsRaw = Number(raw.ts ?? raw.at);
    const tsCandidate = Number.isFinite(tsRaw) ? Math.trunc(tsRaw) : now;
    const ts = Math.max(now - MARKET_RETENTION_DAYS * 24 * 60 * 60 * 1000, Math.min(now + 60_000, tsCandidate));
    const levelRaw = Number(raw.level ?? 0);
    const level = Number.isFinite(levelRaw) ? Math.max(0, Math.min(12, Math.floor(levelRaw))) : 0;
    const stat = typeof raw.stat === "string" ? raw.stat.trim().slice(0, 20) : "";
    const qtyRaw = Number(raw.qty ?? 1);
    const qty = Number.isFinite(qtyRaw) ? Math.max(1, Math.min(1e9, Math.floor(qtyRaw))) : 1;
    const map = typeof raw.map === "string" ? raw.map.trim().slice(0, 60) : null;
    const seller = typeof raw.seller === "string" ? raw.seller.trim().slice(0, 100) : null;
    const slot = typeof raw.slot === "string" ? raw.slot.trim().slice(0, 40) : null;
    const rid = typeof raw.rid === "string" ? raw.rid.trim().slice(0, 80) : null;
    out.push({ ts, server, map, item, level, stat, side, price, qty, seller, slot, rid, observer });
  }
  return out;
}

const insertMarketObservation = db.prepare(
  `INSERT INTO market_observations
     (ts, server, map, item, level, stat, side, price, qty, seller, slot, rid, observer)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
);

app.post("/api/market/ingest", authorizeIngest, (req, res) => {
  const now = Date.now();
  const parsed = parseMarketObservations(req.body, now);
  if (typeof parsed === "string") {
    res.status(400).json({ ok: false, error: parsed });
    return;
  }
  if (parsed.length === 0) {
    res.json({ ok: true, inserted: 0, ts: now });
    return;
  }
  const tx = db.transaction((rows: MarketObservationInput[]) => {
    for (const row of rows) {
      insertMarketObservation.run(
        row.ts, row.server, row.map, row.item, row.level, row.stat, row.side,
        row.price, row.qty, row.seller, row.slot, row.rid, row.observer,
      );
    }
  });
  tx(parsed);
  res.json({ ok: true, inserted: parsed.length, ts: now });
});

function quantile(sorted: number[], q: number): number | null {
  if (sorted.length === 0) return null;
  const pos = (sorted.length - 1) * q;
  const lo = Math.floor(pos);
  const hi = Math.ceil(pos);
  if (lo === hi) return sorted[lo];
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (pos - lo);
}

let globalAskClusterCache: {
  at: number;
  windowHours: number;
  map: Map<string, number>;
} | null = null;

function getGlobalLowerAskClusters(now: number, hours: number): Map<string, number> {
  const windowHours = Math.max(1, Math.min(24, hours));
  if (
    globalAskClusterCache &&
    globalAskClusterCache.windowHours === windowHours &&
    now - globalAskClusterCache.at < 60_000
  ) {
    return globalAskClusterCache.map;
  }
  const cutoff = now - windowHours * 3_600_000;
  const rows = db
    .prepare(
      `SELECT item, level, stat, price, seller, ts
       FROM (
         SELECT item, level, stat, price, seller, ts, server,
                ROW_NUMBER() OVER (
                  PARTITION BY server, item, level, stat, COALESCE(seller, ''), COALESCE(slot, '')
                  ORDER BY ts DESC, id DESC
                ) AS rn
         FROM market_observations
         WHERE side = 'ask' AND ts >= ?
       )
       WHERE rn = 1
       LIMIT 200000`,
    )
    .all(cutoff) as Array<{
      item: string;
      level: number;
      stat: string;
      price: number;
      seller: string | null;
      ts: number;
    }>;
  const byKey = new Map<
    string,
    Array<{ price: number; seller: string | null; ts: number }>
  >();
  for (const row of rows) {
    const key = `${row.item}|${row.level}|${row.stat}`;
    let list = byKey.get(key);
    if (!list) {
      list = [];
      byKey.set(key, list);
    }
    list.push({ price: row.price, seller: row.seller, ts: row.ts });
  }
  const map = new Map<string, number>();
  for (const [key, asks] of byKey) {
    const clusters = splitPriceClusters(asks);
    let chosen: number | null = null;
    for (const cluster of clusters) {
      const sellers = new Set(
        cluster
          .map((r) => (typeof r.seller === "string" ? r.seller.trim() : ""))
          .filter(Boolean),
      ).size;
      if (sellers >= 2) {
        const sorted = cluster.map((r) => r.price).sort((a, b) => a - b);
        chosen = sorted[Math.floor(sorted.length / 2)];
        break;
      }
    }
    if (chosen !== null) map.set(key, chosen);
  }
  globalAskClusterCache = { at: now, windowHours, map };
  return map;
}

app.get("/api/market/quotes", authorizeView, (req, res) => {
  const now = Date.now();
  const server = firstQueryValue(req.query.server) ?? "";
  if (!server) {
    res.status(400).json({ ok: false, error: "server is required" });
    return;
  }
  const hoursRaw = Number.parseInt(firstQueryValue(req.query.hours) ?? "720", 10);
  const hours = Number.isFinite(hoursRaw) ? Math.min(720, Math.max(1, hoursRaw)) : 720;
  const cutoff = now - hours * 3_600_000;
  const itemsRaw = firstQueryValue(req.query.items);
  const items = itemsRaw
    ? itemsRaw.split(",").map((v) => v.trim()).filter(Boolean).slice(0, 200)
    : null;
  const itemClause = items && items.length > 0
    ? ` AND item IN (${items.map(() => "?").join(",")})`
    : "";
  const params: unknown[] = [server, cutoff, ...(items && items.length > 0 ? items : [])];
  const rows = db
    .prepare(
      `SELECT ts, item, level, stat, side, price, qty, seller, slot, rid
       FROM (
         SELECT ts, item, level, stat, side, price, qty, seller, slot, rid,
                ROW_NUMBER() OVER (
                  PARTITION BY item, level, stat, side, COALESCE(seller, ''), COALESCE(slot, ''),
                               CASE WHEN side = 'sale' THEN CAST(id AS TEXT) ELSE '' END
                  ORDER BY ts DESC, id DESC
                ) AS rn
         FROM market_observations
         WHERE server = ? AND ts >= ?${itemClause}
       )
       WHERE rn = 1
       ORDER BY item ASC, level ASC, stat ASC, side ASC, ts DESC
       LIMIT 100000`,
    )
    .all(...params) as Array<{
      ts: number; item: string; level: number; stat: string; side: string;
      price: number; qty: number; seller: string | null; slot: string | null; rid: string | null;
    }>;
  const allowed = items ? new Set(items) : null;
  type Agg = {
    item: string; level: number; stat: string;
    bids: Map<string, { price: number; qty: number; ts: number; seller: string | null }>;
    asks: Map<string, { price: number; qty: number; ts: number; seller: string | null }>;
    sales: Array<{ price: number; qty: number; ts: number }>;
    lastSeenAt: number;
  };
  const map = new Map<string, Agg>();
  for (const row of rows) {
    if (allowed && !allowed.has(row.item)) continue;
    const key = `${row.item}|${row.level}|${row.stat}`;
    let agg = map.get(key);
    if (!agg) {
      agg = { item: row.item, level: row.level, stat: row.stat, bids: new Map(), asks: new Map(), sales: [], lastSeenAt: 0 };
      map.set(key, agg);
    }
    agg.lastSeenAt = Math.max(agg.lastSeenAt, row.ts);
    const listingKey = `${row.seller ?? ""}|${row.slot ?? ""}|${row.rid ?? ""}`;
    if (row.side === "bid") {
      const prev = agg.bids.get(listingKey);
      if (!prev || row.ts >= prev.ts) {
        agg.bids.set(listingKey, { price: row.price, qty: row.qty, ts: row.ts, seller: row.seller });
      }
    } else if (row.side === "ask") {
      const prev = agg.asks.get(listingKey);
      if (!prev || row.ts >= prev.ts) {
        agg.asks.set(listingKey, { price: row.price, qty: row.qty, ts: row.ts, seller: row.seller });
      }
    } else if (row.side === "sale") {
      agg.sales.push({ price: row.price, qty: row.qty, ts: row.ts });
    }
  }
  const globalLowerAsks = getGlobalLowerAskClusters(now, hours);
  const quotes: Record<string, any> = {};
  for (const [key, agg] of map) {
    agg.sales.sort((a, b) => a.ts - b.ts);
    const bidRows = Array.from(agg.bids.values());
    const askRows = Array.from(agg.asks.values());
    const bidPrices = bidRows.map((r) => r.price).sort((a, b) => a - b);
    const askPrices = askRows.map((r) => r.price).sort((a, b) => a - b);
    const salePrices = agg.sales.slice(-200).map((r) => r.price).sort((a, b) => a - b);
    const bestBid = bidPrices.length ? bidPrices[bidPrices.length - 1] : null;
    const bestAsk = askPrices.length ? askPrices[0] : null;
    const askSellers = new Set(askRows.map((r) => r.seller ?? "").filter(Boolean)).size;
    const lastBid = bidRows.reduce<{ price: number; ts: number } | null>(
      (best, r) => (!best || r.ts > best.ts ? { price: r.price, ts: r.ts } : best), null);
    const lastAsk = askRows.reduce<{ price: number; ts: number } | null>(
      (best, r) => (!best || r.ts > best.ts ? { price: r.price, ts: r.ts } : best), null);
    const lastSale = agg.sales.length ? agg.sales[agg.sales.length - 1] : null;
    const askList = askRows
      .slice()
      .sort((a, b) => b.ts - a.ts)
      .slice(0, 100)
      .map((r) => ({ price: r.price, qty: r.qty, ts: r.ts, seller: r.seller }));
    const bidList = bidRows
      .slice()
      .sort((a, b) => b.ts - a.ts)
      .slice(0, 100)
      .map((r) => ({ price: r.price, qty: r.qty, ts: r.ts, seller: r.seller }));
    const saleList = agg.sales.slice(-100).map((r) => ({ price: r.price, qty: r.qty, ts: r.ts }));
    const globalLowerAsk = globalLowerAsks.get(key) ?? null;
    const saleMatchPrices = agg.sales.length
      ? agg.sales.slice(-5).map((s) => s.price)
      : [];
    const credibleAsk = computeCredibleSide(askRows, {
      now,
      pickLowest: true,
      matchPrices: [
        ...(globalLowerAsk ? [globalLowerAsk] : []),
        ...saleMatchPrices,
      ],
      minSellersForDirect: 2,
    });
    const credibleBid = computeCredibleSide(bidRows, {
      now,
      pickLowest: false,
      matchPrices: [
        ...(credibleAsk ? [credibleAsk.price] : []),
        ...(globalLowerAsk ? [globalLowerAsk] : []),
        ...saleMatchPrices,
      ],
      minSellersForDirect: 2,
    });
    quotes[key] = {
      server, item: agg.item, level: agg.level, stat: agg.stat,
      bestBid,
      bestAsk,
      p25Ask: quantile(askPrices, 0.25),
      p50Ask: quantile(askPrices, 0.5),
      askCount: askRows.length,
      askSellerCount: askSellers,
      bidCount: bidRows.length,
      lastBid,
      lastAsk,
      lastSalePrice: lastSale?.price ?? null,
      lastSaleAt: lastSale?.ts ?? null,
      saleCount: agg.sales.length,
      medianSale: quantile(salePrices, 0.5),
      lastSeenAt: agg.lastSeenAt,
      globalLowerAsk,
      credibleAsk,
      credibleBid,
      asks: askList,
      bids: bidList,
      sales: saleList,
    };
  }
  res.json({ ok: true, generatedAt: now, filters: { server, hours, items }, quotes });
});

function parsePricingRule(raw: unknown, now: number): Record<string, any> | null {
  if (!isPlainObject(raw)) return null;
  const item = typeof raw.item === "string" ? raw.item.trim().slice(0, 80) : "";
  if (!item) return null;
  const levelRaw = Number(raw.level ?? 0);
  const level = Number.isFinite(levelRaw) ? Math.max(0, Math.min(12, Math.floor(levelRaw))) : 0;
  const stat = typeof raw.stat === "string" ? raw.stat.trim().slice(0, 20) : "";
  const mode = raw.mode === "manual" || raw.mode === "hold" || raw.mode === "auto" ? raw.mode : "auto";
  const numOrNull = (v: unknown): number | null => {
    if (v === null || v === undefined || v === "") return null;
    const n = Number(v);
    return Number.isFinite(n) && n >= 0 ? n : null;
  };
  const maxQtyRaw = numOrNull(raw.max_qty ?? raw.maxQty);
  const priceVal = numOrNull(raw.price);
  if (mode === "manual" && !(priceVal !== null && priceVal > 0)) {
    return null;
  }
  if (mode === "manual" && priceVal !== null && priceVal <= 0) {
    return null;
  }
  return {
    item, level, stat, mode,
    reserve: numOrNull(raw.reserve),
    price: priceVal,
    max_qty: maxQtyRaw === null ? null : Math.max(1, Math.floor(maxQtyRaw)),
    note: typeof raw.note === "string" ? raw.note.trim().slice(0, 200) : null,
    updated_at: now,
  };
}

app.get("/api/pricing/rules", authorizeView, (_req, res) => {
  const rows = db
    .prepare(
      `SELECT item, level, stat, mode, reserve, price, max_qty, note, updated_at
       FROM pricing_rules ORDER BY item ASC, level ASC, stat ASC`,
    )
    .all();
  res.json({ ok: true, generatedAt: Date.now(), rules: rows });
});

const upsertPricingRule = db.prepare(
  `INSERT INTO pricing_rules (item, level, stat, mode, reserve, price, max_qty, note, updated_at)
   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
   ON CONFLICT(item, level, stat) DO UPDATE SET
     mode = excluded.mode,
     reserve = excluded.reserve,
     price = excluded.price,
     max_qty = excluded.max_qty,
     note = excluded.note,
     updated_at = excluded.updated_at`,
);

app.post("/api/pricing/rules", authorizePricing, (req, res) => {
  const now = Date.now();
  const rawRules = isPlainObject(req.body) && Array.isArray(req.body.rules)
    ? req.body.rules
    : [req.body];
  const parsed = rawRules
    .slice(0, 100)
    .map((raw) => parsePricingRule(raw, now))
    .filter((r): r is Record<string, any> => r !== null);
  if (parsed.length === 0) {
    res.status(400).json({ ok: false, error: "no valid rules" });
    return;
  }
  const tx = db.transaction((rules: Record<string, any>[]) => {
    for (const r of rules) {
      upsertPricingRule.run(r.item, r.level, r.stat, r.mode, r.reserve, r.price, r.max_qty, r.note, r.updated_at);
    }
  });
  tx(parsed);
  res.json({ ok: true, updated: parsed.length, rules: parsed });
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
    comp: firstQueryValue(req.query.comp),
    spot: firstQueryValue(req.query.spot),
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

function cleanupInventoryData(): void {
  if (
    !Number.isFinite(INVENTORY_RETENTION_DAYS) ||
    INVENTORY_RETENTION_DAYS <= 0
  ) {
    return;
  }
  const cutoff =
    Date.now() - INVENTORY_RETENTION_DAYS * 24 * 60 * 60 * 1000;
  const snapshots = db
    .prepare("DELETE FROM inventory_snapshots WHERE ts < ?")
    .run(cutoff);
  const events = db
    .prepare("DELETE FROM inventory_events WHERE ts < ?")
    .run(cutoff);
  if (snapshots.changes > 0 || events.changes > 0) {
    console.log(
      `[retention] removed ${snapshots.changes} inventory snapshots and ${events.changes} events older than ${INVENTORY_RETENTION_DAYS}d`,
    );
  }
}

function cleanupOldSamples(): void {
  cleanupInventoryData();
  if (Number.isFinite(MARKET_RETENTION_DAYS) && MARKET_RETENTION_DAYS > 0) {
    const marketCutoff = Date.now() - MARKET_RETENTION_DAYS * 24 * 60 * 60 * 1000;
    db.prepare("DELETE FROM market_observations WHERE ts < ?").run(marketCutoff);
  }
  if (!Number.isFinite(RETENTION_DAYS) || RETENTION_DAYS <= 0) return;
  const cutoff = Date.now() - RETENTION_DAYS * 24 * 60 * 60 * 1000;
  const samples = db.prepare("DELETE FROM samples WHERE ts < ?").run(cutoff);
  db.prepare("DELETE FROM batches WHERE received_at < ?").run(cutoff);
  db.prepare(
    `DELETE FROM session_meta
     WHERE NOT EXISTS (
       SELECT 1 FROM samples s
       WHERE s.character = session_meta.character
         AND s.scenario = session_meta.scenario
         AND s.session_id = session_meta.session_id
     )`,
  ).run();
  pruneDiagEvents(Date.now(), true);
  db.prepare("DELETE FROM trades WHERE ts < ?").run(cutoff);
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

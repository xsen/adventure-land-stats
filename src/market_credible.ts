export type CredibleMarketRow = {
  price: number;
  qty?: number;
  ts: number;
  seller?: string | null;
};

export type CredibleSideResult = {
  price: number;
  low: number;
  high: number;
  sellers: number;
  effectiveN: number;
  confidence: number;
  confirmedBy: string[];
  outlierCount: number;
  ts: number;
  rows: Array<{ price: number; qty: number; ts: number; seller: string | null }>;
};

const CREDIBLE_CLUSTER_GAP = 3;
const CREDIBLE_MATCH_FACTOR = 5;

export function splitPriceClusters<T extends { price: number }>(rows: T[]): T[][] {
  const sorted = rows.slice().sort((a, b) => a.price - b.price);
  const clusters: T[][] = [];
  let current: T[] = [];
  let lastPrice = 0;
  for (const row of sorted) {
    if (!(Number.isFinite(row.price) && row.price > 0)) continue;
    if (
      current.length > 0 &&
      lastPrice > 0 &&
      row.price > lastPrice * CREDIBLE_CLUSTER_GAP
    ) {
      clusters.push(current);
      current = [];
    }
    current.push(row);
    lastPrice = row.price;
  }
  if (current.length > 0) clusters.push(current);
  return clusters;
}

export function withinFactor(a: number, b: number, factor = CREDIBLE_MATCH_FACTOR): boolean {
  if (!(Number.isFinite(a) && a > 0 && Number.isFinite(b) && b > 0)) return false;
  return a >= b / factor && a <= b * factor;
}

export function weightedQuantileRows(
  rows: Array<{ price: number; w: number }>,
  q: number,
): number | null {
  if (rows.length === 0) return null;
  const sorted = rows.slice().sort((a, b) => a.price - b.price);
  const total = sorted.reduce((sum, r) => sum + r.w, 0);
  if (!(total > 0)) return null;
  const target = total * q;
  let cumulative = 0;
  for (const row of sorted) {
    cumulative += row.w;
    if (cumulative >= target) return row.price;
  }
  return sorted[sorted.length - 1].price;
}

export function computeCredibleSide(
  inputRows: CredibleMarketRow[],
  opts: {
    now: number;
    halfLifeDays?: number;
    pickLowest?: boolean;
    matchPrices?: number[];
    minSellersForDirect?: number;
  },
): CredibleSideResult | null {
  const now = opts.now;
  const halfLifeMs = Math.max(0.25, opts.halfLifeDays ?? 7) * 24 * 3_600_000;
  const rows = inputRows
    .filter(
      (r) =>
        r &&
        Number.isFinite(Number(r.price)) &&
        Number(r.price) > 0 &&
        Number.isFinite(Number(r.ts)) &&
        Number(r.ts) > 0,
    )
    .map((r) => ({
      price: Number(r.price),
      qty: Math.max(1, Number(r.qty ?? 1) || 1),
      ts: Number(r.ts),
      seller:
        typeof r.seller === "string" && r.seller.trim()
          ? r.seller.trim()
          : null,
      w: Math.pow(0.5, Math.max(0, now - Number(r.ts)) / halfLifeMs),
    }));
  if (rows.length === 0) return null;
  const clusters = splitPriceClusters(rows);
  if (clusters.length === 0) return null;
  const ordered = opts.pickLowest === false ? clusters.slice().reverse() : clusters;
  const minDirectSellers = Math.max(1, opts.minSellersForDirect ?? 2);
  const matchPrices = (opts.matchPrices ?? []).filter((p) => Number.isFinite(p) && p > 0);
  const scored = ordered.map((cluster) => {
    const sellerWeights = new Map<string, number>();
    for (const row of cluster) {
      const key = row.seller ?? "";
      sellerWeights.set(key, (sellerWeights.get(key) ?? 0) + row.w);
    }
    const capped = cluster.map((row) => {
      const total = sellerWeights.get(row.seller ?? "") ?? 0;
      return { ...row, w: total > 1 ? row.w / total : row.w };
    });
    const sellers = new Set(
      capped.map((r) => r.seller).filter((v): v is string => Boolean(v)),
    ).size;
    const effectiveN = capped.reduce((sum, r) => sum + r.w, 0);
    const prices = cluster.map((r) => r.price).sort((a, b) => a - b);
    const low = prices[0];
    const high = prices[prices.length - 1];
    const median = prices[Math.floor(prices.length / 2)];
    const confirmedBy: string[] = [];
    if (sellers >= minDirectSellers) confirmedBy.push("sellers");
    if (
      matchPrices.some((mp) => withinFactor(median, mp)) &&
      !confirmedBy.includes("match")
    ) {
      confirmedBy.push("match");
    }
    if (confirmedBy.length === 0) return null;
    const weightedPrice = weightedQuantileRows(capped, opts.pickLowest === false ? 0.65 : 0.35);
    if (!weightedPrice) return null;
    let confidence = 0;
    if (sellers >= minDirectSellers) confidence += 0.5;
    if (confirmedBy.includes("match")) confidence += 0.25;
    if (high <= low * 2) confidence += 0.15;
    if (effectiveN >= 2) confidence += 0.1;
    const outlierCount = rows.filter(
      (r) =>
        r.price > high * CREDIBLE_MATCH_FACTOR ||
        r.price < low / CREDIBLE_MATCH_FACTOR,
    ).length;
    const result: CredibleSideResult = {
      price: Math.round(weightedPrice * 100) / 100,
      low,
      high,
      sellers,
      effectiveN: Math.round(effectiveN * 1000) / 1000,
      confidence: Math.min(1, Math.round(confidence * 100) / 100),
      confirmedBy,
      outlierCount,
      ts: Math.max(...cluster.map((r) => r.ts)),
      rows: cluster
        .slice()
        .sort((a, b) => b.ts - a.ts)
        .slice(0, 100)
        .map((r) => ({
          price: r.price,
          qty: r.qty,
          ts: r.ts,
          seller: r.seller,
        })),
    };
    return result;
  });
  const chosen = scored.find((item): item is CredibleSideResult => Boolean(item));
  return chosen ?? null;
}

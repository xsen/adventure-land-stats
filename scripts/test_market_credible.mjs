import assert from "node:assert/strict";
import { computeCredibleSide, splitPriceClusters } from "../dist/market_credible.js";

const now = Date.now();

// Price-gap clustering separates a real cheap ask from troll billions.
const clusters = splitPriceClusters([
  { price: 43200 },
  { price: 10370696444 },
  { price: 10370696444 },
]);
assert.equal(clusters.length, 2, "3x gap splits ask clusters");
assert.equal(clusters[0][0].price, 43200);

// xmasshoes-like: two singleton clusters, no independent confirmation -> null.
const junk = computeCredibleSide(
  [
    { price: 43200, ts: now, seller: "merchBot" },
    { price: 10370696444, ts: now, seller: "Armir4" },
    { price: 10370696444, ts: now, seller: "Armir4" },
  ],
  { now, pickLowest: true, minSellersForDirect: 2, matchPrices: [] },
);
assert.equal(junk, null, "single-seller clusters without confirmation are rejected");

// Lower cluster confirmed by cross-server match; high cluster stays outlier, not deleted.
const confirmed = computeCredibleSide(
  [
    { price: 43200, ts: now, seller: "merchBot" },
    { price: 10370696444, ts: now, seller: "Armir4" },
    { price: 10370696444, ts: now, seller: "Armir4" },
  ],
  { now, pickLowest: true, minSellersForDirect: 2, matchPrices: [50000] },
);
assert.ok(confirmed, "low cluster confirmed by external match");
assert.equal(confirmed.price, 43200);
assert.equal(confirmed.sellers, 1);
assert.ok(confirmed.confirmedBy.includes("match"));
assert.ok(confirmed.outlierCount >= 2, "high troll cluster counted as outlier");

// Two independent sellers in one cluster (seller cap prevents multi-slot dominance).
const marketparcel = computeCredibleSide(
  [
    { price: 70000, ts: now, seller: "xikemerchant" },
    { price: 100000, ts: now, seller: "Manson" },
    { price: 100000, ts: now, seller: "Manson" },
  ],
  { now, pickLowest: true, minSellersForDirect: 2, matchPrices: [] },
);
assert.ok(marketparcel);
assert.equal(marketparcel.price, 70000, "weighted p35 stays near the lower credible seller");
assert.equal(marketparcel.sellers, 2);
assert.ok(marketparcel.confidence >= 0.5);

// Bids use highest confirmed cluster; high junk bid alone is not credible.
const junkBid = computeCredibleSide(
  [
    { price: 25000, ts: now, seller: "buyer" },
    { price: 99999999999, ts: now, seller: "troll" },
  ],
  { now, pickLowest: false, minSellersForDirect: 2, matchPrices: [] },
);
assert.equal(junkBid, null);
const confirmedBid = computeCredibleSide(
  [
    { price: 25000, ts: now, seller: "buyer" },
    { price: 99999999999, ts: now, seller: "troll" },
  ],
  { now, pickLowest: false, minSellersForDirect: 2, matchPrices: [30000] },
);
assert.ok(confirmedBid);
assert.equal(confirmedBid.price, 25000);

console.log("MARKET CREDIBLE OK");

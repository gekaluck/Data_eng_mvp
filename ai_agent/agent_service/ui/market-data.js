// Display labels only. Match Gold's coin_id, never price or a reused ticker.
import { records } from "./dom.js";
import { pct } from "./format.js";

const stableIds = new Set(["tether", "usd-coin", "usds", "ethena-usde", "multi-collateral-dai"]);

export function isStable(coin) {
  return stableIds.has(coin.coin_id);
}

// The breadth counts use unrounded moves. Keep their direction visible too.
export function changeLabel(value) {
  if (value && Math.abs(value) < 0.005) {
    const magnitude = Math.abs(value);
    if (magnitude < 0.0001) return value > 0 ? "↑ <0.0001%" : "↓ <0.0001%";
    return `${value > 0 ? "+" : "−"}${Number(magnitude.toFixed(4))}%`;
  }
  return pct(value);
}

export function changes(market, latest) {
  const rows = market.change ? records(market.change) : latest;
  return rows
    .map((coin) => ({
      ...coin,
      change: market.change ? coin.change_pct : coin.price_change_pct,
    }))
    // A single observation is not evidence of a flat price.
    .filter((c) => Number.isFinite(c.change) && (!market.change || c.first_date !== c.last_date))
    .sort((a, b) => b.change - a.change);
}

export function breakdown(latest, field) {
  const groups = {
    bitcoin: { label: "Bitcoin", color: "#285cea" },
    ethereum: { label: "Ethereum", color: "#8c67df" },
    stable: { label: "Stablecoins", color: "#09968b" },
    other: { label: "Other coins", color: "#b4c3d9" },
  };
  let total = 0;
  let count = 0;
  for (const coin of latest) {
    const value = coin[field];
    if (!Number.isFinite(value) || value < 0) continue;
    const group = isStable(coin) ? groups.stable
      : coin.coin_id === "bitcoin" ? groups.bitcoin
      : coin.coin_id === "ethereum" ? groups.ethereum : groups.other;
    group.value = (group.value ?? 0) + value;
    count++;
    total += value;
  }
  const parts = Object.values(groups).filter((g) => g.value !== undefined);
  return { parts, total: count ? total : null, count, stableValue: groups.stable.value };
}

export function capComparison(trend, size, total, anchor) {
  // Sparse series and changes to the top 20 can make the first day incomparable.
  const first = trend.find((r) => r.coins === size && r.market_cap_usd > 0);
  if (!first || first.snapshot_date === anchor || total === null) return null;
  return { date: first.snapshot_date, delta: (total / first.market_cap_usd - 1) * 100 };
}

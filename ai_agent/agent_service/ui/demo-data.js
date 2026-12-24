// Fixed price studies use exact calendar endpoints, independent of today's date.
import { money, shortDate } from "./format.js";

export function dollars(value) {
  if (value == null) return "n/a";
  return value.toLocaleString("en-US", {
    style: "currency", currency: "USD", maximumFractionDigits: value < 1 ? 6 : 2,
  });
}

export function percent(value) {
  return (value > 0 ? "+" : "") + value.toFixed(2) + "%";
}

const signedFigure = (label, value) =>
  ({ label, value: percent(value), tone: value < 0 ? "loss" : value > 0 ? "gain" : null });

// The counting example leads with a number taken from its rows, not from the answer text.
export function rankCount({ rows }) {
  const kept = rows.filter(([, before, after]) => before === after).map(([name]) => name);
  return { kept, figure: { label: "Coins that kept their rank", value: `${kept.length} of ${rows.length}` } };
}

// Why the volume chart shows a dash. The dates come from the rows, so new data can't
// leave a stale caption behind.
function missingVolume(points) {
  const days = points.filter((p) => p.volume == null).map((p) => shortDate(p.date));
  if (days.length === 1) {
    return `A dash marks missing volume. On ${days[0]}, Bitcoin’s price was available but its 24-hour volume was missing.`;
  }
  return days.length ? `A dash marks each of the ${days.length} days with missing volume.` : "";
}

export function priceStudy(key, data) {
  const compare = key === "compare";
  const { rows } = data;
  const first = rows[0], last = rows.at(-1);
  const change = (price, base) => (price / base - 1) * 100;
  const period = [first[0], last[0]];
  const points = [];
  for (const [date, value, extra] of rows) {
    if (value == null || (compare && extra == null)) continue;
    // The shared chart's optional dashed series is used for BTC here.
    points.push(compare
      ? { date, value: change(value, first[1]), average: change(extra, first[2]) }
      : { date, value, volume: extra });
  }
  const end = points.at(-1);
  if (compare) {
    const lead = end.value - end.average;
    const comparison = Math.abs(lead) < 0.005
      ? "Both returned the same percentage to two decimal places."
      : `${lead > 0 ? "ETH" : "BTC"} outperformed ${lead > 0 ? "BTC" : "ETH"} by ${Math.abs(lead).toFixed(2)} percentage points.`;
    return {
      figures: [signedFigure("ETH", end.value), signedFigure("BTC", end.average),
        { label: "Difference", value: `${Math.abs(lead).toFixed(2)} points` }],
      question: "How did Ethereum compare with Bitcoin over 60 days?",
      answer: `ETH returned ${percent(end.value)} and BTC returned ${percent(end.average)}. ${comparison}`,
      period, points, headers: ["Date", "ETH (USD)", "BTC (USD)"],
      title: "Price change from day one", labels: ["ETH", "BTC"],
      note: `Both series start at 0%. ${points.length} of 61 dates have prices for both coins. Returns use the first and last USD prices, 60 calendar days apart.`,
    };
  }
  if (key === "bitcoin") {
    const volumes = points.filter(p => p.volume != null);
    const peak = volumes.reduce((best, p) => !best || p.volume > best.volume ? p : best, null);
    const volumeSummary = peak
      ? `The highest recorded 24h volume was ${money(peak.volume)} on ${shortDate(peak.date)}.`
      : "No 24h volume was recorded.";
    return {
      figures: [signedFigure("45-day change", change(last[1], first[1])),
        { label: shortDate(first[0]), value: money(first[1]) }, { label: shortDate(last[0]), value: money(last[1]) }],
      question: "How did Bitcoin’s price and volume change over 45 days?",
      answer: `BTC went from ${money(first[1])} to ${money(last[1])} (${percent(change(last[1], first[1]))}). ${volumeSummary}`,
      period, points, headers: ["Date", "BTC price (USD)", "24h volume (USD)"],
      title: "Bitcoin price and trading volume", labels: ["BTC price (USD)"],
      note: `${points.length} of 46 dates have prices and ${volumes.length} have volume. Each bar shows the preceding 24 hours. ${missingVolume(points)}`.trim(),
    };
  }
  const low = points.reduce((a, b) => a.value <= b.value ? a : b);
  const high = points.reduce((a, b) => a.value >= b.value ? a : b);
  return {
    figures: [signedFigure("30-day change", change(last[1], first[1])),
      { label: shortDate(first[0]), value: dollars(first[1]) }, { label: shortDate(last[0]), value: dollars(last[1]) }],
    question: "How did Solana perform over 30 days?",
    answer: `SOL went from ${dollars(first[1])} to ${dollars(last[1])} (${percent(change(last[1], first[1]))}). Daily snapshots ranged from ${dollars(low.value)} on ${shortDate(low.date)} to ${dollars(high.value)} on ${shortDate(high.date)}.`,
    period, points, headers: ["Date", "SOL (USD)"],
    title: "Daily price in USD", labels: ["SOL"],
    note: `${points.length} of 31 dates have prices. The endpoints are 30 calendar days apart. Highs and lows reflect daily snapshots only.`,
  };
}

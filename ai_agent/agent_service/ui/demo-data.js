// Fixed price studies use exact calendar endpoints, independent of today's date.
import { shortDate } from "./format.js";

export function dollars(value) {
  if (value == null) return "n/a";
  return value.toLocaleString("en-US", {
    style: "currency", currency: "USD", maximumFractionDigits: value < 1 ? 6 : 2,
  });
}

export function percent(value) {
  return (value > 0 ? "+" : "") + value.toFixed(2) + "%";
}

export function priceStudy(key, data) {
  const compare = key === "compare";
  const { rows } = data;
  const first = rows[0], last = rows.at(-1);
  const change = (price, base) => (price / base - 1) * 100;
  const period = [first[0], last[0]];
  const points = [];
  for (const [date, value, btc] of rows) {
    if (value == null || (compare && btc == null)) continue;
    // The shared chart's optional dashed series is used for BTC here.
    points.push(compare
      ? { date, value: change(value, first[1]), average: change(btc, first[2]) }
      : { date, value });
  }
  const end = points.at(-1);
  if (compare) {
    const lead = end.value - end.average;
    const comparison = Math.abs(lead) < 0.005
      ? "Both returned the same percentage to two decimal places."
      : `${lead > 0 ? "ETH" : "BTC"} outperformed ${lead > 0 ? "BTC" : "ETH"} by ${Math.abs(lead).toFixed(2)} percentage points.`;
    return {
      question: "How did Ethereum compare with Bitcoin over 60 days?",
      answer: `ETH returned ${percent(end.value)} and BTC returned ${percent(end.average)}. ${comparison}`,
      period, points, headers: ["Date", "ETH (USD)", "BTC (USD)"],
      title: "Price change from day one", labels: ["ETH", "BTC"],
      note: `Both series start at 0%. ${points.length} of 61 dates have prices for both coins. Returns use the first and last USD prices, 60 calendar days apart.`,
    };
  }
  const low = points.reduce((a, b) => a.value <= b.value ? a : b);
  const high = points.reduce((a, b) => a.value >= b.value ? a : b);
  return {
    question: "How did Solana perform over 30 days?",
    answer: `SOL went from ${dollars(first[1])} to ${dollars(last[1])} (${percent(change(last[1], first[1]))}). Daily snapshots ranged from ${dollars(low.value)} on ${shortDate(low.date)} to ${dollars(high.value)} on ${shortDate(high.date)}.`,
    period, points, headers: ["Date", "SOL (USD)"],
    title: "Daily price in USD", labels: ["SOL"],
    note: `${points.length} of 31 dates have prices. The endpoints are 30 calendar days apart. Highs and lows reflect daily snapshots only.`,
  };
}

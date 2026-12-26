// The Market trends can tell us which dates they include, but not live pipeline health.
export function periodCoverage(market) {
  const index = market.market_trend.columns.indexOf("snapshot_date");
  const dates = new Set(market.market_trend.rows.map(row => row[index]));
  const first = [...dates].sort()[0];
  return {
    days: market.window_days,
    start: market.window_start, end: market.anchor_date,
    count: dates.size,
    first,
  };
}

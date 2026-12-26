// The Market page's data in the public demo: one saved copy, with every period cut from it.
// The local app has its own file with this name, which asks the live service (D084).
import { fetchJson } from "./dom.js";
import { periodStart } from "./market-data.js";

let saved = null;

function snapshot() {
  saved ??= fetchJson("market-snapshot.json").catch((error) => {
    saved = null; // so Try again asks again
    throw error;
  });
  return saved;
}

export async function loadMarket(days) {
  const { anchor_date, latest, windows } = await snapshot();
  return { window_days: days, anchor_date, latest, ...windows[days] };
}

export async function loadCoin(id, days) {
  const { anchor_date, coin_columns, coins } = await snapshot();
  const start = periodStart(anchor_date, days);
  return { trend: { columns: coin_columns, rows: coins[id].filter(([day]) => day >= start) } };
}

// Commentary is written on request by the live service, so this page has none.
export const commentary = { renderLatest() {}, renderWindow() {} };

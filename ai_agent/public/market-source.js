// Where the public Market page gets its data: the hosted service, which reads the newest Gold
// upload (D090). The local app has its own file with this name.
import { fetchJson } from "./dom.js";

export const loadMarket = (days) => fetchJson(`v1/views/market?window=${days}`);

export const loadCoin = (id, days) =>
  fetchJson(`v1/views/coin?coin=${encodeURIComponent(id)}&window=${days}`);

// Commentary is written on request by the local app, so this page has none.
export const commentary = { renderLatest() {}, renderWindow() {} };

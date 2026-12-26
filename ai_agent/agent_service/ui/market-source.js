// Where the Market page gets its data. The public demo has its own file with this name,
// which reads the hosted service and has no commentary (D090).
import { fetchJson } from "./dom.js";

export { commentary } from "./overview.js";

export const loadMarket = (days) => fetchJson(`/v1/views/market?window=${days}`);

export const loadCoin = (id, days) =>
  fetchJson(`/v1/views/coin?coin=${encodeURIComponent(id)}&window=${days}`);

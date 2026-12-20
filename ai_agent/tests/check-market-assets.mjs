// Opt-in local smoke check. Only reads the fixed latest view and the app's own SVGs.
// Run against the same checkout as the server, with Node 22.7+ and MCP running.
import { records } from "../agent_service/ui/dom.js";
import { assetColor, assetIcon } from "../agent_service/ui/market-data.js";

const port = Number(process.argv[2] ?? 8010);
if (!Number.isInteger(port) || port < 1 || port > 65535) throw Error("Expected a local agent port");
const base = `http://127.0.0.1:${port}`;
async function read(path) {
  const response = await fetch(base + path, { redirect: "error", signal: AbortSignal.timeout(25000) });
  if (!response.ok) throw Error(`${path} returned HTTP ${response.status}`);
  return response;
}

const market = await (await read("/v1/views/market?window=1")).json();
const coins = records(market.latest);
if (!coins.length) throw Error("Gold returned no latest snapshot rows");
const rows = await Promise.all(coins.map(async (coin) => {
  const icon = assetIcon(coin);
  const response = icon && await read(`/ui/coins/${icon}.svg`);
  const svg = Boolean(response?.headers.get("content-type")?.includes("image/svg+xml")
    && (await response.text()).includes("<svg"));
  return { id: coin.coin_id, symbol: coin.symbol, icon, svg, color: assetColor(coin) };
}));
console.table(rows);
const unique = (key) => new Set(rows.map((row) => row[key])).size;
const served = rows.filter((row) => row.svg).length;
console.log(`${market.anchor_date} · ${served}/${rows.length} logos served · ${unique("color")} distinct colors`);
for (const row of rows.filter((r) => !r.svg)) {
  console.error(`Missing local logo for ${row.id}`);
  process.exitCode = 1;
}
for (const field of ["id", "icon", "color"]) {
  if (unique(field) < rows.length) {
    console.error(`Repeated ${field} in the latest snapshot`);
    process.exitCode = 1;
  }
}

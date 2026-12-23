// Coverage figures for the About page, from the same runs the Data health page draws.

export function coverageFacts(view) {
  if (!view.first_date || !view.runs.length) return null;
  const days = (runs) => runs.reduce((sum, run) => sum + run.days, 0);
  const missing = view.runs.filter((run) => run.kind === "missing");
  const longest = missing.reduce((best, run) => (!best || run.days > best.days ? run : best), null);
  return {
    withData: days(view.runs.filter((run) => ["complete", "reduced", "partial"].includes(run.kind))),
    total: days(view.runs),
    first: view.first_date,
    latest: view.latest_date,
    gap: longest && { days: longest.days, start: longest.start, end: longest.end },
  };
}

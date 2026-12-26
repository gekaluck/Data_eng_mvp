// Remembers one thing in this browser: that the tour invitation was answered (D082).
// The standalone page has its own copy with its own key, in ai_agent/public/.

const KEY = "market-trace.tour.local.v1";
let answered = false; // covers this page load when storage is blocked

export function tourHandled() {
  if (answered) return true;
  try {
    return localStorage.getItem(KEY) === "1";
  } catch {
    return false;
  }
}

export function rememberTour() {
  answered = true;
  try {
    localStorage.setItem(KEY, "1");
  } catch {
    // Blocked storage only means the invitation returns after a reload.
  }
}

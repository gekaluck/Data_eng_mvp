// Remembers one thing in this browser: that the tour invitation was answered (D082).
// The only file on the public page that may use browser storage. A test enforces it.

const KEY = "market-trace.tour.public.v1";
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

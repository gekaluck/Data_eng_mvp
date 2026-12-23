// Answers saved in this browser, so a reload doesn't lose one that was paid for.
//
// Everything stays in localStorage on this machine. Reading never throws: data that is
// missing, corrupt or from another version is treated as absent.

const KEY = "lakehouse.ask.v1";
export const MAX_SAVED = 20;

function browserStorage() {
  try {
    return globalThis.localStorage;
  } catch {
    return null; // storage can be blocked by browser settings
  }
}

function isEntry(entry) {
  return Boolean(entry) && typeof entry.question === "string" && typeof entry.askedAt === "string"
    && Number.isFinite(entry.seconds) && Boolean(entry.data)
    && (typeof entry.data.answer === "string" || typeof entry.data.refusal_reason === "string");
}

// Newest first.
export function loadHistory(storage = browserStorage()) {
  try {
    const saved = JSON.parse(storage.getItem(KEY));
    return Array.isArray(saved) ? saved.filter(isEntry) : [];
  } catch {
    return [];
  }
}

// Returns whether the new answer was saved. When space runs out the oldest go first.
export function saveAnswer(entry, storage = browserStorage()) {
  let entries = [entry, ...loadHistory(storage)].slice(0, MAX_SAVED);
  while (entries.length) {
    try {
      storage.setItem(KEY, JSON.stringify(entries));
      return true;
    } catch {
      entries = entries.slice(0, -1);
    }
  }
  return false;
}

export function clearHistory(storage = browserStorage()) {
  try {
    storage.removeItem(KEY);
  } catch {
    // Nothing was stored, so there is nothing to clear.
  }
}

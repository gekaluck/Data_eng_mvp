// The guided tour: one card that points at the real page, which dims around the control being
// explained (D082, D083). Each entry point brings its own steps, so this file knows nothing
// about views, storage or the local service.
//
// A step is { kicker, icon, title, next, sides, end, enter(), find() }:
//   kicker   where on the page this is, in the card's header beside one of the ICONS
//   enter()  optional, runs when the step starts, e.g. to show a tab
//   find()   returns { node, text, show(node) } for what is on the page right now. It runs
//            every frame, so a slow view or a redrawn chart is picked up when it appears.
//            show() makes a temporary change and returns the function that undoes it.
//            "anchor" is what the callout sits beside, when that isn't the node itself.
//            "corner" is where the callout goes when no side has room: "left", or right.
//            "from" is something above the node that the text mentions, kept in view too.
//            All three stay lit while the rest of the page is dimmed.
//   sides    where the callout may sit, best first; "end" lines it up with the target's bottom

import { el } from "./dom.js";

const GAP = 16; // includes the 8px the highlight reaches past its target
const EDGE = 8;
const PHONE = "(max-width: 48rem)";
const FOCUSABLE = 'a[href], button:not(:disabled), select, textarea, input, summary, [tabindex="0"]';

const SVG_NS = "http://www.w3.org/2000/svg";
const ICONS = {
  ask: "M4 5h16v11h-9l-5 4v-4H4z",
  list: "M4 6h2M10 6h10M4 12h2M10 12h10M4 18h2M10 18h10",
  answer: "M5 13l4.5 4.5L19 7",
  chart: "M3 17l6-6 4 4 8-9",
  bars: "M5 20v-9M12 20V4M19 20v-6",
  calendar: "M4 6h16v14H4zM4 11h16M8 3v5M16 3v5",
  code: "M8 7l-5 5 5 5M16 7l5 5-5 5",
  story: "M12 7v13M12 7C10 5 7 4 3 4v13c4 0 7 1 9 3 2-2 5-3 9-3V4c-4 0-7 1-9 3",
  close: "M6 6l12 12M18 6L6 18",
};

function icon(name) {
  const svg = document.createElementNS(SVG_NS, "svg");
  svg.setAttribute("viewBox", "0 0 24 24");
  svg.setAttribute("aria-hidden", "true");
  const path = document.createElementNS(SVG_NS, "path");
  path.setAttribute("d", ICONS[name]);
  svg.append(path);
  return svg;
}

const clamp = (value, low, high) => Math.max(low, Math.min(value, high));

// The first match that is on screen in some form. Hidden views and pickers have no boxes.
export function visible(selector) {
  return [...document.querySelectorAll(selector)].find((node) => node.getClientRects().length) ?? null;
}

// The first side with room for the callout, or null.
export function besideTarget(target, size, bounds, sides, end = false) {
  const left = clamp(target.left, bounds.left, bounds.right - size.width);
  const top = clamp(end ? target.bottom - size.height : target.top, bounds.top, bounds.bottom - size.height);
  const spots = {
    right: { left: target.right + GAP, top },
    left: { left: target.left - GAP - size.width, top },
    below: { left, top: target.bottom + GAP },
    above: { left, top: target.top - GAP - size.height },
  };
  for (const side of sides) {
    const spot = spots[side];
    if (spot.left >= bounds.left && spot.left + size.width <= bounds.right
      && spot.top >= bounds.top && spot.top + size.height <= bounds.bottom) return spot;
  }
  return null;
}

// A phone gets a panel along the bottom. It moves to the top only when it would cover the
// target and there is room above.
export function phonePanel(target, size, bounds) {
  const bottom = bounds.bottom - size.height;
  const covered = target.bottom > bottom - GAP;
  const roomAbove = target.top - GAP - size.height >= bounds.top;
  return { left: bounds.left, top: covered && roomAbove ? bounds.top : bottom };
}

// The part of the page to keep lit: everything the step mentions, in one box that stops at
// "ceiling", the bottom of the pinned header.
export function litArea(boxes, ceiling, pad = 6) {
  const left = Math.min(...boxes.map((box) => box.left)) - pad;
  const top = Math.max(ceiling, Math.min(...boxes.map((box) => box.top)) - pad);
  return {
    left, top,
    width: Math.max(...boxes.map((box) => box.right)) + pad - left,
    height: Math.max(0, Math.max(...boxes.map((box) => box.bottom)) + pad - top),
  };
}

let stopCurrent = null;

/**
 * keeps: selector for controls that change the example without leaving the tour
 * home(): put the starting view back; reroute(): follow a link to the address already open
 * opener: gets keyboard focus back at the end
 */
export function startTour({ steps, extension, opener, keeps, home, reroute }) {
  stopCurrent?.(true);
  const startScroll = window.scrollY;
  const phone = window.matchMedia(PHONE);
  const calm = window.matchMedia("(prefers-reduced-motion: reduce)");
  const masthead = document.querySelector(".masthead");

  const callout = el("div", "tour");
  callout.setAttribute("role", "dialog");
  callout.setAttribute("aria-labelledby", "tour-title");
  callout.setAttribute("aria-describedby", "tour-text");
  // Keyboard focus stays on Next, so the new step is announced from here.
  const words = el("div");
  words.setAttribute("aria-live", "polite");
  words.setAttribute("aria-atomic", "true");
  const band = el("div", "tour-band");
  const badge = el("span", "tour-icon");
  const kicker = el("p", "tour-kicker");
  const count = el("p", "tour-count");
  band.append(badge, kicker, count);
  const title = el("h2");
  title.id = "tour-title";
  const text = el("p", "tour-text");
  text.id = "tour-text";
  words.append(band, title, text);
  const button = (parent, className, label, onClick) => {
    const node = el("button", className, label);
    node.type = "button";
    node.addEventListener("click", onClick);
    parent.append(node);
    return node;
  };
  callout.append(words);
  const close = button(callout, "tour-close", null, () => stop(true));
  close.setAttribute("aria-label", "Skip tour");
  close.append(icon("close"));
  const progress = el("div", "tour-progress");
  function addDot(step, i) {
    const dot = button(progress, "tour-dot", null, () => go(i));
    dot.setAttribute("aria-label", `Go to step ${i + 1}: ${step.title}`);
    return dot;
  }
  const dots = steps.map(addDot);
  const introLength = steps.length;
  // Add the extra steps only on request. Back and the progress dots then use the full list.
  const more = extension && button(callout, "tour-more", extension.label, () => {
    steps = steps.concat(extension.steps);
    for (const step of extension.steps) dots.push(addDot(step, dots.length));
    go(index + 1);
  });
  const actions = el("div", "tour-actions");
  const back = button(actions, "tour-back", "Back", () => go(index - 1));
  const next = button(actions, "tour-next", "Next", () => (index === steps.length - 1 ? stop(true) : go(index + 1)));
  callout.append(progress, actions);

  // Its shadow is the dimming, so the page beneath stays usable.
  const light = el("div", "tour-light");

  let index = -1;
  let target = null;
  let found = null;
  let undo = null;
  let frame = 0;
  let width = window.innerWidth;
  let kept = false;

  // What the reader can see: the window, less the bar while it is pinned.
  function bounds() {
    const pinned = getComputedStyle(masthead).position === "sticky";
    return {
      left: EDGE, right: document.documentElement.clientWidth - EDGE,
      top: (pinned ? masthead.getBoundingClientRect().bottom : 0) + EDGE,
      bottom: window.innerHeight - EDGE,
    };
  }

  function spot() {
    const box = target.getBoundingClientRect();
    const anchor = found.anchor?.getBoundingClientRect() ?? box;
    const size = { width: callout.offsetWidth, height: callout.offsetHeight };
    const area = bounds();
    const { sides = ["below", "above", "right", "left"], end } = steps[index];
    const beside = phone.matches ? phonePanel(box, size, area) : besideTarget(anchor, size, area, sides, end);
    // A target too large to sit beside, such as a long query, is covered at one corner.
    const corner = {
      left: found.corner === "left" ? area.left : area.right - size.width,
      top: area.bottom - size.height,
    };
    return { box, size, area, beside, at: beside ?? corner };
  }

  function position() {
    const { at, area } = spot();
    callout.style.left = `${at.left}px`;
    callout.style.top = `${at.top}px`;
    const boxes = [found.node, found.anchor, found.from].filter(Boolean).map((node) => node.getBoundingClientRect());
    for (const [side, value] of Object.entries(litArea(boxes, area.top - EDGE + 2))) light.style[side] = `${value}px`;
  }

  // Scroll only when the target and the callout don't already fit on screen together.
  function reveal() {
    // Room to bring something at the end of the page up from behind the callout.
    document.body.style.paddingBottom = `${callout.offsetHeight + 2 * GAP}px`;
    const { box, size, area, beside } = spot();
    const top = Math.min(box.top, found.from?.getBoundingClientRect().top ?? box.top);
    const inView = top >= area.top && box.bottom <= area.bottom;
    const clear = !phone.matches || box.bottom <= area.bottom - size.height - GAP;
    if (inView && beside && clear) return;
    window.scrollTo({
      top: window.scrollY + top - area.top - EDGE,
      behavior: calm.matches ? "instant" : "smooth",
    });
  }

  function release() {
    undo?.();
    undo = null;
    target = null;
  }

  function update() {
    found = steps[index].find();
    if (text.textContent !== found.text) text.textContent = found.text;
    if (found.node !== target) {
      release();
      target = found.node;
      undo = found.show?.(target) ?? null;
      reveal();
    }
    position();
  }

  function tick() {
    update();
    frame = requestAnimationFrame(tick);
  }

  function go(to) {
    const focused = document.activeElement;
    release();
    index = to;
    const step = steps[index];
    step.enter?.();
    const last = index === steps.length - 1;
    badge.replaceChildren(icon(step.icon));
    kicker.textContent = step.kicker;
    count.textContent = `Step ${index + 1} of ${steps.length}`;
    title.textContent = step.title;
    back.hidden = index === 0;
    if (more) more.hidden = !last || steps.length !== introLength;
    dots.forEach((dot, i) => {
      if (i === index) dot.setAttribute("aria-current", "step");
      else dot.removeAttribute("aria-current");
    });
    next.textContent = last ? "Finish" : step.next ?? "Next";
    if (callout.contains(focused) && !focused.getClientRects().length) next.focus({ preventScroll: true });
    update();
    if (!calm.matches) callout.animate([{ opacity: 0 }, { opacity: 1 }], { duration: 160 });
  }

  // restore: put the page back as it was. Someone who went elsewhere keeps where they went.
  function stop(restore) {
    cancelAnimationFrame(frame);
    listeners.abort();
    release();
    callout.remove();
    light.remove();
    document.body.style.paddingBottom = "";
    stopCurrent = null;
    if (!restore) return;
    home?.();
    window.scrollTo({ top: startScroll, behavior: "instant" });
    opener.focus({ preventScroll: true });
  }

  const listeners = new AbortController();
  const listen = (on, type, handler, capture = false) =>
    on.addEventListener(type, handler, { signal: listeners.signal, capture });

  listen(document, "click", (event) => {
    const link = event.target.closest?.("a[href^='#']");
    if (!link) return;
    if (keeps && link.matches(keeps)) {
      kept = link.hash !== location.hash;
      return;
    }
    stop(false);
    // The address already says this, so no hashchange follows and the page must be told.
    if (link.hash === location.hash) reroute?.();
  }, true);
  listen(document, "change", (event) => { if (keeps && event.target.matches(keeps)) kept = true; }, true);
  listen(window, "hashchange", () => {
    if (kept) kept = false;
    else stop(false); // the browser's Back or Forward
  });
  // Phones change height as their toolbars hide; only a new width needs another look.
  listen(window, "resize", () => {
    if (window.innerWidth === width || !target) return;
    width = window.innerWidth;
    reveal();
  });
  listen(document, "keydown", (event) => {
    if (document.querySelector("dialog[open]")) return;
    if (event.key === "Escape") { stop(true); return; }
    // Only from the card: a chart or the question box needs its own arrow keys.
    const step = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
    if (step && callout.contains(document.activeElement)) {
      event.preventDefault();
      if (steps[index + step]) go(index + step);
      return;
    }
    if (event.key !== "Tab" || !target) return;
    // The callout is last in the page. Tab goes on to the highlighted control, and
    // Shift+Tab from there comes back. Everything else keeps its normal order.
    const usable = (node) => node.matches(FOCUSABLE) && node.getClientRects().length;
    const inTarget = [target, ...target.querySelectorAll("*")].filter(usable);
    const inCallout = [...callout.querySelectorAll("button")].filter(usable);
    const active = document.activeElement;
    let to = null;
    if (!event.shiftKey && active === inCallout.at(-1)) to = inTarget[0];
    if (event.shiftKey && active === inTarget[0]) to = inCallout.at(-1);
    if (!to) return;
    event.preventDefault();
    to.focus({ preventScroll: true });
  });

  stopCurrent = stop;
  document.body.append(light, callout);
  go(0);
  next.focus({ preventScroll: true });
  frame = requestAnimationFrame(tick);
}

// The header button always replays the tour. The invitation shows until it is answered once.
export function setUpTour({ invitation, handled, remember, start }) {
  const opener = document.getElementById("tour-button");
  let invite = null;
  const answer = () => {
    remember();
    invite?.remove();
    invite = null;
  };
  const begin = () => { answer(); start(opener); };
  opener.hidden = false;
  opener.addEventListener("click", begin);
  if (handled()) return;

  invite = el("aside", "tour-invite");
  invite.setAttribute("aria-label", "Tour invitation");
  const words = el("p");
  words.append(el("strong", null, "New to Market Trace?"), ` ${invitation}`);
  const yes = el("button", "tour-next", "Take a tour");
  const no = el("button", "tour-quiet", "No thanks");
  yes.type = no.type = "button";
  yes.addEventListener("click", begin);
  no.addEventListener("click", () => { answer(); opener.focus({ preventScroll: true }); });
  const buttons = el("div", "tour-actions");
  buttons.append(yes, no);
  invite.append(words, buttons);
  document.querySelector(".masthead").after(invite);
}

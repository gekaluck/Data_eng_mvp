// Relative asset URLs and hash links work even under a portfolio subdirectory.
import { showDemo } from "./demo.js";

const share = document.getElementById("share");
const caption = share.querySelector("span");
let reset;
function route() {
  const params = new URLSearchParams(location.hash.split("?")[1]);
  if (!params.has("example")) params.set("example", "bitcoin");
  caption.textContent = "Copy example link";
  return showDemo(params);
}

share.hidden = !navigator.clipboard?.writeText;
share.addEventListener("click", async () => {
  // Only copy the selected example, never query parameters from the incoming URL.
  const active = document.querySelector(".demo-dates [aria-current]")
    ?? document.querySelector(".demo-list [aria-current]");
  if (!active) return;
  try {
    const url = new URL(active.hash, location.href);
    url.search = "";
    await navigator.clipboard.writeText(url.href);
    caption.textContent = "Link copied";
  } catch {
    caption.textContent = "Copy the address bar URL";
  }
  clearTimeout(reset);
  reset = setTimeout(() => { caption.textContent = "Copy example link"; }, 2500);
});
// About is a jump within the page. The address keeps the selected example, so a reload,
// Back and Copy example link all still point at it.
function showAbout() {
  const heading = document.getElementById("story-title");
  document.getElementById("about").scrollIntoView({ block: "start" });
  heading.focus({ preventScroll: true });
}
document.getElementById("about-link").addEventListener("click", (event) => {
  event.preventDefault();
  showAbout();
});
window.addEventListener("hashchange", () => {
  if (location.hash === "#about") { showAbout(); return; }
  route();
  // Keep the new question visible after switching from a long table on mobile.
  const layout = document.querySelector(".demo-layout");
  if (layout.getBoundingClientRect().top < 0) layout.scrollIntoView({ block: "start" });
});
const ready = route();
// A direct link to #about waits for the example above it, which changes the page's height.
if (location.hash === "#about") ready.then(() => requestAnimationFrame(() => requestAnimationFrame(showAbout)));

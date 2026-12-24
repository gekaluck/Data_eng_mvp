// Relative asset URLs and hash links work even under a portfolio subdirectory.
import { showDemo } from "./demo.js";

const share = document.getElementById("share");
const caption = share.querySelector("span");
let reset;
function route() {
  const params = new URLSearchParams(location.hash.split("?")[1]);
  if (!params.has("example")) params.set("example", "bitcoin");
  caption.textContent = "Copy example link";
  showDemo(params);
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
window.addEventListener("hashchange", () => {
  route();
  // Keep the new question visible after switching from a long table on mobile.
  const layout = document.querySelector(".demo-layout");
  if (layout.getBoundingClientRect().top < 0) layout.scrollIntoView({ block: "start" });
});
route();

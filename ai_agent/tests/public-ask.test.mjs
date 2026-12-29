// Run with node --test ai_agent/tests/public-ask.test.mjs (Node 22.7+).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { load } from "./packaged-site.mjs";

// Just enough of the Ask page to run its scripts. Each selector always gives the same node.
let scrolls = 0;
function fakeNode() {
  const found = new Map();
  const node = {
    children: [], handlers: {}, dataset: {}, style: {}, attributes: {}, hidden: false, value: "", textContent: "",
    className: "", clientWidth: 600, offsetWidth: 100, offsetHeight: 40,
    classList: { add: (name) => { node.className += ` ${name}`; }, remove() {}, toggle() {} },
    get childElementCount() { return node.children.length; },
    matches: (selector) => node.className.split(" ").includes(selector.slice(1)),
    querySelector(selector) { if (!found.has(selector)) found.set(selector, fakeNode()); return found.get(selector); },
    setAttribute(name, value) { node.attributes[name] = String(value); },
    removeAttribute(name) { delete node.attributes[name]; },
    addEventListener(name, handler) { node.handlers[name] = handler; },
    append(...items) { node.children.push(...items); }, prepend() {},
    appendChild(item) { node.children.push(item); return item; },
    replaceChildren(...items) { node.children = items; },
    getBoundingClientRect: () => ({ left: 0, top: 0, width: 600, height: 200 }),
    scrollIntoView() { scrolls += 1; }, focus() { document.activeElement = node; },
  };
  return node;
}
globalThis.document = Object.assign(fakeNode(), { createElement: fakeNode, createElementNS: fakeNode, activeElement: null });
globalThis.matchMedia = () => ({ matches: true });
globalThis.ResizeObserver = class { observe() {} disconnect() {} };

const saved = JSON.parse(readFileSync(new URL("../public/ask-recordings.json", import.meta.url), "utf8"));
let recordingsWork = false;
let answer; // resolves the visitor's question
const reply = (body) => ({ ok: true, status: 200, json: async () => body });
globalThis.fetch = async (url) => {
  if (url === "v1/questions") return new Promise((resolve) => { answer = () => resolve(reply({ outcome: "failed" })); });
  if (url === "ask-recordings.json" && recordingsWork) return reply(saved);
  throw new Error("offline");
};
const { showAsk } = await load("public-ask.js");
const settle = () => new Promise((resolve) => setTimeout(resolve, 5));
const examples = document.querySelector(".try-examples");
const form = document.querySelector("#ask .composer");
const box = form.querySelector("input");
const ask = (question) => { box.value = question; box.focus(); form.handlers.submit({ preventDefault() {} }); };

test("the examples come back after a failed load, and the box works meanwhile", async () => {
  await showAsk(new URLSearchParams());
  assert.equal(examples.hidden, true);
  assert.ok(form.handlers.submit);
  recordingsWork = true;
  await showAsk(new URLSearchParams());
  assert.equal(examples.hidden, false);
  assert.ok(examples.querySelector(".example-cards").children.length >= 4);
  const entry = document.querySelector("#ask .entry");
  assert.match(entry.querySelector(".answer-kind").textContent, /^Recorded AI answer/);
  const children = entry.querySelector(".reply").children;
  assert.equal(children[0].className, "headline");
  assert.ok(children.some(child => child.className === "evidence"));
});

test("an arriving answer comes into view, unless the visitor is typing the next question", async () => {
  ask("first");
  scrolls = 0;
  answer();
  await settle();
  assert.equal(scrolls, 1);

  ask("second");
  box.value = "a new thought";
  scrolls = 0;
  answer();
  await settle();
  assert.equal(scrolls, 0);
});

test("cards date their previews and draw separate SVG marks across gaps", async () => {
  const { drawCards } = await load("example-cards.js");
  const bitcoin = structuredClone(saved.bitcoin);
  bitcoin.data.result_rows.splice(1, 5);
  const list = fakeNode();
  drawCards(list, { bitcoin }, () => {});
  const card = list.children[0];
  assert.equal(card.children.at(-1).textContent, "Recorded Dec 24, 2026");
  const svg = card.children[2].children.at(-1);
  assert.equal(svg.children.length, 2);
  assert.equal(svg.children[0].attributes.cx, "2.0");
  assert.match(svg.children[1].attributes.points, /^55\.5,/);
});

"use strict";

// Runs admin/static/app.js against a few fake elements and prints what each scenario observed.
// It covers behavior that needs no layout; the real page is covered by admin/e2e.
const fs = require("node:fs");
const vm = require("node:vm");

class FakeElement {
  constructor({ dataset = {}, classes = [], found = {}, ...props } = {}) {
    Object.assign(this, { dataset, found, hidden: false, listeners: {}, attributes: {}, ...props });
    const names = new Set(classes);
    this.classList = {
      contains: (name) => names.has(name),
      toggle: (name, on) => { if (on) names.add(name); else names.delete(name); },
    };
  }
  setAttribute(name, value) { this.attributes[name] = value; }
  addEventListener(type, listener) { (this.listeners[type] ||= []).push(listener); }
  dispatchEvent(event) { (this.listeners[event.type] || []).forEach((listener) => listener(event)); }
  querySelector(selector) { return [].concat(this.found[selector] ?? [])[0] ?? null; }
  querySelectorAll(selector) { return [].concat(this.found[selector] ?? []); }
  closest() { return this.parent; }
  focus() {}
}

function load(found, fetch) {
  const document = new FakeElement({ found });
  vm.runInNewContext(fs.readFileSync(process.argv[2], "utf8"), {
    document, fetch, Event, URLSearchParams, AbortController, setTimeout: () => 0,
    location: { search: "" }, history: { replaceState() {} },
  });
  document.dispatchEvent({ type: "DOMContentLoaded" });
}

const settle = () => new Promise((resolve) => { setImmediate(resolve); });
const click = (element) => element.dispatchEvent({ type: "click", button: 0, preventDefault() {} });

// The browser stores a response's cookie on arrival, unless the request was aborted before.
function filterPage() {
  const warn = new FakeElement({ hidden: true });
  const chips = ["herren_1", "damen"].map((team) => new FakeElement({ dataset: { team } }));
  const nav = new FakeElement({ dataset: { filterUrl: "/filter", csrf: "t" }, found: { "a.chip[data-team]": chips } });
  const page = { warn, chips, requests: [], cookie: null };
  load({ "nav.chips[data-filter-url]": nav, "[data-save-failed]": warn }, (_url, { body, signal }) =>
    new Promise((resolve, reject) => {
      signal?.addEventListener("abort", () => reject(new Error("aborted")));
      page.requests.push((status) => {
        if (signal?.aborted) return;
        if (status === 204) page.cookie = body.get("teams");
        resolve({ status, ok: status >= 200 && status < 300 });
      });
    }));
  return page;
}

const scenarios = {
  async answersOutOfOrder() {
    const page = filterPage();
    page.chips.forEach(click);
    page.requests[1](204);
    page.requests[0](204);
    await settle();
    return { cookie: page.cookie, warned: !page.warn.hidden };
  },
  async redirectedToLogin() {
    const page = filterPage();
    click(page.chips[0]);
    page.requests[0](200); // fetch follows the redirect and reports the login page
    await settle();
    return { warned: !page.warn.hidden };
  },
  async savedAfterAFailure() {
    const page = filterPage();
    click(page.chips[0]);
    page.requests[0](503);
    await settle();
    const warned = [!page.warn.hidden];
    click(page.chips[1]);
    page.requests[1](204);
    await settle();
    return { warned: [...warned, !page.warn.hidden] };
  },
  async chipState() {
    const page = filterPage();
    click(page.chips[0]);
    return page.chips.map((chip) => chip.attributes);
  },
  async internalGame() {
    const chips = ["herren_1", "masters"].map((team) => new FakeElement({ dataset: { team }, classes: ["on"] }));
    const game = new FakeElement({ dataset: { team: "herren_1 masters" } });
    const nav = new FakeElement({ dataset: { filterUrl: "/filter", csrf: "t" }, found: { "a.chip[data-team]": chips } });
    load({ "nav.chips[data-filter-url]": nav, "li[data-team]": game }, () => new Promise(() => {}));
    return chips.map((chip) => { click(chip); return game.hidden; });
  },
  async mapsLink() {
    const input = new FakeElement({ value: "" });
    const link = new FakeElement({ hidden: true, dataset: { mapsBase: "https://maps.example/?query=" } });
    const form = new FakeElement({ found: {
      "input[name=all_day]": new FakeElement({ checked: false }),
      "input[name=multi_day]": new FakeElement({ checked: false }),
      "input[name=location]": input,
      "a[data-maps-base]": link,
    } });
    const pick = new FakeElement({ dataset: { place: "Bad \"A\" & Co" }, parent: form });
    load({ "form.event-form": form, "button[data-place]": pick });
    const seen = [];
    const note = () => seen.push([link.hidden, link.href ?? null]);
    click(pick);
    note();
    for (const value of ["Müllerstraße 1", "  "]) {
      input.value = value;
      input.dispatchEvent(new Event("input"));
      note();
    }
    return seen;
  },
};

scenarios[process.argv[3]]().then((result) => console.log(JSON.stringify(result)));

// The page: what is selected, the controls, the URL, and the table.
// Names come from strangers: always textContent, never innerHTML.

import { align, pick, stats, transform } from "./transform.js";
import { drawChart, formatDay } from "./chart.js";

const $ = (id) => document.getElementById(id);
const DAY_MS = 86400e3;
const MAX_ENTITIES = 16;    // 8 colours, solid then dashed
const COLOURS = 8;
const TOP_SIZES = [3, 5, 10, 15];

const KINDS = {
  user: { one: "User", many: "users", path: "users" },
  uni: { one: "University", many: "universities", path: "affiliations" },
  country: { one: "Country", many: "countries", path: "countries" },
};
const RANGES = { "1m": ["1M", 30], "3m": ["3M", 91], "6m": ["6M", 182], "1y": ["1Y", 365], "3y": ["3Y", 1095], all: ["All", null] };
const METRICS = {
  score: { name: "Score", unit: "Points" },
  rank: { name: "Rank", unit: "Places" },
  num_users: { name: "User count", unit: "Users" },
  num_affiliations: { name: "University count", unit: "Universities" },
};
const VIEWS = { value: "values", change: "change", week: "gain per week", gap: "gap" };

const state = {
  entities: [],             // {id, kind, slug, name, slot, hidden, data}
  metric: "score", list: "global", view: "value", ref: null, log: false,
  range: "1y", from: null, to: null,        // from/to (days) only when range is "custom"
  topN: 5,
  // {kind, list, starter} while the selection is exactly the top N of a list. The
  // starter is what an empty visit shows: it follows the chosen ranklist, and the
  // first pick replaces it.
  top: null,
};
let meta = { lists: { user: [], uni: [], country: [] }, latest: null };
let chart = null;

// ---- data ------------------------------------------------------------------

async function get(path) {
  const response = await fetch(path);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw Object.assign(new Error(body.error || "The server had a problem."), { status: response.status });
  return body;
}

const listName = (id) => Object.values(meta.lists).flat().find((l) => l.id === id)?.name ?? id;
const latestDay = () => Math.floor((meta.latest ?? Date.now() / 1000) / 86400);

function notice(text) {
  $("notice").textContent = text ?? "";
  $("notice").hidden = !text;
}

/** Add entities ({kind, slug, name?}) and load their history. `top`: see state.top. */
async function add(found, top = null) {
  if (!top && state.top?.starter) state.entities = [];
  state.top = top;
  notice(null);
  const fresh = found.filter((f) => !state.entities.some((e) => e.id === `${f.kind}:${f.slug}`));
  const room = MAX_ENTITIES - state.entities.length;
  if (fresh.length > room) notice(`The chart holds ${MAX_ENTITIES} at a time. Remove some to add more.`);
  const added = fresh.slice(0, room).map(({ kind, slug, name }) => {
    const taken = new Set(state.entities.map((e) => e.slot));
    let slot = 0;
    while (taken.has(slot)) slot++;         // a colour stays with its entity until that is removed
    const entity = { id: `${kind}:${slug}`, kind, slug, name: name ?? slug, slot, hidden: false, data: null };
    state.entities.push(entity);
    return entity;
  });
  render();
  const problems = [];
  await Promise.all(added.map(async (entity) => {
    try {
      entity.data = await get(`/api/history/${entity.kind}/${encodeURIComponent(entity.slug)}`);
      entity.name = entity.data.name;
    } catch (e) {
      state.entities = state.entities.filter((x) => x !== entity);
      problems.push(e.status === 404
        ? `No ${KINDS[entity.kind].one.toLowerCase()} here has the address “${entity.slug}”.`
        : `Couldn't load ${entity.name}. ${e.status ? e.message : "Check your connection and try again."}`);
    }
  }));
  if (problems.length) notice(problems.join(" "));
  render();
}

function remove(entity) {
  state.entities = state.entities.filter((e) => e !== entity);
  if (state.top?.starter) notice(null);
  state.top = null;
  render();
}

let topTurn = 0;
/** Show the top N of a ranklist: instead of an earlier top N, else next to what is there. */
async function showTop(kind, list, starter = false) {
  const turn = ++topTurn;
  let results;
  try {
    ({ results } = await get(`/api/top/${kind}/${encodeURIComponent(list)}?n=${state.topN}`));
  } catch (e) {
    if (turn === topTurn) { notice(`Couldn't load that list. ${e.status ? e.message : "Check your connection and try again."}`); render(); }
    return;
  }
  if (turn !== topTurn) return;                                 // another list or size was chosen since
  if (starter && !state.top && state.entities.length) return;   // someone was picked since
  if (!state.top && state.entities.length) return add(results);
  // Whoever is in both keeps their line and colour.
  const wanted = new Set(results.map((r) => `${r.kind}:${r.slug}`));
  state.entities = state.entities.filter((e) => wanted.has(e.id));
  state.list = list;
  const loading = add(results, { kind, list, starter });
  if (starter) notice(`Showing the top ${results.length} in ${list === "global" ? "the world" : listName(list)}. Your first pick replaces them.`);
  await loading;
}

// ---- URL -------------------------------------------------------------------

const isoDay = (day) => new Date(day * DAY_MS).toISOString().slice(0, 10);
const parseDay = (text) => {
  const ms = Date.parse(`${text}T00:00:00Z`);
  return Number.isNaN(ms) ? null : ms / DAY_MS;
};

function writeUrl() {
  const p = new URLSearchParams();
  const starter = state.top?.starter;
  if (!starter) p.set("e", state.entities.map((e) => e.id).join(","));
  if (state.metric !== "score") p.set("m", state.metric);
  if ((state.metric === "rank" || starter) && state.list !== "global") p.set("l", state.list);
  if (starter && state.topN !== 5) p.set("n", state.topN);
  if (state.view !== "value") p.set("v", state.view);
  if (state.view === "gap" && state.ref) p.set("ref", state.ref);
  if (state.range === "custom") { p.set("from", isoDay(state.from)); p.set("to", isoDay(state.to)); }
  else if (state.range !== "1y") p.set("r", state.range);
  if (state.log) p.set("log", "1");
  const query = p.toString().replaceAll("%3A", ":").replaceAll("%2C", ",");
  history.replaceState(null, "", query ? `?${query}` : location.pathname);
}

/** Apply the URL to `state`; returns the entities it names, or null for none given. */
function readUrl() {
  const p = new URLSearchParams(location.search);
  if (p.get("m") in METRICS) state.metric = p.get("m");
  if (p.get("l")) state.list = p.get("l");
  if (TOP_SIZES.includes(Number(p.get("n")))) state.topN = Number(p.get("n"));
  if (p.get("v") in VIEWS) state.view = p.get("v");
  state.ref = p.get("ref");
  state.log = p.get("log") === "1";
  if (p.get("r") in RANGES) state.range = p.get("r");
  const from = parseDay(p.get("from")), to = parseDay(p.get("to"));
  if (from !== null && to !== null && from < to) Object.assign(state, { range: "custom", from, to });
  if (!p.has("e")) return null;
  return p.get("e").split(",").map((id) => {
    const cut = id.indexOf(":");
    return { kind: id.slice(0, cut), slug: id.slice(cut + 1) };
  }).filter((e) => Object.hasOwn(KINDS, e.kind) && e.slug);
}

// ---- drawing ---------------------------------------------------------------

/** The chosen period in days. "All" starts where the chosen metric does, not the account. */
function currentRange(allSeries) {
  if (state.range === "custom") return { from: state.from, to: state.to };
  const to = latestDay(), length = RANGES[state.range][1];
  if (length !== null) return { from: to - length, to };
  return { from: Math.min(to - 1, ...allSeries.map((s) => s.days[0] ?? to)), to };
}

/** Two selected accounts with one name are told apart by slug. */
function label(entity) {
  const twins = state.entities.filter((e) => e.name.toLowerCase() === entity.name.toLowerCase());
  return twins.length > 1 ? `${entity.name} (${entity.slug})` : entity.name;
}

const number = new Intl.NumberFormat("en", { maximumFractionDigits: 1 });
const signedNumber = new Intl.NumberFormat("en", { maximumFractionDigits: 1, signDisplay: "exceptZero" });

function chartTitle(reference, from, plotted) {
  const { name, unit } = METRICS[state.metric];
  const rank = state.metric === "rank", where = rank ? ` in ${listName(state.list)}` : "";
  if (state.view === "change") {
    const late = plotted.some((r) => r.view.days[0] > from + 7) ? ", or since first seen" : "";
    return `${rank ? "Places climbed" : `${unit} gained`}${where} since ${formatDay(from)}${late}`;
  }
  if (state.view === "week") return `${rank ? "Places climbed" : `${unit} gained`} per week${where}`;
  if (state.view === "gap") return `${unit} ahead of ${reference}${where}`;
  return `${name}${where}`;
}

let queued = false;
function render() {
  if (queued) return;
  queued = true;
  requestAnimationFrame(() => { queued = false; draw(); });
}

function draw() {
  const loaded = state.entities.filter((e) => e.data);
  const waiting = loaded.length < state.entities.length;
  document.querySelector("figure").classList.toggle("loading", waiting);
  syncControls(loaded);
  if (!waiting) writeUrl();

  const rank = state.metric === "rank";
  const picked = loaded.map((entity) => ({ entity, series: pick(entity.data, state.metric, state.list) }));
  const { from, to } = currentRange(picked.map((r) => r.series));
  $("from").value = isoDay(from);
  $("to").value = isoDay(to);
  $("from").max = $("to").max = isoDay(latestDay());

  const options = { from, to, lowerIsBetter: rank };
  const rows = picked.map((r) => ({ ...r, stats: stats(r.series, options) }));
  const better = (a, b) => (rank ? a - b : b - a);
  rows.sort((a, b) => (!a.stats - !b.stats) || (a.stats && better(a.stats.latest, b.stats.latest)) || 0);

  const reference = state.view === "gap" ? rows.find((r) => r.entity.id === state.ref) : null;
  if (waiting && chart) return drawTable(rows);     // hold the previous chart until all is in
  const plotted = rows.filter((r) => !r.entity.hidden && r !== reference && r.series.days.length)
    .map((r) => ({ ...r, view: transform(state.view, r.series, { ...options, ref: reference?.series }) }))
    .filter((r) => r.view.days.length);

  chart?.destroy();
  chart = null;
  $("title").textContent = state.entities.length ? chartTitle(reference ? label(reference.entity) : "", from, plotted) : "";
  document.title = state.entities.length && !state.top?.starter
    ? `${state.entities.slice(0, 3).map((e) => e.name).join(", ")}${state.entities.length > 3 ? "…" : ""} – Kattis over time`
    : "Kattis over time";

  const empty = plotted.length ? null
    : waiting ? "Loading…"
    : !state.entities.length ? "Nothing selected yet. Search for a name above, or add a top 5."
    : state.view === "gap" && loaded.length < 2 ? "Add someone to compare with."
    : rank && !rows.some((r) => r.series.days.length) ? `None of these have been seen on the ${listName(state.list)} ranklist.`
    : "No data for this in the chosen period. Try a longer one.";
  $("empty").textContent = empty ?? "";
  $("empty").hidden = !empty;
  $("chart").hidden = !!empty;
  $("hint").hidden = !!empty;

  if (!empty) {
    const [xs, ...columns] = align(plotted.map((r) => r.view));
    const signed = state.view !== "value", style = getComputedStyle(document.documentElement);
    chart = drawChart($("chart"), xs, plotted.map(({ entity }, i) => ({
      name: label(entity), values: columns[i], dashed: entity.slot >= COLOURS,
      color: style.getPropertyValue(`--series-${entity.slot % COLOURS + 1}`).trim(),
    })), {
      log: state.log && !signed, rank: rank && !signed, signed,
      reference: reference ? label(reference.entity) : null,
      format: (v) => (signed ? signedNumber : number).format(v),
      onZoom: (a, b) => { if (b > a) setRange("custom", a, b); },
      onReset: () => setRange("all"),
      onFocus: (i) => highlight(i === null ? null : plotted[i]?.entity.id),
    });
  }
  drawTable(rows, plotted, options);
}

function highlight(id) {
  for (const row of $("rows").children) row.classList.toggle("focus", row.dataset.id === id);
}

/** Never seen on the chosen ranklist, so there is no rank to show. */
const unlisted = (entity) => state.metric === "rank" && !(state.list in entity.data.rank);

function drawTable(rows, plotted = [], { from, to } = {}) {
  $("th-latest").textContent = METRICS[state.metric].name;
  const pending = state.entities.filter((e) => !e.data).map((entity) => ({ entity, stats: null }));
  $("rows").replaceChildren(...[...rows, ...pending].map(({ entity, stats: s }) => {
    const row = document.createElement("tr");
    row.dataset.id = entity.id;
    row.classList.toggle("off", entity.hidden);
    const cell = (text, className) => {
      const td = document.createElement("td");
      td.className = className;
      td.textContent = text;
      return td;
    };

    const head = document.createElement("th"), key = document.createElement("button"),
      link = document.createElement("a"), note = document.createElement("span");
    head.scope = "row";
    key.type = "button";
    key.className = entity.slot >= COLOURS ? "key dashed" : "key";
    key.style.setProperty("--c", `var(--series-${entity.slot % COLOURS + 1})`);
    key.setAttribute("aria-pressed", String(!entity.hidden));
    key.setAttribute("aria-label", `Show ${label(entity)} on the chart`);
    key.title = entity.hidden ? "Show on the chart" : "Hide from the chart";
    key.onclick = () => { entity.hidden = !entity.hidden; render(); };
    link.href = `https://open.kattis.com/${KINDS[entity.kind].path}/${encodeURIComponent(entity.slug)}`;
    link.rel = "noopener";
    link.textContent = label(entity);
    note.className = "note";
    const last = entity.data?.days.at(-1);
    note.textContent = !entity.data ? "Loading…"
      : unlisted(entity) ? `${KINDS[entity.kind].one}, not on this list`
      : last < latestDay() - 10 ? `${KINDS[entity.kind].one}, last seen ${formatDay(last)}`
      : KINDS[entity.kind].one;
    const text = document.createElement("div");
    text.append(link, " ", note);
    head.append(key, text);

    const drop = document.createElement("td"), button = document.createElement("button");
    button.type = "button";
    button.className = "remove";
    button.textContent = "×";
    button.setAttribute("aria-label", `Remove ${label(entity)}`);
    button.onclick = () => remove(entity);
    drop.append(button);

    row.append(head, cell(s ? number.format(s.latest) : "–", "num"),
      cell(s ? signedNumber.format(s.change) : "–", "num"),
      cell(s?.perWeek != null ? signedNumber.format(s.perWeek) : "–", "num wide"), drop);
    const i = plotted.findIndex((p) => p.entity === entity);
    row.onpointerenter = () => { if (i >= 0) chart?.focus(i); };
    row.onpointerleave = () => chart?.focus(null);
    return row;
  }));
  document.querySelector(".table-wrap").hidden = !state.entities.length;
}

// ---- controls --------------------------------------------------------------

function option(value, text) {
  const o = document.createElement("option");
  o.value = value;
  o.textContent = text;
  return o;
}

function fill(select, options, value) {
  const same = select.options.length === options.length
    && options.every(([v, t], i) => select.options[i].value === v && select.options[i].textContent === t);
  if (!same) select.replaceChildren(...options.map(([v, t]) => option(v, t)));
  select.value = value;
}

function syncControls(loaded) {
  // Only what at least one selected entity has.
  if (loaded.length && loaded.length === state.entities.length) {
    if (!loaded.some((e) => state.metric in e.data)) state.metric = "score";
    if (state.view === "gap" && !loaded.some((e) => e.id === state.ref)) state.ref = loaded[0].id;
  }
  const metrics = Object.keys(METRICS).filter((m) => m === state.metric || loaded.some((e) => m in e.data));
  fill($("metric"), metrics.map((m) => [m, METRICS[m].name.toLowerCase()]), state.metric);
  // The starter follows the list, so it can go to any; a chosen selection only where it has ranks.
  const listed = state.top?.starter ? meta.lists.user.map((l) => l.id) : loaded.flatMap((e) => Object.keys(e.data.rank));
  const lists = [...new Set([state.list, "global", ...listed])]
    .map((id) => [id, listName(id)]).sort((a, b) => (b[0] === "global") - (a[0] === "global") || a[1].localeCompare(b[1]));
  fill($("list"), lists, state.list);
  fill($("view"), Object.entries(VIEWS), state.view);
  fill($("ref"), state.entities.map((e) => [e.id, label(e)]), state.ref ?? "");
  $("top-n").value = state.topN;
  $("top").value = state.top ? `${state.top.kind}:${state.top.list}` : "";
  $("list-label").hidden = state.metric !== "rank";
  $("ref-label").hidden = state.view !== "gap" || !state.entities.length;
  $("log-label").hidden = state.view !== "value";
  $("log").checked = state.log;
  $("clear").hidden = !state.entities.length;
  for (const b of $("ranges").children) b.setAttribute("aria-pressed", String(b.value === state.range));
}

function setRange(range, from = null, to = null) {
  Object.assign(state, { range, from, to });
  render();
}

function setUpControls() {
  for (const [id, [text]] of Object.entries(RANGES)) {
    const b = document.createElement("button");
    b.type = "button";
    b.value = id;
    b.textContent = text;
    b.onclick = () => setRange(id);
    $("ranges").append(b);
  }
  $("list").onchange = (e) => {
    state.list = e.target.value;
    if (state.top?.starter) showTop("user", state.list, true); else render();
  };
  $("top-n").append(...TOP_SIZES.map((n) => option(n, `Top ${n}`)));
  $("top-n").onchange = (e) => {
    state.topN = Number(e.target.value);
    if (state.top) showTop(state.top.kind, state.top.list, state.top.starter);
  };
  for (const name of ["metric", "view", "ref"]) {
    $(name).onchange = (e) => { state[name] = e.target.value; render(); };
  }
  $("log").onchange = (e) => { state.log = e.target.checked; render(); };
  $("from").onchange = $("to").onchange = () => {
    const from = parseDay($("from").value), to = parseDay($("to").value);
    if (from !== null && to !== null && from < to) setRange("custom", from, to);
  };
  $("clear").onclick = () => { state.entities = []; state.top = null; topTurn++; notice(null); render(); $("search").focus(); };
  $("share").onclick = async () => {
    writeUrl();
    let text = "Copied";
    try { await navigator.clipboard.writeText(location.href); } catch { text = "Copy it from the address bar"; }
    $("share").textContent = text;
    setTimeout(() => { $("share").textContent = "Copy link"; }, 2000);
  };
  $("top").onchange = (e) => {
    const cut = e.target.value.indexOf(":");
    if (cut > 0) showTop(e.target.value.slice(0, cut), e.target.value.slice(cut + 1)); else render();
  };
  let width = 0;
  new ResizeObserver(([entry]) => {
    const now = Math.round(entry.contentRect.width);
    if (now && now !== width) { width = now; render(); }
  }).observe(document.querySelector("figure"));
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", render);
}

function fillTopMenu() {
  for (const [kind, { many }] of Object.entries(KINDS)) {
    const group = document.createElement("optgroup"), what = many[0].toUpperCase() + many.slice(1);
    group.label = what;
    // The kind again in each: a closed menu shows only the option's own text.
    group.append(...meta.lists[kind].map((l) => option(`${kind}:${l.id}`, `${what}: ${l.name}`)));
    if (meta.lists[kind].length) $("top").append(group);
  }
}

// ---- search ----------------------------------------------------------------

function setUpSearch() {
  const input = $("search"), box = $("results");
  let found = [], active = -1, timer = null, turn = 0;

  const close = () => {
    box.hidden = true;
    active = -1;
    input.setAttribute("aria-expanded", "false");
    input.removeAttribute("aria-activedescendant");
  };
  const mark = (i) => {
    active = i;
    [...box.querySelectorAll("[role=option]")].forEach((o, j) => {
      o.setAttribute("aria-selected", String(i === j));
      if (i === j) { input.setAttribute("aria-activedescendant", o.id); o.scrollIntoView({ block: "nearest" }); }
    });
  };
  const choose = (i) => {
    const entity = found[i];
    input.value = "";
    found = [];
    turn++;
    close();
    if (entity) add([entity]);
  };

  function show(message) {
    box.replaceChildren();
    let kind = null;
    found.forEach((f, i) => {
      if (f.kind !== kind) {
        kind = f.kind;
        const heading = document.createElement("div");
        heading.className = "group";
        heading.setAttribute("role", "presentation");
        heading.textContent = KINDS[kind].many;
        box.append(heading);
      }
      const o = document.createElement("div"), name = document.createElement("span"), slug = document.createElement("span");
      o.id = `result-${i}`;
      o.setAttribute("role", "option");
      name.textContent = f.name;
      slug.className = "slug";
      slug.textContent = f.slug;
      o.append(name, slug);
      o.onpointerdown = (e) => { e.preventDefault(); choose(i); };
      o.onpointermove = () => { if (active !== i) mark(i); };
      box.append(o);
    });
    if (message) {
      const p = document.createElement("div");
      p.className = "none";
      p.textContent = message;
      box.append(p);
    }
    box.hidden = false;
    input.setAttribute("aria-expanded", "true");
    if (found.length) mark(0);
  }

  async function search() {
    const text = input.value.trim(), mine = ++turn;
    if (!text) { found = []; return close(); }
    try {
      const { results } = await get(`/api/search?q=${encodeURIComponent(text)}`);
      if (mine !== turn) return;            // typed on, or chosen, meanwhile
      found = results;
      show(results.length ? null : "No match. Only accounts seen on a tracked ranklist are here.");
    } catch (e) {
      if (mine === turn) { found = []; show(e.status ? e.message : "Couldn't search. Check your connection."); }
    }
  }

  input.oninput = () => { clearTimeout(timer); timer = setTimeout(search, 120); };
  input.onfocus = () => { if (input.value.trim()) search(); };
  input.onblur = close;
  input.onkeydown = (e) => {
    if (e.key === "Escape") close();
    else if (e.key === "Enter" && !box.hidden) { e.preventDefault(); choose(active); }
    else if ((e.key === "ArrowDown" || e.key === "ArrowUp") && found.length) {
      e.preventDefault();
      mark((active + (e.key === "ArrowDown" ? 1 : -1) + found.length) % found.length);
    }
  };
}

// ---- start -----------------------------------------------------------------

async function start() {
  setUpControls();
  setUpSearch();
  const wanted = readUrl();
  render();
  try {
    meta = await get("/api/meta");
    fillTopMenu();
    if (meta.latest) $("fresh").textContent = `Latest data: ${formatDay(latestDay())}.`;
    if (wanted) return void await add(wanted);
    if (state.entities.length) return;      // someone was picked meanwhile
    await showTop("user", meta.lists.user.some((l) => l.id === state.list) ? state.list : "global", true);
  } catch (e) {
    notice(`Couldn't load the data. ${e.status ? e.message : "Check your connection and reload."}`);
  }
}

start();

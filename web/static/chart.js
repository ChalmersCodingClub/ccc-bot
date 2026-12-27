// Draws aligned series with uPlot, plus the parts uPlot leaves to us: line-end
// labels, the reference line, the tooltip, and touch and keyboard reading.

const DAY = 86400;
const MAX_LABELS = 4;       // more line-end labels than this just collide
const LABEL_GAP = 16;       // px between two labels before they count as colliding
const MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");

const css = (name) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const utc = (day) => new Date(day * DAY * 1000);

export const formatDay = (day) => {
  const d = utc(day);
  return `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`;
};

function xLabels(u, splits, axis, space, incr) {
  let year = null, previous = null;
  return splits.map((ts) => {
    const d = new Date(ts * 1000), y = d.getUTCFullYear();
    if (incr >= 360 * DAY) return String(y);
    let text = incr >= 28 * DAY ? MONTHS[d.getUTCMonth()] : `${d.getUTCDate()} ${MONTHS[d.getUTCMonth()]}`;
    if (text === previous) return "";       // sub-day ticks on a very short range
    previous = text;
    if (y !== year) { year = y; text += `\n${y}`; }
    return text;
  });
}

const compact = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });
const plain = new Intl.NumberFormat("en", { maximumFractionDigits: 2 });

function yRange(values, { log, rank }) {
  let min = Infinity, max = -Infinity;
  for (const v of values) if (v != null) { if (v < min) min = v; if (v > max) max = v; }
  if (min === Infinity) return [0, 1];
  if (log) return uPlot.rangeLog(min, max, 10, false);
  const pad = (max - min || Math.abs(max) * 0.02 || 1) * 0.08;
  // No room above first place, and none below zero for things that cannot be negative.
  const floor = rank ? 1 - (max - 1 || 1) * 0.04 : min >= 0 ? 0 : -Infinity;
  return [Math.max(floor, min - pad), max + pad];
}

/**
 * series: [{name, color, dashed, values}] aligned with xs (days).
 * options: {log, rank, signed, reference, format, onZoom, onReset, onFocus}
 * Returns {focus(i), destroy()}.
 */
export function drawChart(host, xs, series, options) {
  const { log, rank, signed, reference, format, onZoom, onReset, onFocus } = options;
  const width = host.clientWidth;
  const height = Math.round(Math.min(480, Math.max(280, width * 0.5)));
  const font = `12px ${getComputedStyle(host).fontFamily}`;
  const ink = css("--ink"), muted = css("--muted"), grid = css("--grid"), surface = css("--surface");

  const columns = series.map((s) => (log ? s.values.map((v) => (v > 0 ? v : v == null ? v : null)) : s.values));
  const all = columns.flat();
  if (reference) all.push(0);
  const [lo, hi] = yRange(all, { log, rank });

  // Line-end labels: only when there are few, they fit, and none collide.
  const ends = columns.map((c) => c.findLastIndex((v) => v != null));
  const fraction = (v) => (log ? Math.log(v / lo) / Math.log(hi / lo) : (v - lo) / (hi - lo));
  const heights = columns.map((c, i) => (ends[i] < 0 ? null : fraction(c[ends[i]]) * (height - 60)))
    .filter((v) => v !== null).sort((a, b) => a - b);
  const clear = heights.every((v, i) => !i || v - heights[i - 1] >= LABEL_GAP);
  const labels = width >= 640 && series.length > 1 && series.length <= MAX_LABELS && clear;
  const short = (name) => (name.length > 24 ? name.slice(0, 23) + "…" : name);
  const pen = document.createElement("canvas").getContext("2d");
  pen.font = font;
  const right = labels ? Math.ceil(Math.max(...series.map((s) => pen.measureText(short(s.name)).width))) + 18 : 24;

  const tip = document.createElement("div");
  tip.className = "tip";
  tip.hidden = true;

  function drawExtras(u) {
    const ctx = u.ctx, r = devicePixelRatio;
    ctx.save();
    ctx.font = `${12 * r}px ${getComputedStyle(host).fontFamily}`;
    ctx.textBaseline = "middle";
    columns.forEach((c, i) => {
      if (ends[i] < 0) return;
      const x = u.valToPos(xs[ends[i]] * DAY, "x", true), y = u.valToPos(c[ends[i]], "y", true);
      ctx.beginPath(); ctx.arc(x, y, 6 * r, 0, 7); ctx.fillStyle = surface; ctx.fill();
      ctx.beginPath(); ctx.arc(x, y, 4 * r, 0, 7); ctx.fillStyle = series[i].color; ctx.fill();
      if (labels) { ctx.fillStyle = ink; ctx.textAlign = "left"; ctx.fillText(short(series[i].name), x + 11 * r, y); }
    });
    ctx.restore();
  }

  function drawReference(u) {
    if (!reference) return;
    const ctx = u.ctx, r = devicePixelRatio, y = u.valToPos(0, "y", true), { left, width: w } = u.bbox;
    ctx.save();
    ctx.strokeStyle = muted; ctx.lineWidth = 1.5 * r; ctx.setLineDash([6 * r, 4 * r]);
    ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(left + w, y); ctx.stroke();
    ctx.font = `${12 * r}px ${getComputedStyle(host).fontFamily}`;
    ctx.fillStyle = muted; ctx.textAlign = "left"; ctx.textBaseline = "bottom";
    ctx.fillText(reference, left + 6 * r, y - 4 * r);
    ctx.restore();
  }

  // The nearest recorded value at or before the cursor's day, within a week.
  function readAt(column, idx) {
    for (let i = idx; i >= 0 && i > idx - 7; i--) if (column[i] != null) return column[i];
    return null;
  }

  function moveTip(u) {
    const { idx, left, top } = u.cursor;
    if (idx == null || left < 0) { tip.hidden = true; return; }
    const rows = columns.map((c, i) => [readAt(c, idx), series[i]]).filter(([v]) => v !== null)
      .sort((a, b) => (rank ? a[0] - b[0] : b[0] - a[0]));
    tip.replaceChildren();
    const date = document.createElement("div");
    date.className = "tip-date";
    date.textContent = formatDay(xs[idx]);
    tip.append(date);
    for (const [value, s] of rows) {
      const row = document.createElement("div"), key = document.createElement("span"),
        number = document.createElement("strong"), name = document.createElement("span");
      row.className = "tip-row";
      key.className = s.dashed ? "key dashed" : "key";
      key.style.setProperty("--c", s.color);
      number.textContent = format(value);
      name.textContent = s.name;
      row.append(key, number, name);
      tip.append(row);
    }
    tip.hidden = !rows.length;
    const x = left + u.over.offsetLeft, flip = x > width / 2;
    tip.style.maxWidth = `${Math.min(320, width - 16)}px`;
    const wanted = flip ? x - tip.offsetWidth - 14 : x + 14;
    tip.style.left = `${Math.max(0, Math.min(wanted, width - tip.offsetWidth))}px`;
    tip.style.top = `${Math.max(0, Math.min(top - tip.offsetHeight / 2, height - tip.offsetHeight - 8))}px`;
  }

  const u = new uPlot({
    width, height,
    padding: [14, right, 0, 0],
    tzDate: (ts) => uPlot.tzDate(new Date(ts * 1000), "Etc/UTC"),
    legend: { show: false },
    focus: { alpha: 0.25 },
    cursor: {
      y: false,
      focus: { prox: 24 },
      drag: { x: true, y: false, setScale: false },
      bind: { dblclick: () => () => { onReset(); return null; } },
      points: { size: 9, width: 2, stroke: () => surface, fill: (_, i) => series[i - 1].color },
    },
    scales: {
      x: { time: true, range: (_, min, max) => (min === max ? [min - DAY, max + DAY] : [min, max]) },
      y: { distr: log ? 3 : 1, dir: rank ? -1 : 1, range: () => [lo, hi] },
    },
    axes: [
      { stroke: muted, font, space: 64, size: 44, values: xLabels, grid: { show: false },
        ticks: { stroke: css("--axis"), width: 1, size: 5 }, border: { show: true, stroke: css("--axis"), width: 1 } },
      { stroke: muted, font, space: 44, gap: 8, size: 58, grid: { stroke: grid, width: 1 }, ticks: { show: false },
        ...(rank && !log ? {
          incrs: [1, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000],
          // First place always gets a line, and nothing is above it.
          splits: (_, axis, min, max, incr) => {
            const ticks = min <= 1 ? [1] : [];
            for (let v = Math.ceil(min / incr) * incr; v <= max; v += incr) if (v > 1) ticks.push(v);
            return ticks;
          },
        } : {}),
        values: (_, splits) => splits.map((v) => {
          if (v == null || (rank && (v < 1 || v % 1))) return "";
          const text = Math.max(Math.abs(lo), Math.abs(hi)) >= 10000 ? compact.format(v) : plain.format(v);
          return signed && v > 0 ? `+${text}` : text;
        }) },
    ],
    series: [{}, ...series.map((s) => ({
      label: s.name, stroke: s.color, width: 2, dash: s.dashed ? [7, 4] : undefined,
      points: { show: false },
    }))],
    hooks: {
      drawAxes: [drawReference],
      draw: [drawExtras],
      setCursor: [moveTip],
      setSeries: [(_, i) => onFocus(i == null ? null : i - 1)],
      setSelect: [(self) => {
        const { left, width: w } = self.select;
        if (w < 8) return;
        const at = (px) => Math.round(self.posToVal(px, "x") / DAY);
        onZoom(at(left), at(left + w));
      }],
    },
  }, [xs.map((d) => d * DAY), ...columns], host);
  host.append(tip);

  const touch = (e) => {
    const box = u.over.getBoundingClientRect(), t = e.touches[0];
    u.setCursor({ left: t.clientX - box.left, top: t.clientY - box.top });
  };
  u.over.addEventListener("touchstart", touch, { passive: true });
  u.over.addEventListener("touchmove", touch, { passive: true });

  host.onkeydown = (e) => {
    const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
    if (e.key === "Escape") return void u.setCursor({ left: -10, top: -10 });
    if (!step || !xs.length) return;
    e.preventDefault();
    const from = u.cursor.idx ?? (step > 0 ? -1 : xs.length);
    const idx = Math.max(0, Math.min(xs.length - 1, from + step * (e.shiftKey ? 30 : 1)));
    u.setCursor({ left: u.valToPos(xs[idx] * DAY, "x"), top: u.over.clientHeight / 2 });
  };

  return {
    focus: (i) => u.setSeries(i === null ? null : i + 1, { focus: true }),
    destroy: () => { host.onkeydown = null; u.destroy(); tip.remove(); },
  };
}

// The arithmetic behind every view. Pure: no DOM, no fetch (tests/test_web_transform.mjs).
//
// A series is {days, values}: days since 1970, ascending, with no missing values.

export const LOOKBACK_DAYS = 3;  // how stale a value may be when comparing two series on one day
export const GAP_DAYS = 30;      // longer than this without data: break the line

const EMPTY = { days: [], values: [] };

/** One metric of an /api/history answer. `list` picks the ranklist for rank. */
export function pick(entity, metric, list) {
  const column = metric === "rank" ? entity.rank[list] : entity[metric];
  if (!column) return EMPTY;
  const days = [], values = [];
  column.forEach((v, i) => {
    if (v !== null) { days.push(entity.days[i]); values.push(v); }
  });
  return { days, values };
}

/** Index of the last entry on or before `day`, or -1. */
function indexAt(days, day) {
  let lo = 0, hi = days.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (days[mid] <= day) lo = mid + 1; else hi = mid;
  }
  return lo - 1;
}

/** The value on `day`, or the latest one at most `maxAge` days older; else null. */
export function valueAt(series, day, maxAge = LOOKBACK_DAYS) {
  const i = indexAt(series.days, day);
  return i >= 0 && day - series.days[i] <= maxAge ? series.values[i] : null;
}

function clip({ days, values }, from, to) {
  const a = indexAt(days, from - 1) + 1, b = indexAt(days, to) + 1;
  return { days: days.slice(a, b), values: values.slice(a, b) };
}

function mapDefined({ days, values }, f) {
  const out = { days: [], values: [] };
  days.forEach((d, i) => {
    const v = f(d, values[i]);
    if (v !== null) { out.days.push(d); out.values.push(v); }
  });
  return out;
}

/**
 * view: "value"   as recorded
 *       "change"  since the first day in range
 *       "week"    gain over the previous seven days
 *       "gap"     distance to `ref` on the same day
 * `lowerIsBetter` (rank) flips the last three, so that up is always good.
 */
export function transform(view, series, { from, to, ref, lowerIsBetter = false }) {
  const sign = lowerIsBetter ? -1 : 1;
  const visible = clip(series, from, to);
  if (view === "change") {
    const base = visible.values[0];
    return mapDefined(visible, (_, v) => sign * (v - base));
  }
  if (view === "week") {
    return mapDefined(visible, (d, v) => {
      const i = indexAt(series.days, d - 7);
      if (i < 0 || d - 7 - series.days[i] > LOOKBACK_DAYS) return null;
      return sign * (v - series.values[i]) * 7 / (d - series.days[i]);
    });
  }
  if (view === "gap") {
    return mapDefined(visible, (d, v) => {
      const other = ref ? valueAt(ref, d) : null;
      return other === null ? null : sign * (v - other);
    });
  }
  return visible;
}

/**
 * Columns for uPlot: every day from the first to the last one with data.
 * undefined = nothing recorded that day (the line runs on); null = a real gap.
 */
export function align(list) {
  const used = list.filter((s) => s.days.length);
  if (!used.length) return [[], ...list.map(() => [])];
  const first = Math.min(...used.map((s) => s.days[0]));
  const last = Math.max(...used.map((s) => s.days.at(-1)));
  const xs = Array.from({ length: last - first + 1 }, (_, i) => first + i);
  return [xs, ...list.map(({ days, values }) => {
    const col = new Array(xs.length).fill(undefined);
    days.forEach((d, i) => {
      col[d - first] = values[i];
      // Every day of it: uPlot draws straight across whatever is not null.
      if (i && d - days[i - 1] > GAP_DAYS) col.fill(null, days[i - 1] - first + 1, d - first);
    });
    return col;
  })];
}

/** The numbers in the table: latest, change over the range, and that per week. */
export function stats(series, { from, to, lowerIsBetter = false }) {
  const { days, values } = clip(series, from, to);
  if (!days.length) return null;
  const change = (lowerIsBetter ? -1 : 1) * (values.at(-1) - values[0]);
  const span = days.at(-1) - days[0];
  return { latest: values.at(-1), day: days.at(-1), change, perWeek: span >= 7 ? change * 7 / span : null };
}

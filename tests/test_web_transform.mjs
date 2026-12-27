// Offline tests for the web app's chart arithmetic (web/static/transform.js).
// Run standalone: `node tests/test_web_transform.mjs`
import assert from "node:assert/strict";
import { align, pick, stats, transform, valueAt } from "../web/static/transform.js";

const S = (pairs) => ({ days: pairs.map((p) => p[0]), values: pairs.map((p) => p[1]) });
const all = { from: 0, to: 1000 };

const tests = {
  pick_skips_days_without_the_metric() {
    const e = { days: [1, 2, 3], score: [5, null, 7], rank: { global: [null, 2, null] } };
    assert.deepEqual(pick(e, "score"), S([[1, 5], [3, 7]]));
    assert.deepEqual(pick(e, "rank", "global"), S([[2, 2]]));
    assert.deepEqual(pick(e, "rank", "DNK"), S([]));        // never on that list
    assert.deepEqual(pick(e, "num_users"), S([]));          // a user has no user count
  },
  valueAt_looks_back_a_few_days_only() {
    const s = S([[10, 1], [20, 2]]);
    assert.equal(valueAt(s, 9), null);
    assert.equal(valueAt(s, 10), 1);
    assert.equal(valueAt(s, 13), 1);
    assert.equal(valueAt(s, 14), null);
    assert.equal(valueAt(s, 500), null);
  },
  value_is_cut_to_the_range() {
    const s = S([[1, 1], [2, 2], [3, 3], [4, 4]]);
    assert.deepEqual(transform("value", s, { from: 2, to: 3 }), S([[2, 2], [3, 3]]));
    assert.deepEqual(transform("value", s, { from: 5, to: 9 }), S([]));
  },
  change_counts_from_the_first_day_in_range() {
    const s = S([[1, 100], [2, 110], [3, 105]]);
    assert.deepEqual(transform("change", s, { from: 2, to: 9 }), S([[2, 0], [3, -5]]));
    assert.deepEqual(transform("change", S([]), all), S([]));
  },
  up_is_good_for_rank_too() {
    const rank = S([[1, 10], [8, 4]]);
    assert.deepEqual(transform("change", rank, { ...all, lowerIsBetter: true }).values.map((v) => v + 0), [0, 6]);
    assert.deepEqual(transform("week", rank, { ...all, lowerIsBetter: true }), S([[8, 6]]));
    const ref = S([[8, 9]]);
    assert.deepEqual(transform("gap", rank, { ...all, ref, lowerIsBetter: true }), S([[8, 5]]));
    assert.equal(stats(rank, { ...all, lowerIsBetter: true }).change, 6);
  },
  week_uses_data_from_before_the_range_and_scales_for_missing_days() {
    const s = S([[0, 0], [7, 70], [16, 160]]);
    assert.deepEqual(transform("week", s, { from: 7, to: 20 }), S([[7, 70], [16, 70]]));    // 90 over 9 days
    assert.deepEqual(transform("week", S([[0, 0], [30, 99]]), all), S([]));                 // too old to compare
  },
  gap_compares_the_same_days() {
    const a = S([[1, 10], [2, 20], [50, 30]]), ref = S([[1, 4], [40, 1]]);
    assert.deepEqual(transform("gap", a, { ...all, ref }), S([[1, 6], [2, 16]]));           // nothing near day 50
    assert.deepEqual(transform("gap", a, all), S([]));                                      // no reference chosen
  },
  align_breaks_the_line_only_at_long_gaps() {
    const [xs, a, b] = align([S([[10, 1], [12, 2], [60, 3]]), S([[11, 9]])]);
    assert.equal(xs.length, 51);
    assert.deepEqual([xs[0], xs.at(-1)], [10, 60]);
    assert.deepEqual(a.slice(0, 3), [1, undefined, 2]);     // a missed day: drawn through
    assert.ok(a.slice(3, 50).every((v) => v === null));     // seven weeks: every day a hole
    assert.equal(a[50], 3);
    assert.equal(b[1], 9);
    assert.ok(!b.includes(null));
    assert.deepEqual(align([S([]), S([])]), [[], [], []]);
  },
  stats_describe_the_range() {
    const s = S([[0, 0], [10, 100], [24, 128]]);
    assert.deepEqual(stats(s, { from: 5, to: 99 }), { latest: 128, day: 24, change: 28, perWeek: 14 });
    assert.equal(stats(s, { from: 20, to: 99 }).perWeek, null);     // one point: no rate
    assert.equal(stats(s, { from: 30, to: 99 }), null);
  },
};

for (const [name, test] of Object.entries(tests)) { test(); console.log(`ok  ${name}`); }
console.log(`\n${Object.keys(tests).length} passed`);

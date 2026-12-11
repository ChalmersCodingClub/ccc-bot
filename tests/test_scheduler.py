"""Offline tests for the scraper's round-robin job scheduler.

Pure-function tests for `scraper.__main__.pick_job`, plus the dynamic jobs'
due-checks and `run_job` against an in-memory DB. No network.
Run standalone: `python3 tests/test_scheduler.py` (no pytest dependency).

These lock in the fix for the bug where one unsatisfiable dynamic job (a 404
user whose due-check never clears) monopolized the "one job per tick" loop and
starved every job after it.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import types

from db import KattisDbConn
from scraper.__main__ import (Job, pick_job, compute_interval, run_job,
                              capacity_warning, _build_dynamic_jobs,
                              COVER_ALL_JOBS_SECONDS, MAX_PACED_JOBS,
                              DEFAULT_INTERVAL_SECONDS, JOB_DUE_AFTER_SECONDS)


def _job(name, is_fixed=False):
    # handler/is_due are unused by pick_job (it reads the is_due map), so stub.
    return Job(name, handler=None, is_due=None, is_fixed=is_fixed)


def test_fixed_priority():
    """A due fixed job is returned before any due dynamic job."""
    jobs = [_job('global_users', is_fixed=True), _job('user/a'), _job('user/b')]
    is_due = {j.name: True for j in jobs}
    assert pick_job(jobs, is_due, last_dyn_name=None).name == 'global_users'

    # ...but not when the fixed job isn't due.
    is_due['global_users'] = False
    assert pick_job(jobs, is_due, last_dyn_name=None).name == 'user/a'


def test_none_when_nothing_due():
    jobs = [_job('global_users', is_fixed=True), _job('user/a')]
    is_due = {j.name: False for j in jobs}
    assert pick_job(jobs, is_due, last_dyn_name=None) is None


def test_wrap_around():
    """After the lexicographically-last dynamic job, the next pick is the first."""
    jobs = [_job('user/a'), _job('user/b'), _job('user/c')]
    is_due = {j.name: True for j in jobs}
    assert pick_job(jobs, is_due, last_dyn_name='user/c').name == 'user/a'
    assert pick_job(jobs, is_due, last_dyn_name='user/a').name == 'user/b'


def test_full_rotation_no_monopoly():
    """Round-robin invariant: with everything due, one job cannot be picked
    twice before every other due job is picked once.

    This is the direct regression for the old `pick_due_job`, which returned the
    same first-due job every tick. Over `len(jobs)` ticks (feeding the cursor
    back, nothing clearing), round-robin must yield one full rotation — every
    job exactly once.
    """
    all_names = sorted([f'user/{c}' for c in 'abcdefgh'] + ['user/oswa'])
    jobs = [_job(n) for n in all_names]
    is_due = {n: True for n in all_names}

    picks, last_dyn_name = [], None
    for _ in range(len(all_names)):
        job = pick_job(jobs, is_due, last_dyn_name)
        last_dyn_name = job.name
        picks.append(job.name)

    assert len(set(picks)) == len(all_names), f'not a full rotation: {picks}'
    assert set(picks) == set(all_names)


def test_no_starvation_with_permanent_wedge():
    """A permanently-due job (a 404 user that never records an observation) must
    not starve the others: every real job still gets served.

    Simulate main(): each served real job clears for 24h; the wedged job stays
    due forever. The old scheduler would have returned only the wedged job once
    it became first-due, starving everyone after it.

    The wedge MUST sort first: that is the position the old stalest-first
    ORDER BY put a never-observed user in, and it is the only position where
    first-due-wins actually starves. With the wedge anywhere else this test
    passes under the buggy scheduler too and proves nothing.
    """
    real = [f'user/{c}' for c in 'abcdefgh']
    wedged = 'user/-gone'  # permanently due, and sorts ahead of every real job
    all_names = sorted(real + [wedged])
    assert all_names[0] == wedged, 'wedge must sort first or this test is vacuous'
    jobs = [_job(n) for n in all_names]

    is_due = {n: True for n in all_names}
    last_dyn_name, served = None, set()
    for _ in range(len(all_names) + 2):  # one cycle is enough; slack for safety
        job = pick_job(jobs, is_due, last_dyn_name)
        last_dyn_name = job.name
        if job.name != wedged:
            served.add(job.name)
            is_due[job.name] = False  # cleared for 24h

    assert served == set(real), f'starved: {set(real) - served}'


def _simulate_max_staleness(interval_fn, n_jobs=600, n_never_due=100, days=12):
    """Virtual-time replay of main()'s dynamic-job loop. Returns the worst
    staleness (seconds since last serve) at serve time, after a warm-up.

    `n_never_due` jobs model tracked users in the global top-100: the global
    ranklist refreshes them, so they never come due but still count as jobs.
    Everything starts due (the post-restart / post-backlog state).
    """
    names = sorted(f'user/{i:04d}' for i in range(n_jobs))
    jobs = [_job(n) for n in names]
    never_due = set(names[:n_never_due])
    last = {n: -JOB_DUE_AFTER_SECONDS - 1 for n in names}
    now, cursor, worst = 0, None, 0
    while now < days * 86400:
        is_due = {n: n not in never_due and last[n] < now - JOB_DUE_AFTER_SECONDS
                  for n in names}
        job = pick_job(jobs, is_due, cursor)
        if job is None:
            now += DEFAULT_INTERVAL_SECONDS
            continue
        cursor = job.name
        if now > 4 * 86400:  # past warm-up / initial backlog
            worst = max(worst, now - last[job.name])
        last[job.name] = now
        now += interval_fn(len(jobs), sum(is_due.values()))
    return worst


def test_steady_state_staleness_near_due_window():
    """Every dynamic job must be re-scraped soon after it comes due (24h), not
    a full round-robin pass later. Regression for pacing by the due count,
    which settled at ~48h (chalmers/swe/country lists every 2 days)."""
    worst = _simulate_max_staleness(lambda n_jobs, n_due: compute_interval(n_jobs))
    assert worst < JOB_DUE_AFTER_SECONDS + 2 * 3600, f'{worst / 3600:.1f}h'

    # Teeth: the old due-count pacing must fail this same bound.
    old = _simulate_max_staleness(
        lambda n_jobs, n_due: max(30, min(600, 86400 // n_due)))
    assert old > JOB_DUE_AFTER_SECONDS + 12 * 3600, f'old {old / 3600:.1f}h'


NOW = 1_800_000_000
FRESH, STALE = NOW - 3600, NOW - JOB_DUE_AFTER_SECONDS - 3600


def _user_row(rank, slug):
    # (text, slug) cells as get_tables returns them: rank, name, place, affiliation, score
    return [(str(rank), None), (slug.title(), f'users/{slug}'), ('', None), ('', None), ('1.0', None)]


def _aff_row(rank, slug):
    return [(str(rank), None), (slug, f'affiliations/{slug}'), ('', None), ('5', None), ('1.0', None)]


def _dynamic_due(conn):
    """{job name: is due} for the dynamic jobs, plus how many queries it took."""
    queries = []
    conn.conn.set_trace_callback(queries.append)
    jobs = _build_dynamic_jobs(types.SimpleNamespace(kattis_conn=conn), NOW)
    due = {j.name: j.is_due(NOW) for j in jobs}
    conn.conn.set_trace_callback(None)
    return due, len(queries)


def test_dynamic_due_checks():
    """Each dynamic job is due iff ITS OWN latest observation is >24h old (or
    absent): a backstop on the user's context='global' rows, a list job on its
    context's rows."""
    c = KattisDbConn(':memory:')
    for sn in ('fresh', 'stale', 'never', 'only-chalmers'):
        c.set_flags('user', sn, tracked=1)
    c.add_user_backstop('fresh', 'Fresh', 1, 1.0, FRESH)
    c.add_user_backstop('stale', 'Stale', 2, 1.0, STALE)
    c.add_user_backstop('fresh', 'Fresh', 1, 1.0, STALE)   # an older row doesn't matter
    # Fresh, but in another context: says nothing about the global backstop.
    c.add_user_rows([_user_row(1, 'only-chalmers')], 'chalmers', FRESH)

    c.set_flags('affiliation', 'chalmers.se', tracked=1, discover_users=1)   # context 'chalmers': fresh
    c.set_flags('affiliation', 'kth.se', tracked=1, discover_users=1)        # no rows at all
    c.set_flags('country', 'SWE', tracked=1, discover_affiliations=1)        # context 'swe': stale
    c.add_affiliation_rows([_aff_row(1, 'kth.se')], 'swe', STALE)
    c.set_flags('country', 'ISL', observe_users=1)                           # users: fresh
    c.add_user_rows([_user_row(1, 'isl-user')], 'ISL', FRESH)
    c.set_flags('country', 'NOR', observe_affiliations=1)                    # affiliations: fresh
    c.add_affiliation_rows([_aff_row(1, 'uio.no')], 'NOR', FRESH)

    due, _ = _dynamic_due(c)
    assert due == {
        'user/fresh': False, 'user/stale': True, 'user/never': True, 'user/only-chalmers': True,
        'affiliation/chalmers.se': False, 'affiliation/kth.se': True, 'country/SWE': True,
        'country-observe/ISL': False, 'country-observe/NOR': False,
    }, due


def test_due_checks_do_not_query_per_job():
    """The due-checks must cost a fixed number of queries, however many jobs
    there are. One MAX(timestamp) query per tracked user (a full user_obs scan
    each — no shortname index) took ~96s per tick with ~1,200 users in prod,
    so only ~690 of ~1,230 daily jobs ran and every list went 30-38h stale."""
    def n_queries(n_users):
        c = KattisDbConn(':memory:')
        for i in range(n_users):
            c.set_flags('user', f'u{i}', tracked=1)
            c.set_flags('affiliation', f'a{i}', tracked=1, discover_users=1)
            c.set_flags('country', f'C{i}', observe_users=1)
        due, n = _dynamic_due(c)
        assert len(due) == 3 * n_users and all(due.values())
        return n
    assert n_queries(3) == n_queries(60)


def test_fixed_job_must_clear_its_due_check():
    """A fixed scrape that returns normally but leaves its job due (it wrote
    fewer than FIXED_SCRAPE_MIN_ROWS rows) is a failure, not `ok` — otherwise
    it holds absolute priority forever with the fail counter untouched."""
    ran = []
    still_due = Job('global_users', lambda: ran.append(1), lambda now: True, True)
    try:
        run_job(still_due)
        assert False, 'expected RuntimeError'
    except RuntimeError as e:
        assert 'global_users' in str(e)
    assert ran == [1]

    run_job(Job('global_users', lambda: ran.append(2), lambda now: False, True))
    # Dynamic jobs are bounded by the round-robin instead (a user who shows
    # "-" for rank, or an EntityGone, legitimately stays due).
    run_job(Job('user/a', lambda: ran.append(3), lambda now: True, False))
    assert ran == [1, 2, 3]


def test_capacity_warning_marks_where_pacing_breaks():
    """Silent while a pass over every job fits in COVER_ALL_JOBS_SECONDS, and
    an OVER-CAPACITY line from the first job count where it no longer does."""
    def pass_seconds(n):
        return n * compute_interval(n)

    assert pass_seconds(MAX_PACED_JOBS) <= COVER_ALL_JOBS_SECONDS
    assert pass_seconds(MAX_PACED_JOBS + 1) > COVER_ALL_JOBS_SECONDS
    for n in (0, 1, 600, MAX_PACED_JOBS):
        assert capacity_warning(n) is None, n
    line = capacity_warning(MAX_PACED_JOBS + 1)
    assert line.startswith(f'OVER-CAPACITY jobs={MAX_PACED_JOBS + 1} max={MAX_PACED_JOBS} '), line
    assert capacity_warning(2 * MAX_PACED_JOBS).split()[3] == 'pass=24.0h'


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()

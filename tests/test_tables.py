"""Offline tests for the HTML table parser (`KattisHttpClient.get_tables`).

Regression for a silent hang: the parser walked the page char by char with
unbounded `while not page.startswith(...)` loops, so a table missing its
`<tbody>`, `</tbody>` or `</tr>` ran off the end and spun forever at 100% CPU —
no exception, hence no fail counter and no systemd restart. Malformed tables
must raise instead. No network.
Run standalone: `python3 tests/test_tables.py` (no pytest dependency).
"""
import os
import signal
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scraper.http_client import KattisHttpClient

client = KattisHttpClient.__new__(KattisHttpClient)  # parsing only, no DB

T = '<table class="table2 ">'


def _parse(html):
    # A regression here is an infinite loop, so fail instead of hanging.
    def boom(*_):
        raise AssertionError('get_tables did not terminate')
    signal.signal(signal.SIGALRM, boom)
    signal.alarm(5)
    try:
        return client.get_tables(html)
    finally:
        signal.alarm(0)


def test_well_formed():
    html = (
        'junk <tr><td>not in a table2</td></tr>'
        f'{T}<thead><tr><th>Rank</th><td>header cell</td></tr></thead><tbody>'
        '<tr class="x"><td>1</td><td class="n">\n <a href="/users/a-b">A   B</a>\n</td><td></td></tr>'
        '<tr><td>2</td><td><a class="y" href="/users/c">C</a></td><td>9,509.5</td></tr>'
        '</tbody></table>'
        '<table class="other"><tbody><tr><td>skipped</td></tr></tbody></table>'
        f'{T}<tbody></tbody></table>'
        f'{T}<tbody><tr><td>z</td></tr></tbody></table>'
    )
    assert _parse(html) == [
        [[('1', None), ('A B', 'users/a-b'), ('', None)],
         [('2', None), ('C', 'users/c'), ('9,509.5', None)]],
        [],
        [[('z', None)]],
    ]


def test_no_matching_table():
    assert _parse('<table class="table2 condensed"><tbody><tr><td>1</td></tr></tbody></table>') == []
    assert _parse('') == []


def test_malformed_raises_instead_of_hanging():
    for name, html in [
        ('no <tbody>',        f'{T}<tr><td>1</td></tr></table>'),
        ('no </tbody>',       f'{T}<tbody><tr><td>1</td></tr></table>'),
        ('no </tr>',          f'{T}<tbody><tr><td>1</td></tbody></table>'),
        ('no </td>',          f'{T}<tbody><tr><td>1</tr></tbody></table>'),
        ('truncated in cell', f'{T}<tbody><tr><td>1</td><td>2'),
        ('truncated in tag',  f'{T}<tbody><tr><td'),
        # Unterminated row/cell that would otherwise swallow the next table.
        ('row runs into next table',
         f'{T}<tbody><tr><td>1</td></tbody></table>{T}<tbody><tr><td>2</td></tr></tbody></table>'),
        ('cell runs into next row',
         f'{T}<tbody><tr><td>1</tr><tr><td>2</td></tr></tbody></table>'),
    ]:
        try:
            _parse(html)
        except ValueError:
            continue
        raise AssertionError(f'{name}: expected ValueError')


def _run_all():
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()

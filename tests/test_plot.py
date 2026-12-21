"""Offline tests for `plot.render`. Needs matplotlib; skipped without it.
Run standalone: `python3 tests/test_plot.py` (no pytest dependency).
"""
import io
import os
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

try:
    import plot
    from matplotlib.image import imread
except ImportError as e:
    plot = None
    _SKIP = str(e)

T = datetime(2026, 12, 1)


def _coloured_pixels(points):
    # 11 identical series: over _LEGEND_MAX_LINES, so no legend swatches and
    # any colour in the image comes from the data itself.
    req = plot.PlotRequest(plot.Metric.SCORE, plot.Scope.ALL, 10, False, 'user')
    img = imread(io.BytesIO(plot.render(req, [(f'u{i}', points) for i in range(11)])))
    rgb = img[..., :3]
    return int((rgb.max(2) - rgb.min(2) > 0.2).sum())


def test_single_observation_is_visible():
    """A user tracked today has one row; a bare line through it is invisible."""
    assert _coloured_pixels([(T, 5.0)]) > 0
    assert _coloured_pixels([(T, 5.0), (T + timedelta(days=1), 6.0)]) > 0
    assert _coloured_pixels([]) == 0


def _run_all():
    if plot is None:
        print(f'skipped: {_SKIP}')
        return
    tests = [v for k, v in sorted(globals().items()) if k.startswith('test_')]
    for t in tests:
        t()
        print(f'ok  {t.__name__}')
    print(f'\n{len(tests)} passed')


if __name__ == '__main__':
    _run_all()

"""pass_groups.py: deterministic, honest about coherence, aligned with the rows."""

import numpy as np

from src.export.pass_groups import GroupSpec, choose_k, coherence, group_passes

SPEC = GroupSpec(min_passes=20, passes_per_group=20, k_range=(2, 6))
KW = dict(top=5, direction_weight=2.0, min_coherence=0.75, min_size=10, seed=7, restarts=5)


def _blob(rng, n, start, vec, jitter=1.0):
    s = np.asarray(start) + rng.normal(0, jitter, (n, 2))
    e = s + np.asarray(vec) + rng.normal(0, jitter, (n, 2))
    return np.column_stack([s, e])


def test_choose_k_clamps():
    assert choose_k(10, SPEC) == 2
    assert choose_k(60, SPEC) == 3
    assert choose_k(10_000, SPEC) == 6


def test_coherence():
    assert coherence(np.array([[10.0, 0.0], [12.0, 0.0]])) == 1.0
    # Two opposite passes cancel: a cloud, not a pass type.
    assert coherence(np.array([[10.0, 0.0], [-10.0, 0.0]])) == 0.0


def test_below_minimum_is_none():
    pts = [(0, 0, 1, 1)] * 19
    assert group_passes(pts, [True] * 19, SPEC, **KW) is None


def test_groups_found_sorted_and_aligned():
    rng = np.random.default_rng(1)
    big = _blob(rng, 60, (30, 20), (15, 0))     # 60 passes forward on the right
    small = _blob(rng, 30, (60, 50), (0, -20))  # 30 passes inside from the left
    pts = np.vstack([big, small]).tolist()
    include = [True] * 90
    include[0] = False                          # e.g. a throw-in
    two = GroupSpec(min_passes=20, passes_per_group=1000, k_range=(2, 2))
    out = group_passes(pts, include, two, **KW)
    assert out is not None
    sizes = [g["n"] for g in out["groups"]]
    assert sizes == [59, 30]
    assert len(out["of"]) == 90 and out["of"][0] is None
    # The big blob is one group pointing forward, the small one inside.
    first, second = out["groups"]
    assert first["end_x"] - first["x"] > 10
    assert second["end_y"] - second["y"] < -10
    assert sum(g["n"] for g in out["groups"]) == sum(o is not None and o >= 0 for o in out["of"])


def test_a_lone_long_ball_is_not_a_type():
    pts = np.vstack([_blob(np.random.default_rng(3), 40, (30, 20), (15, 0)), [[5, 34, 79, 34]]]).tolist()
    two = GroupSpec(min_passes=20, passes_per_group=1000, k_range=(2, 2))
    out = group_passes(pts, [True] * 41, two, **KW)
    assert out is not None
    # Left out, and still counted as an eligible pass that no group shows.
    assert all(g["n"] >= 10 for g in out["groups"]) and out["of"][40] == -1


def test_deterministic():
    rng = np.random.default_rng(2)
    pts = np.vstack([_blob(rng, 40, (20, 30), (10, 10)),
                     _blob(rng, 40, (70, 10), (-12, 3))]).tolist()
    a = group_passes(pts, [True] * 80, SPEC, **KW)
    b = group_passes(pts, [True] * 80, SPEC, **KW)
    assert a == b


def test_incoherent_cloud_is_skipped():
    rng = np.random.default_rng(3)
    # Short passes from one spot in every direction, plus one clean group.
    angles = rng.uniform(0, 2 * np.pi, 80)
    cloud = np.column_stack([np.full(80, 50.0), np.full(80, 34.0),
                             50 + 8 * np.cos(angles), 34 + 8 * np.sin(angles)])
    clean = _blob(rng, 40, (20, 10), (20, 0), jitter=0.5)
    pts = np.vstack([cloud, clean]).tolist()
    spec = GroupSpec(min_passes=20, passes_per_group=200, k_range=(2, 2))
    out = group_passes(pts, [True] * 120, spec, **KW)
    # k = 2: the clean group and the cloud. Only the clean one is shown.
    assert [g["n"] for g in out["groups"]] == [40]
    # The cloud's passes were eligible, so they count in the coverage.
    assert sum(o == -1 for o in out["of"]) == 80

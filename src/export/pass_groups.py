"""Pass groups: a player's season passes summarised as a few typical arrows.

Pure transform (numpy only, no SQL), called by `player.py`. Spec: WEB_DATA §9
`maps.pass_groups`; method and the numbers it was tuned on: md/CHANGELOG.md
(12 Nov 2026) and the `espanyol-viz-design` catalog entry "Pass groups".

Method
  k-means on (x, y, W*dx, W*dy) of every open-play pass the player attempted,
  in his team's attacking frame. Using the direction (dx, dy) rather than the
  end point, weighted W = 2, keeps a group's passes pointing the same way: on
  (x, y, end_x, end_y) a winger's short passes from one spot in every
  direction formed a group whose mean arrow was 2 m long for passes of 12 m.
  k-means++ seeding from a fixed seed, best of RESTARTS by inertia, so the
  same input gives the same groups on every run (export diffs are the record).

  The groups shown are the TOP largest whose mean arrow keeps at least
  MIN_COHERENCE of the members' mean length (|mean vector| / mean |vector|).
  A group under it is a cloud, not a pass type, and is skipped for the next;
  so is one of fewer than MIN_SIZE passes.

Output
  A group's arrow is its members' mean start -> mean end in metres. `of[i]`
  is the group index of pass i (aligned with `maps.passes`), null when the
  pass is a restart, is not in this kind (non-progressive for "progressive"),
  or belongs to a group not shown. The site recounts n and completion from
  `of` for whatever matches the filter keeps.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Sequence

import numpy as np


@dataclass(frozen=True)
class GroupSpec:
    min_passes: int        # below this the map shows raw passes only
    passes_per_group: int  # k = n / passes_per_group, clamped to k_range
    k_range: tuple[int, int]


def choose_k(n: int, spec: GroupSpec) -> int:
    lo, hi = spec.k_range
    return int(min(hi, max(lo, round(n / spec.passes_per_group))))


def kmeans(X: np.ndarray, k: int, seed: int, restarts: int,
           max_iter: int = 100) -> np.ndarray:
    """Labels of the best of `restarts` k-means++ runs (lowest inertia)."""
    rng = np.random.default_rng(seed)
    best_inertia, best_labels = np.inf, None
    for _ in range(restarts):
        centres = [X[rng.integers(len(X))]]
        for _ in range(k - 1):
            d = np.min(((X[:, None, :] - np.asarray(centres)[None]) ** 2).sum(-1), axis=1)
            total = d.sum()
            # Every point equal to a centre: no spread left to seed from.
            pick = rng.integers(len(X)) if total == 0 else rng.choice(len(X), p=d / total)
            centres.append(X[pick])
        C = np.asarray(centres, dtype=float)
        labels = np.zeros(len(X), dtype=int)
        for _ in range(max_iter):
            labels = ((X[:, None, :] - C[None]) ** 2).sum(-1).argmin(1)
            new = np.array([X[labels == j].mean(0) if (labels == j).any() else C[j]
                            for j in range(k)])
            if np.allclose(new, C):
                break
            C = new
        inertia = float(((X - C[labels]) ** 2).sum())
        if inertia < best_inertia:
            best_inertia, best_labels = inertia, labels
    assert best_labels is not None
    return best_labels


def coherence(vectors: np.ndarray) -> float:
    """|mean vector| / mean |vector|: 1 = every pass points the same way."""
    lengths = np.hypot(vectors[:, 0], vectors[:, 1])
    mean_len = lengths.mean()
    return 0.0 if mean_len == 0 else float(np.hypot(*vectors.mean(0)) / mean_len)


def group_passes(points: Sequence[Sequence[float]], include: Sequence[bool],
                 spec: GroupSpec, *, top: int, direction_weight: float,
                 min_coherence: float, min_size: int, seed: int, restarts: int
                 ) -> dict[str, Any] | None:
    """Group the passes with `include[i]` true. None when there are too few.

    `points[i]` is (x, y, end_x, end_y) in metres. Returns `groups` (largest
    first) and `of`, aligned with `points`.
    """
    idx = np.flatnonzero(np.asarray(include, dtype=bool))
    if len(idx) < spec.min_passes:
        return None
    P = np.asarray(points, dtype=float)[idx]
    V = P[:, 2:] - P[:, :2]
    X = np.column_stack([P[:, :2], direction_weight * V])
    k = choose_k(len(P), spec)
    labels = kmeans(X, k, seed, restarts)

    sizes = np.bincount(labels, minlength=k)
    # Largest first; equal sizes keep the label order (stable), which is
    # itself deterministic given the seed.
    ranked = [j for j in np.argsort(-sizes, kind="stable") if sizes[j] >= min_size]
    shown = [j for j in ranked if coherence(V[labels == j]) >= min_coherence][:top]

    groups = []
    of: list[int | None] = [None] * len(points)
    for i in idx:
        of[int(i)] = -1
    for g, j in enumerate(shown):
        members = labels == j
        mean = P[members].mean(0)
        groups.append({
            "x": round(float(mean[0]), 1),
            "y": round(float(mean[1]), 1),
            "end_x": round(float(mean[2]), 1),
            "end_y": round(float(mean[3]), 1),
            "n": int(members.sum()),
        })
        for i in idx[members]:
            of[int(i)] = g
    return {"k": k, "eligible": int(len(idx)), "groups": groups, "of": of}

"""Ranking metrics that treat equal scores as one group, since no threshold can split them."""
import numpy as np


def _curve(y, score):
    y, score = np.asarray(y, dtype=float), np.asarray(score, dtype=float)
    order = np.argsort(-score, kind="stable")
    y, score = y[order], score[order]
    last = np.r_[np.flatnonzero(np.diff(score)), len(score) - 1]  # end of each group of equal scores
    hits = np.cumsum(y)[last]
    return hits / (last + 1), hits / max(y.sum(), 1), score[last]


def average_precision(y, score) -> float:
    """Area under the precision-recall curve (PR-AUC)."""
    precision, recall, _ = _curve(y, score)
    return float(np.sum(np.diff(np.r_[0, recall]) * precision))


def recall_at_precision(y, score, target: float) -> float:
    precision, recall, _ = _curve(y, score)
    ok = precision >= target
    return float(recall[ok].max()) if ok.any() else 0.0


def threshold_for_precision(y, score, target: float) -> float:
    """Lowest score cut-off with at least this precision; above every score if there is none."""
    precision, _, cut = _curve(y, score)
    ok = np.flatnonzero(precision >= target)
    return float(cut[ok[-1]]) if len(ok) else float(np.max(score)) + 1e-9


def threshold_for_rate(score, rate: float) -> float:
    """Cut-off that flags at most this share of payments."""
    score = np.sort(np.asarray(score, dtype=float))[::-1]
    allowed = int(len(score) * rate)
    groups = np.unique(score)[::-1]
    counts = np.searchsorted(-score, -groups, side="right")
    ok = groups[counts <= allowed]
    return float(ok[-1]) if len(ok) else float(score[0]) + 1e-9

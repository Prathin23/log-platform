"""A small supervised model with an explicit out-of-vocabulary fallback."""

import json
from pathlib import Path
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline

BOOKS = json.loads(Path(__file__).with_name("runbooks.json").read_text())
BY_ID = {b["id"]: b for b in BOOKS}
samples = [(phrase, b["id"]) for b in BOOKS for phrase in b["examples"]]
MODEL = make_pipeline(
    TfidfVectorizer(ngram_range=(1, 2), stop_words="english"),
    LogisticRegression(C=18, random_state=4),
)
MODEL.fit(*zip(*samples))


def vector(text):
    """Coordinates are the four learned class affinities, in model class order."""
    return MODEL.predict_proba([text])[0].tolist()


def diagnose(snapshot, books):
    if not snapshot["spike"]:
        return "quiet", [], "No error spike in the current five-minute window."
    if not snapshot["errors"]:
        return "unknown", [], "No error samples available."
    predictions = MODEL.predict_proba([e["message"] for e in snapshot["errors"]]).mean(
        axis=0
    )
    scores = dict(zip(MODEL.classes_, predictions))
    signals = {m["metric"]: m for m in snapshot["metrics"]}
    citations = {}
    for book in BOOKS:
        key = book["id"]
        m = signals.get(book["signal"])
        if m and m["value"] >= book["limit"]:
            scores[key] += 0.28
            citations[key] = m
    first, second = sorted(scores, key=scores.get, reverse=True)[:2]
    if (
        scores[first] < 0.4
        or scores[first] - scores[second] < 0.09
        or first not in books
    ):
        return (
            "unknown",
            [],
            "Insufficient or conflicting evidence. Inspect the sampled errors.",
        )
    book = BY_ID[first]
    best = max(
        snapshot["errors"],
        key=lambda e: vector(e["message"])[list(MODEL.classes_).index(first)],
    )
    evidence = [best]
    if first in citations:
        evidence.append(citations[first])
    return str(first), evidence, book["title"]


def fuse(*rankings):
    scores = {}
    for ranking in rankings:
        for rank, key in enumerate(ranking, 1):
            scores[key] = scores.get(key, 0) + 1 / (60 + rank)
    return sorted(scores, key=scores.get, reverse=True)[:3]

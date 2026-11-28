"""Sample whole traces at an explicit producer completion boundary."""

import json
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass
from typing import Optional


class CapacityExceeded(RuntimeError):
    pass


class TraceClosed(RuntimeError):
    pass


class IncompleteTrace(ValueError):
    pass


@dataclass(frozen=True)
class Span:
    id: str
    parent: Optional[str]
    duration_ms: int
    error: bool = False

    def __post_init__(self):
        if not isinstance(self.id, str) or not self.id:
            raise ValueError("span requires a nonempty id")
        if self.parent is not None and (not isinstance(self.parent, str) or not self.parent):
            raise ValueError("parent must be None or a nonempty id")
        if type(self.duration_ms) is not int or self.duration_ms < 0 or type(self.error) is not bool:
            raise ValueError("expected nonnegative integer milliseconds and a boolean error flag")


def _root(spans):
    roots = [span for span in spans.values() if span.parent is None]
    if len(roots) != 1:
        raise IncompleteTrace("expected exactly one root")
    children = {}
    for span in spans.values():
        if span.parent is not None:
            children.setdefault(span.parent, []).append(span.id)
    pending = [roots[0].id]
    reached = 0
    while pending:
        reached += 1
        pending.extend(children.get(pending.pop(), ()))
    if reached != len(spans):
        raise IncompleteTrace("every span must descend from the root")
    return roots[0]


class TailSampler:
    def __init__(self, path, *, slow_ms, open_limit=32, span_limit=64):
        if any(type(value) is not int or value <= 0 for value in (slow_ms, open_limit, span_limit)):
            raise ValueError("positive integer thresholds required")
        self._path = path
        self._slow_ms = slow_ms
        self._open_limit = open_limit
        self._span_limit = span_limit
        self._open = {}
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("CREATE TABLE IF NOT EXISTS traces (id TEXT PRIMARY KEY, reason TEXT NOT NULL, spans TEXT)")

    def _outcome(self, trace_id):
        with closing(sqlite3.connect(self._path)) as db:
            return db.execute("SELECT reason, spans FROM traces WHERE id = ?", (trace_id,)).fetchone()

    def add(self, trace_id, span):
        if not isinstance(trace_id, str) or not trace_id or not isinstance(span, Span):
            raise ValueError("expected a trace id and Span")
        spans = self._open.get(trace_id)
        if spans is None:
            if self._outcome(trace_id) is not None:
                raise TraceClosed(trace_id)
            if len(self._open) >= self._open_limit:
                raise CapacityExceeded("open trace capacity reached")
            spans = self._open[trace_id] = {}
        if span.id in spans:
            if spans[span.id] != span:
                raise ValueError("span id already belongs to a different span")
            return
        if len(spans) >= self._span_limit:
            raise CapacityExceeded("span capacity reached")
        spans[span.id] = span

    def seal(self, trace_id):
        spans = self._open.get(trace_id)
        if spans is None:
            outcome = self._outcome(trace_id)
            if outcome is not None:
                return outcome[0]
            raise IncompleteTrace("unknown trace")
        root = _root(spans)
        if any(span.error for span in spans.values()):
            reason = "error"
        elif root.duration_ms >= self._slow_ms:
            reason = "slow"
        else:
            reason = "dropped"
        stored = None
        if reason != "dropped":
            stored = json.dumps([asdict(spans[span_id]) for span_id in sorted(spans)])
        with closing(sqlite3.connect(self._path)) as db, db:
            db.execute("INSERT INTO traces VALUES (?, ?, ?)", (trace_id, reason, stored))
        del self._open[trace_id]
        return reason

    def retained(self, trace_id):
        outcome = self._outcome(trace_id)
        if outcome is None or outcome[1] is None:
            return ()
        return tuple(Span(**entry) for entry in json.loads(outcome[1]))

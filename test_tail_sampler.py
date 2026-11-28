import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from tail_sampler import CapacityExceeded, IncompleteTrace, Span, TailSampler, TraceClosed


class TailSamplerTest(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "traces.db"
        self.sampler = TailSampler(self.path, slow_ms=50, open_limit=2, span_limit=3)

    def test_complete_tree_is_kept_or_dropped_based_on_the_whole_trace(self):
        root = Span("root", None, 20)
        error = Span("db", "root", 8, True)
        self.sampler.add("failure", error)
        self.sampler.add("failure", root)
        self.sampler.add("healthy", root)
        self.assertEqual(self.sampler.seal("failure"), "error")
        self.assertEqual(self.sampler.seal("healthy"), "dropped")
        reopened = TailSampler(self.path, slow_ms=500)
        self.assertEqual(reopened.seal("failure"), "error")
        self.assertEqual(reopened.retained("failure"), (error, root))
        self.assertEqual(reopened.retained("healthy"), ())
        with self.assertRaises(TraceClosed):
            reopened.add("healthy", error)

    def test_rejected_seal_can_be_completed_and_capacity_is_released(self):
        child = Span("child", "root", 1)
        self.sampler.add("slow", child)
        self.sampler.add("slow", child)
        with self.assertRaises(IncompleteTrace):
            self.sampler.seal("slow")
        self.sampler.add("open", Span("root", None, 1))
        with self.assertRaises(CapacityExceeded):
            self.sampler.add("new", child)
        self.sampler.add("slow", Span("root", None, 50))
        self.assertEqual(self.sampler.seal("slow"), "slow")
        self.sampler.add("new", child)
        self.assertEqual(len(self.sampler.retained("slow")), 2)

    def test_disconnected_cycle_cannot_seal(self):
        for span in (Span("root", None, 50), Span("left", "right", 1), Span("right", "left", 1)):
            self.sampler.add("cycle", span)
        with self.assertRaises(IncompleteTrace):
            self.sampler.seal("cycle")
        self.assertEqual(self.sampler.retained("cycle"), ())

    def test_failed_sqlite_insert_leaves_open_trace_retryable(self):
        root = Span("root", None, 50)
        self.sampler.add("retry", root)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("CREATE TRIGGER blocked BEFORE INSERT ON traces "
                       "BEGIN SELECT RAISE(ABORT, 'test write rejected'); END")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "test write rejected"):
            self.sampler.seal("retry")
        self.assertEqual(self.sampler.retained("retry"), ())
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DROP TRIGGER blocked")
        self.assertEqual(self.sampler.seal("retry"), "slow")
        self.assertEqual(self.sampler.retained("retry"), (root,))

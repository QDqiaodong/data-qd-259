from pathlib import Path
from tempfile import TemporaryDirectory

from tail_sampler import Span, TailSampler, TraceClosed


def main():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "traces.db"
        collector = TailSampler(path, slow_ms=100)
        for trace_id, failed in (("normal", False), ("billing", True)):
            collector.add(trace_id, Span("db", "request", 12, failed))
            collector.add(trace_id, Span("request", None, 30))
        assert collector.seal("normal") == "dropped"
        assert collector.seal("billing") == "error"
        reopened = TailSampler(path, slow_ms=100)
        kept = reopened.retained("billing")
        assert not reopened.retained("normal") and len(kept) == 2 and kept[0].error
        print(f"重开后正常链路无跨度，错误链路保留 {[span.id for span in kept]}")
        try:
            reopened.add("billing", Span("late", "request", 1))
        except TraceClosed:
            print("已封口链路的迟到跨度 → 拒绝，原链路保留 2 条")
        else:
            raise AssertionError("sealed trace accepted a span")


if __name__ == "__main__":
    main()

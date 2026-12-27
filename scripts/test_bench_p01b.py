"""Contract checks with generated inputs. Never use these reports for acceptance."""
import json
import tempfile
import unittest
from pathlib import Path

from bench_p01b import F13, LOAD, compare


class Contract(unittest.TestCase):
    def test_rejects_invalid_evidence(self):
        def example(kind, delay):
            windows, count = [], 0
            for rows, burst in LOAD:
                count += 5 * rows * burst
                windows.append(dict(rows=rows, burst=burst, latencyMs=[delay]*5, p50=delay, p95=delay,
                                    p99=delay, seconds=delay*5/1000, rowsPerSecond=round(rows*burst*1000/delay, 3), effects=count,
                                    triggerCounts=f"D\t{count}\nI\t{count}" if kind == "f13" else f"U\t{count}",
                                    cpuMs=15, peakKiB=100, differences=0))
            return dict(kind=kind, rows=12000, pollMs=300, baseline=F13, windows=windows,
                        rowsPerSecond=[round(1000/delay, 3)]*3, p99Ms=[delay]*3,
                        transfer={str(k): dict(failures=0, peakInFlightBytes=50, cacheBytes=100,
                                               backpressure=0) for k in range(4)})

        with tempfile.TemporaryDirectory() as temp:
            a, b = (Path(temp)/name for name in ["a", "b"])
            a.write_text(json.dumps(example("f13", 3000)))
            b.write_text(json.dumps(example("rust", 1000)))
            compare([a, b])
            b.write_text(json.dumps(example("rust", 1001)))
            with self.assertRaises(SystemExit):
                compare([a, b])
            for mutate in (
                lambda r: r.update(pollMs=50),
                lambda r: r["windows"].pop(),
                lambda r: r["windows"][2].update(differences=1),
                lambda r: r["windows"][3].update(triggerCounts="U\t21"),
                lambda r: r["windows"][1].update(p99=9),
                lambda r: r["windows"][1].update(seconds=2),
                lambda r: r["windows"][-1]["latencyMs"].append(30001),
                lambda r: r["transfer"]["1"].update(failures=1),
                lambda r: r.update(rowsPerSecond=[999]*3),
            ):
                bad = example("rust", 1000)
                mutate(bad)
                b.write_text(json.dumps(bad))
                with self.assertRaises(AssertionError):
                    compare([a, b])


if __name__ == "__main__":
    unittest.main()

"""Stream recon, bronze readings against the windows of each size: every reading of the date in the
windows is MATCHED; readings missing from a size's windows are LATE when no more are missing than
were sent past that size's lateness, else MISMATCH (windows closed while their readings arrived).

Plain local Spark, no Iceberg. Needs Java; OGX_SKIP_SPARK_TESTS=1 skips it.
"""
import os
import shutil
import sys
from datetime import date, datetime, timedelta

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("OGX_SKIP_SPARK_TESTS") == "1" or not shutil.which("java"),
                                reason="local Spark test")

DAY = date(2026, 12, 8)
T0 = datetime(2026, 12, 8, 15, 0)
TAGS = ("PI-101A.PV", "TI-101A.PV")
READING = "sensor_tag string, event_ts timestamp, lateness_s double, event_date date"
WINDOW = "sensor_tag string, window_size string, window_start timestamp, window_date date, n bigint"


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    s = (SparkSession.builder.master("local[1]").appName("ogx-recon-windows-test")
         .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def readings(minutes: int = 30, late: dict | None = None) -> list[tuple]:
    """One reading per tag every 5 s for `minutes` minutes; `late` maps (tag, minute) -> lateness_s."""
    late = late or {}
    return [(tag, T0 + timedelta(minutes=m, seconds=s), late.get((tag, m), 1.0) if s == 0 else 1.0, DAY)
            for tag in TAGS for m in range(minutes) for s in range(0, 60, 5)]


def windows(rows: list[tuple], size_min: int, drop: set | None = None) -> list[tuple]:
    """The windows a correct aggregation writes; `drop` holds (tag, minute) whose first reading is lost."""
    drop = drop or set()
    size = "1 minute" if size_min == 1 else f"{size_min} minutes"
    n: dict = {}
    for tag, ts, _, _ in rows:
        m = (ts - T0).seconds // 60
        if ts.second == 0 and (tag, m) in drop:
            continue
        start = T0 + timedelta(minutes=m // size_min * size_min)
        n[(tag, start)] = n.get((tag, start), 0) + 1
    return [(tag, size, start, start.date(), c) for (tag, start), c in n.items()]


def check(spark, rows, w_rows):
    import ogx_common as C
    from reconcile import Recon, window_checks

    r = Recon(spark, C.Names("x"), DAY)
    window_checks(r, spark.createDataFrame(w_rows, WINDOW), spark.createDataFrame(rows, READING))
    return {x[5]: (x[6], x[7], x[9], x[10]) for x in r.rows}


def test_both_sizes_complete_match(spark):
    rows = readings()
    got = check(spark, rows, windows(rows, 1) + windows(rows, 15))
    assert set(got) == {"window_records", "window_records_15m"}
    assert all(v[0] == v[1] == len(rows) and v[2] == "MATCHED" for v in got.values())


def test_15_minute_windows_short_of_on_time_readings_mismatch(spark):
    """The live-mode defect: readings sent a few minutes late lost from a closed quarter hour."""
    late = {(TAGS[0], 14): 300.0, (TAGS[1], 14): 300.0, (TAGS[0], 29): 480.0}
    rows = readings(late=late)
    got = check(spark, rows, windows(rows, 1) + windows(rows, 15, drop=set(late)))
    assert got["window_records"][2] == "MATCHED"
    assert got["window_records_15m"][:3] == (len(rows), len(rows) - 3, "MISMATCH")
    assert "15-minute windows hold" in got["window_records_15m"][3]


def test_readings_past_the_lateness_are_late(spark):
    late = {(TAGS[0], 3): 900.0, (TAGS[1], 20): 1200.0}
    rows = readings(late=late)
    got = check(spark, rows, windows(rows, 1, drop=set(late)) + windows(rows, 15, drop=set(late)))
    for name in ("window_records", "window_records_15m"):
        assert got[name][:3] == (len(rows), len(rows) - 2, "LATE"), name
    assert "after the 10-minute watermark" in got["window_records_15m"][3]


def test_more_missing_than_late_is_a_mismatch(spark):
    late = {(TAGS[0], 3): 900.0}
    rows = readings(late=late)
    got = check(spark, rows, windows(rows, 1) + windows(rows, 15, drop={(TAGS[0], 3), (TAGS[1], 7)}))
    assert got["window_records_15m"][2] == "MISMATCH"
    assert got["window_records"][2] == "MATCHED"

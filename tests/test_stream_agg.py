"""stream_telemetry_agg on local Spark + Iceberg, in live-style micro-batches: one bronze snapshot
per minute of event time into a running query (1 s trigger), which advances its watermark between
batches as the CDE job does.

  - the old plan (one aggregation over both window sizes, watermark on w_end) drops the 1-minute
    windows after a quarter hour starts; the per-size plan keeps them, and still drops a reading
    that arrives past its 1-minute window's lateness while its 15-minute window takes it
  - --repair-date recomputes a date's 1-minute windows from bronze
  - --resume-from starts a new checkpoint after the last snapshot the old one committed: nothing
    read twice, nothing skipped, also when no snapshot has arrived since

Needs Java and the Iceberg runtime (Maven, or ~/.ivy2 cache). OGX_SKIP_SPARK_TESTS=1 skips it.
"""
import importlib.util
import os
import shutil
import time
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
pytestmark = pytest.mark.skipif(os.environ.get("OGX_SKIP_SPARK_TESTS") == "1" or not shutil.which("java"),
                                reason="local Spark + Iceberg test")

DAY = "2026-12-08"
TAGS = ("PI-101A.PV", "TI-101A.PV")
T0 = datetime(2026, 12, 8, 15, 0)
WINDOW_SIZES = ("1 minute", "15 minutes")
SCHEMA = "sensor_tag string, event_ts timestamp, value double, unit string, quality string, lateness_s double, event_date date"


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    os.environ.setdefault("OGX_LOCAL_CATALOG", "hadoop")
    run_local = _load(ROOT / "scripts" / "run_local.py", "ogx_run_local_test")
    spark = run_local.local_spark(tmp_path_factory.mktemp("warehouse"), driver_memory="2g")
    agg = run_local.load_job("stream_telemetry_agg.py")
    yield spark, agg, tmp_path_factory.mktemp("checkpoints")
    spark.stop()


def minute_rows(minute: int, start: datetime = T0) -> list[tuple]:
    t = start + timedelta(minutes=minute)
    return [(tag, t + timedelta(seconds=s), 100.0 + s, "psi", "GOOD", 1.0, t.date())
            for tag in TAGS for s in range(0, 60, 5)]


def append(spark, prefix: str, rows: list[tuple]) -> None:
    import ogx_common as C

    table = f"{prefix}_bronze.sensor_reading"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {prefix}_bronze")
    df = spark.createDataFrame(rows, SCHEMA)
    if C.table_exists(spark, table):
        df.writeTo(table).append()
    else:
        C._create(df, table, ["event_date"]).create()


def _rows(q) -> int:
    return sum(p["numInputRows"] if isinstance(p, dict) else p.numInputRows for p in q.recentProgress)


def per_branch(n: int) -> int:
    """The fixed plan scans bronze once per window size, and Spark counts each scan's rows."""
    return n * len(WINDOW_SIZES)


def run_fixed(spark, agg, ck: Path, prefix: str, *extra: str) -> int:
    return _rows(agg.run(spark, ["--db-prefix", prefix, "--checkpoints", str(ck), "--trigger", "available-now", *extra]))


def legacy_query(spark, agg, ck: Path, prefix: str, name: str = "agg", available_now: bool = False):
    """The plan before the fix: every size exploded into one aggregation, watermark on w_end."""
    import ogx_common as C

    names = C.Names(prefix)
    readings = (spark.readStream.format("iceberg").option("streaming-skip-delete-snapshots", "true")
                .option("streaming-skip-overwrite-snapshots", "true").load(names.t("bronze", "sensor_reading")))
    base = agg.with_windows(agg.normalised(readings), agg.SPARK_CFG["windows"]).withWatermark("w_end", "10 minutes")
    w = (agg.windowed(base).writeStream.outputMode("update").foreachBatch(agg.merge_batch(names))
         .option("checkpointLocation", f"{C.as_uri(str(ck))}/{name}"))
    return w.trigger(availableNow=True).start() if available_now else w.trigger(processingTime="1 second").start()


def run_legacy(spark, agg, ck: Path, prefix: str) -> int:
    q = legacy_query(spark, agg, ck, prefix, available_now=True)
    q.awaitTermination()
    return _rows(q)


def settle(q) -> None:
    """All appended data processed, then the no-data batch that moves the watermark."""
    q.processAllAvailable()
    seen = len(q.recentProgress)
    deadline = time.time() + 4
    while time.time() < deadline and len(q.recentProgress) == seen:
        time.sleep(0.2)
    q.processAllAvailable()


def updated_at(spark, prefix: str) -> dict:
    spark.sql(f"REFRESH TABLE {prefix}_silver.sensor_window")
    rows = spark.sql(f"SELECT sensor_tag, window_size, window_start, _updated_at FROM {prefix}_silver.sensor_window").collect()
    return {(r["sensor_tag"], r["window_size"], r["window_start"]): r["_updated_at"] for r in rows}


def windows(spark, prefix: str, size: str) -> dict:
    spark.sql(f"REFRESH TABLE {prefix}_silver.sensor_window")   # the streaming batches write from a cloned session
    rows = spark.sql(f"SELECT sensor_tag, window_start, n FROM {prefix}_silver.sensor_window "
                     f"WHERE window_size = '{size}'").collect()
    return {(r["sensor_tag"], r["window_start"]): r["n"] for r in rows}


def test_live_batches_keep_1_minute_windows_and_repair(env):
    spark, agg, ck = env
    late_ok = ("PI-101A.PV", T0 + timedelta(minutes=5, seconds=30), 1.0, "psi", "GOOD", 510.0, T0.date())
    too_late = ("PI-101A.PV", T0 + timedelta(minutes=1, seconds=10), 1.0, "psi", "GOOD", 1080.0, T0.date())
    total = 0
    for prefix in ("lg", "fx"):
        append(spark, prefix, minute_rows(0))
    total += len(minute_rows(0))
    lg = legacy_query(spark, agg, ck / "lg", "lg")
    fx = agg.start(spark, agg.parser().parse_known_args(
        ["--db-prefix", "fx", "--checkpoints", str(ck / "fx"), "--trigger", "1 second"])[0])
    try:
        settle(lg), settle(fx)
        for minute in range(1, 20):
            rows = minute_rows(minute) + ([late_ok] if minute == 14 else []) + ([too_late] if minute == 19 else [])
            total += len(rows)
            for prefix in ("lg", "fx"):
                append(spark, prefix, rows)
            settle(lg), settle(fx)
    finally:
        lg.stop(), fx.stop()

    lg1, fx1, fx15 = windows(spark, "lg", "1 minute"), windows(spark, "fx", "1 minute"), windows(spark, "fx", "15 minutes")
    # the defect: after 15:15 the 15-minute windows' end (15:30) put the shared watermark at 15:20
    after_quarter = [T0 + timedelta(minutes=m) for m in range(16, 20)]
    assert all((t, ts) not in lg1 for t in TAGS for ts in after_quarter)
    assert sum(lg1.values()) < total - 1
    # the fix: every 1-minute window, the late-but-allowed reading in, the too-late one only in 15 minutes
    assert len(fx1) == 20 * len(TAGS)
    assert sum(fx1.values()) == total - 1
    assert fx1[("PI-101A.PV", T0 + timedelta(minutes=5))] == 13
    assert fx1[("PI-101A.PV", T0 + timedelta(minutes=1))] == 12
    assert sum(fx15.values()) == total

    counts = agg.run(spark, ["--db-prefix", "lg", "--checkpoints", str(ck / "lg"), "--repair-date", DAY])
    assert counts["1 minute"] == (20 * len(TAGS), total)
    rep1 = windows(spark, "lg", "1 minute")
    assert sum(rep1.values()) == total
    assert {k: v for k, v in rep1.items() if k != ("PI-101A.PV", T0 + timedelta(minutes=1))} == \
           {k: v for k, v in fx1.items() if k != ("PI-101A.PV", T0 + timedelta(minutes=1))}


def test_resume_from_old_checkpoint_reads_each_snapshot_once(env):
    spark, agg, ck = env
    ck = ck / "cut"
    phase1 = 0
    for minute in range(10):
        rows = minute_rows(minute)
        phase1 += len(rows)
        append(spark, "ct", rows)
        run_legacy(spark, agg, ck, "ct")
    before = windows(spark, "ct", "1 minute")
    stamped = updated_at(spark, "ct")

    # cut over with nothing new in bronze: the new checkpoint reads nothing (not the whole table)
    assert run_fixed(spark, agg, ck, "ct", "--resume-from", "agg") == 0
    later = T0 + timedelta(hours=1)
    phase2 = [r for m in range(5) for r in minute_rows(m, later)]
    for m in range(5):
        append(spark, "ct", minute_rows(m, later))
    assert run_fixed(spark, agg, ck, "ct", "--resume-from", "agg") == per_branch(len(phase2))
    # agg_v2 has read a snapshot now: --resume-from is ignored, the checkpoint carries on
    append(spark, "ct", minute_rows(5, later))
    assert run_fixed(spark, agg, ck, "ct", "--resume-from", "agg") == per_branch(len(minute_rows(5, later)))

    after = windows(spark, "ct", "1 minute")
    assert {k: v for k, v in after.items() if k in before} == before
    assert {k: v for k, v in updated_at(spark, "ct").items() if k in stamped} == stamped   # not re-read
    new = {k: v for k, v in after.items() if k not in before}
    assert len(new) == 6 * len(TAGS) and set(new.values()) == {12}

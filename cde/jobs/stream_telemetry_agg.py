"""
Streaming silver: bronze.sensor_reading (an Iceberg table read as a stream) to silver.sensor_window,
as a long-running CDE Spark Structured Streaming job (rsingh-ogx-stream-agg).

  normalise  bar -> psi (x 14.5038, config/streaming.json units); the original unit is kept in
             the row count by unit, so the mid-stream unit change on PI-105A stays visible
  windows    1-minute and 15-minute tumbling windows per tag on event time, one aggregation per
             size with its own watermark on the window end (spark.lateness in
             config/streaming.json, 10 minutes): a reading up to that long after its window's end
             updates the window; later than that it is dropped and counted by the stream recon as
             LATE. Spark keeps one watermark per query, the minimum of the sizes' watermarks
             (multipleWatermarkPolicy min), so a window is kept at least its size's lateness.
             One aggregation over both sizes shared a watermark set by the 15-minute windows'
             ends, up to 15 minutes ahead of event time: in live micro-batches it closed the
             open 1-minute windows early in each quarter hour (2026-12-08 recon MISMATCH)
  measures   count, min, max, mean, standard deviation, slope (least squares, per hour), late
             count (sent > 60 s after its event time), readings in bar, quality BAD / UNCERTAIN
  flags      flat (zero variance with enough readings), stuck (a flat 15-minute window), breach
             (max above the measurement's high threshold)
  write      foreachBatch in update mode: each batch's changed windows are MERGEd into
             silver.sensor_window on (sensor_tag, window_size, window_start), so a late event
             corrects its window instead of duplicating it
  checkpoint <checkpoints>/agg_v2. --resume-from agg starts a new checkpoint after the last
             bronze snapshot the old one committed (stream-from-timestamp), so nothing is read
             twice or skipped; ignored once the new checkpoint has read a snapshot. Cut over
             while no readings arrive: windows still open in the old query's state are not
             carried over
  repair     --repair-date D [--repair-sizes "1 minute"]: a batch that recomputes the date's
             windows from bronze and MERGEs them (every reading, the very late ones included)

  spark-submit stream_telemetry_agg.py [--checkpoints URI] [--trigger 60s|available-now]
               [--checkpoint-name agg_v2] [--resume-from agg]
  spark-submit stream_telemetry_agg.py --repair-date 2026-12-08
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ogx_common as C  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

STREAM = C.load_json("config/streaming.json")
SPARK_CFG = STREAM["spark"]
QUERY = "stream-agg"
KIND = {"PI": "pressure_psi", "TI": "temperature_c", "VI": "vibration_mm_s", "CP": "wall_loss_mm_y"}
WINDOW_SCHEMA = (
    "sensor_tag string, tag_prefix string, measurement string, window_size string, window_start timestamp, "
    "window_end timestamp, n bigint, min_value double, max_value double, mean_value double, std_value double, "
    "slope_per_h double, n_late bigint, n_bar bigint, n_bad bigint, n_uncertain bigint, first_event_ts timestamp, "
    "last_event_ts timestamp, is_flat boolean, is_stuck boolean, is_breach boolean, high_threshold double, "
    "window_date date, _updated_at timestamp, _batch string")


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db-prefix", default=C.DEFAULT_PREFIX)
    p.add_argument("--checkpoints", default=C.sibling(C.DEFAULT_LANDING, "checkpoints"))
    p.add_argument("--trigger", default=f"{SPARK_CFG['trigger_seconds']} seconds")
    p.add_argument("--await-seconds", type=int, default=0)
    p.add_argument("--checkpoint-name", default="agg_v2")
    p.add_argument("--resume-from", default=None, help="old checkpoint name: start after its last committed snapshot")
    p.add_argument("--repair-date", default=None, help="recompute this date's windows from bronze, then exit")
    p.add_argument("--repair-sizes", default="1 minute", help="comma-separated window sizes for --repair-date")
    p.add_argument("--source", default=None, help="ignored (the source is the bronze table)")
    p.add_argument("--input", default=None, help="ignored")
    return p


def normalised(df: DataFrame) -> DataFrame:
    bar = F.col("unit") == "bar"
    prefix = F.regexp_extract("sensor_tag", r"^([A-Z]+)-", 1)
    kind = F.create_map(*[x for k, v in KIND.items() for x in (F.lit(k), F.lit(v))])[prefix]
    return df.select(
        "sensor_tag", prefix.alias("tag_prefix"), kind.alias("measurement"), "event_ts", "quality",
        F.when(bar, F.col("value") * STREAM["units"]["bar_to_psi"]).otherwise(F.col("value")).alias("value"),
        bar.alias("was_bar"), (F.col("lateness_s") > 60).alias("is_late"),
        (F.unix_millis("event_ts") % 86_400_000 / 1000.0).alias("t"))


def _seconds(size: str) -> int:
    n, unit = size.split()
    return int(n) * {"minute": 60, "minutes": 60, "hour": 3600, "hours": 3600}[unit]


def with_windows(df: DataFrame, sizes: list[str]) -> DataFrame:
    """Each reading once per window size, with its window's start and end."""
    sizes_col = F.explode(F.array(*[F.struct(F.lit(s).alias("size"), F.lit(_seconds(s)).alias("secs"))
                                     for s in sizes]))
    x = df.withColumn("_ws", sizes_col)
    start_s = F.floor(F.unix_seconds("event_ts") / F.col("_ws.secs")) * F.col("_ws.secs")
    return (x.withColumn("window_size", F.col("_ws.size"))
            .withColumn("w_end", F.timestamp_seconds(start_s + F.col("_ws.secs")))
            .withColumn("w_start", F.timestamp_seconds(start_s)).drop("_ws"))


def windowed(df: DataFrame) -> DataFrame:
    n = F.count("*")
    st, stt, sv, stv = F.sum("t"), F.sum(F.col("t") * F.col("t")), F.sum("value"), F.sum(F.col("t") * F.col("value"))
    denom = n * stt - st * st
    return (df.groupBy("sensor_tag", "tag_prefix", "measurement", "window_size", "w_end")
            .agg(n.alias("n"), F.min("value").alias("min_value"), F.max("value").alias("max_value"),
                 F.avg("value").alias("mean_value"), F.stddev_pop("value").alias("std_value"),
                 F.when(denom > 0, (n * stv - st * sv) / denom * 3600.0).alias("slope_per_h"),
                 F.sum(F.col("is_late").cast("int")).cast("bigint").alias("n_late"),
                 F.sum(F.col("was_bar").cast("int")).cast("bigint").alias("n_bar"),
                 F.sum((F.col("quality") == "BAD").cast("int")).cast("bigint").alias("n_bad"),
                 F.sum((F.col("quality") == "UNCERTAIN").cast("int")).cast("bigint").alias("n_uncertain"),
                 F.min("event_ts").alias("first_event_ts"), F.max("event_ts").alias("last_event_ts"),
                 F.min("w_start").alias("w_start")))


def lateness(size: str) -> str:
    return SPARK_CFG.get("lateness", {}).get(size, SPARK_CFG["watermark"])


def windows_per_size(readings: DataFrame, sizes: list[str], streaming: bool = True) -> DataFrame:
    """One aggregation per window size, each watermarked on its own window end, unioned for the
    MERGE (same columns, same keys)."""
    out = None
    for size in sizes:
        x = with_windows(readings, [size])
        agg = windowed(x.withWatermark("w_end", lateness(size)) if streaming else x)
        out = agg if out is None else out.unionByName(agg)
    return out


def finish(df: DataFrame, batch_key: str) -> DataFrame:
    th = STREAM["thresholds"]
    high = F.create_map(*[x for k, v in th.items() for x in (F.lit(k), F.lit(float(v["high"])))])[F.col("measurement")]
    over = STREAM.get("threshold_overrides", {})
    if over:
        high = F.coalesce(F.create_map(*[x for k, v in over.items() for x in (F.lit(k), F.lit(float(v)))])[
            F.substring("sensor_tag", 1, 4)], high)
    mins = SPARK_CFG["min_readings_per_window"]
    enough = F.col("n") >= F.create_map(*[x for k, v in mins.items() for x in (F.lit(k), F.lit(v))])[F.col("window_size")]
    flat = enough & (F.coalesce(F.col("std_value"), F.lit(1.0)) < 1e-9)
    return df.select(
        "sensor_tag", "tag_prefix", "measurement", "window_size", F.col("w_start").alias("window_start"),
        F.col("w_end").alias("window_end"), "n", "min_value", "max_value", "mean_value", "std_value", "slope_per_h",
        "n_late", "n_bar", "n_bad", "n_uncertain", "first_event_ts", "last_event_ts", flat.alias("is_flat"),
        (flat & (F.col("window_size") == "15 minutes")).alias("is_stuck"),
        (F.col("max_value") > high).alias("is_breach"), high.alias("high_threshold"),
        F.to_date(F.col("w_start")).alias("window_date"), F.current_timestamp().alias("_updated_at"),
        F.lit(batch_key).alias("_batch"))


def merge_windows(names: C.Names, df: DataFrame, batch_key: str) -> None:
    spark = df.sparkSession
    target = names.t("silver", "sensor_window")
    out = finish(df, batch_key)
    C.ensure_table(spark, target, WINDOW_SCHEMA, ["window_date"])
    out.createOrReplaceTempView("ogx_window_updates")
    spark.sql(f"""
        MERGE INTO {target} t USING ogx_window_updates s
        ON t.sensor_tag = s.sensor_tag AND t.window_size = s.window_size AND t.window_start = s.window_start
           AND t.window_date = s.window_date
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def merge_batch(names: C.Names):
    def batch(df: DataFrame, batch_id: int) -> None:
        merge_windows(names, df, f"{QUERY}:{batch_id}")
        print(f"batch {batch_id}: windows merged into {names.t('silver', 'sensor_window')}", flush=True)

    return batch


def last_commit(fs, checkpoint: str) -> tuple[int, dict] | None:
    """The last committed batch of a checkpoint and its source's end offset. offsets/<n> holds
    'v1', the batch metadata, then one offset per source (Iceberg: snapshot_id, position)."""
    done = [int(n) for n, _ in fs.list(f"{checkpoint}/commits") if n.isdigit()]
    if not done:
        return None
    n = max(done)
    lines = fs.read_text(f"{checkpoint}/offsets/{n}").splitlines()
    return n, json.loads(lines[2])


def resume_from_timestamp(spark, fs, checkpoints: str, old: str, new: str, source: str) -> int | None:
    """stream-from-timestamp for a new checkpoint: 1 ms after the commit of the last snapshot the
    old checkpoint consumed in full. None once the new checkpoint has read a snapshot of its own; a
    batch committed before any new snapshot arrived holds Iceberg's start offset, which picks the
    starting snapshot from this option on every run."""
    mine = last_commit(fs, f"{checkpoints}/{new}")
    if mine is not None and int(mine[1].get("snapshot_id", -1)) >= 0:
        return None
    last = last_commit(fs, f"{checkpoints}/{old}")
    if last is None:
        raise SystemExit(f"{old}: no committed batch to resume from")
    n, off = last
    snap_id, position = int(off["snapshot_id"]), int(off["position"])
    if snap_id < 0 or off.get("scan_all_files"):
        raise SystemExit(f"{old} batch {n}: offset {off} is not a consumed snapshot")
    rows = spark.sql(f"SELECT unix_millis(committed_at) ms, summary['added-data-files'] files "
                     f"FROM {source}.snapshots WHERE snapshot_id = {snap_id}").collect()
    if not rows:
        raise SystemExit(f"{old} batch {n}: snapshot {snap_id} is no longer in {source} (expired)")
    if position != int(rows[0]["files"] or 0):
        raise SystemExit(f"{old} batch {n}: snapshot {snap_id} read to file {position} of {rows[0]['files']}")
    print(f"{QUERY}: resuming after {old} batch {n}, snapshot {snap_id} (committed {rows[0]['ms']} ms)", flush=True)
    return int(rows[0]["ms"]) + 1


def repair(spark, names: C.Names, day: date, sizes: list[str]) -> dict:
    src = spark.table(names.t("bronze", "sensor_reading")).where(F.col("event_date") == F.lit(day.isoformat()).cast("date"))
    w = windows_per_size(normalised(src), sizes, streaming=False)
    w = w.where(F.to_date("w_start") == F.lit(day.isoformat()).cast("date")).persist()
    counts = {r["window_size"]: (r["windows"], r["readings"]) for r in
              w.groupBy("window_size").agg(F.count("*").alias("windows"), F.sum("n").alias("readings")).collect()}
    merge_windows(names, w, f"repair:{day.isoformat()}")
    w.unpersist()
    print(f"repair {day}: " + ", ".join(f"{s} {c[0]} windows / {c[1]} readings" for s, c in counts.items())
          + f" merged into {names.t('silver', 'sensor_window')}", flush=True)
    return counts


def run(spark, argv=None):
    args, _ = parser().parse_known_args(argv)
    q = start(spark, args)
    if args.repair_date:
        return q
    if args.await_seconds:
        q.awaitTermination(args.await_seconds)
        q.stop()
    else:
        q.awaitTermination()
    return q


def start(spark, args):
    """The running query (or, with --repair-date, the repair's counts)."""
    C.configure(spark)
    spark.conf.set("spark.sql.streaming.multipleWatermarkPolicy", "min")
    names = C.Names(args.db_prefix)
    C.ensure_databases(spark, names)
    source = names.t("bronze", "sensor_reading")
    if args.repair_date:
        sizes = [s.strip() for s in args.repair_sizes.split(",") if s.strip()]
        unknown = [s for s in sizes if s not in SPARK_CFG["windows"]]
        if unknown:
            raise SystemExit(f"unknown window size(s) {unknown}; configured: {SPARK_CFG['windows']}")
        return repair(spark, names, date.fromisoformat(args.repair_date), sizes)
    checkpoints = C.as_uri(args.checkpoints)
    reader = (spark.readStream.format("iceberg").option("streaming-skip-delete-snapshots", "true")
              .option("streaming-skip-overwrite-snapshots", "true"))
    if args.resume_from:
        ts = resume_from_timestamp(spark, C.filesystem(spark, checkpoints), checkpoints, args.resume_from,
                                   args.checkpoint_name, source)
        if ts is not None:
            reader = reader.option("stream-from-timestamp", str(ts))
    windows = windows_per_size(normalised(reader.load(source)), SPARK_CFG["windows"])
    w = (windows.writeStream.queryName(QUERY).outputMode("update").foreachBatch(merge_batch(names))
         .option("checkpointLocation", f"{checkpoints}/{args.checkpoint_name}"))
    w = w.trigger(availableNow=True) if args.trigger == "available-now" else w.trigger(processingTime=args.trigger)
    q = w.start()
    print(f"{QUERY}: started (from {source}, checkpoint {args.checkpoint_name}, windows "
          + ", ".join(f"{s} lateness {lateness(s)}" for s in SPARK_CFG["windows"]) + f", trigger {args.trigger})",
          flush=True)
    return q


def main() -> int:
    spark = C.get_spark("ogx-stream-agg")
    run(spark, sys.argv[1:])
    return 0


if __name__ == "__main__":
    sys.exit(main())

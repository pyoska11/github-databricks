# Databricks notebook source
import gzip
import hashlib
import json
import os
import time
from datetime import datetime
from pathlib import Path

import requests
from pyspark.sql import functions as F

started = time.monotonic()
dbutils.widgets.text("hour", "2026-12-14-12")
dbutils.widgets.text("input_mode", "direct")
hour = dbutils.widgets.get("hour")
parsed_hour = datetime.strptime(hour, "%Y-%m-%d-%H")
if parsed_hour.strftime("%Y-%m-%d-%H") != hour:
    raise ValueError("Expected a canonical OpenDigger UTC hour")
mode = dbutils.widgets.get("input_mode")
volume = Path("/Volumes/github_activity/benchmark/archives")
archive = volume / f"{hour}.json.gz"
manifest_path = volume / f"{hour}.manifest.json"
source_hour = f"{parsed_hour:%Y-%m-%d}-{parsed_hour.hour}"
base = f"https://gharchive.open-digger.net/{source_hour}"
block_size = 1024 * 1024
metrics = {"hour": hour, "input_mode": mode}

(volume / "_phase0_probe.txt").write_text("phase0\n")
assert (volume / "_phase0_probe.txt").read_text() == "phase0\n"
spark.sql("CREATE TABLE IF NOT EXISTS github_activity.benchmark.smoke USING DELTA AS SELECT 1 AS value")
assert spark.table("github_activity.benchmark.smoke").first().value == 1

if mode == "direct":
    download_start = time.monotonic()
    digest = hashlib.sha256()
    received = 0
    partial = volume / f"{hour}.partial.gz"
    try:
        with requests.Session() as session:
            response = session.get(f"{base}.manifest.json", timeout=(8, 25))
            metrics["manifest_http_status"] = response.status_code
            print(json.dumps(metrics), flush=True)
            response.raise_for_status()
            manifest = response.json()
            expected = manifest["compressed_bytes"]
            if manifest["hour_utc"] != hour or not 0 < expected <= 1024**3:
                raise ValueError("Unexpected manifest hour or archive size")
            with session.get(f"{base}.json.gz", stream=True, timeout=(8, 25)) as response:
                metrics["archive_http_status"] = response.status_code
                print(json.dumps(metrics), flush=True)
                response.raise_for_status()
                with partial.open("wb") as output:
                    for chunk in response.iter_content(chunk_size=block_size):
                        received += len(chunk)
                        if received > expected or time.monotonic() - download_start > 600:
                            raise ValueError("Archive exceeded the byte or time bound")
                        digest.update(chunk)
                        output.write(chunk)
        if received != expected or digest.hexdigest() != manifest["sha256"]:
            raise ValueError("Compressed bytes or SHA-256 disagree with manifest")
        os.replace(partial, archive)
        manifest_path.write_text(json.dumps(manifest))
    except Exception as exc:
        metrics.update(download_seconds=round(time.monotonic() - download_start, 2),
                       received_bytes=received, download_error=f"{type(exc).__name__}: {exc}")
        raise RuntimeError(json.dumps(metrics)) from exc
    metrics["download_seconds"] = round(time.monotonic() - download_start, 2)
elif mode == "staged":
    manifest = json.loads(manifest_path.read_text())
else:
    raise ValueError(f"Unexpected input mode: {mode}")

validation_start = time.monotonic()
with archive.open("rb") as compressed:
    sha256 = hashlib.file_digest(compressed, "sha256").hexdigest()
compressed_bytes = archive.stat().st_size
if (manifest["hour_utc"], manifest["compressed_bytes"], manifest["sha256"]) != (
    hour, compressed_bytes, sha256
):
    raise ValueError("Archive identity, size or SHA-256 disagree with manifest")
with gzip.open(archive, "rb") as uncompressed:
    expanded_bytes = sum(iter(lambda: len(uncompressed.read(block_size)), 0))
metrics.update(compressed_bytes=compressed_bytes, uncompressed_bytes=expanded_bytes,
               sha256=sha256, gzip_and_checksum_seconds=round(time.monotonic() - validation_start, 2))

parse_start = time.monotonic()
schema = "id STRING, type STRING, created_at STRING, repo STRUCT<id: BIGINT, name: STRING>, payload STRUCT<action: STRING, pull_request: STRUCT<merged: BOOLEAN>>, _corrupt_record STRING"
events = spark.read.text(str(archive)).select(
    F.from_json("value", schema).alias("event")
).select("event.*")

counts = {row.type or "(missing)": row["count"] for row in events.groupBy("type").count().collect()}
if sum(counts.values()) != manifest["event_count"] or counts.get("(missing)", 0):
    raise ValueError(f"Archive row count or event type check failed: {counts}")
metrics.update(type_counts=counts, parse_and_count_seconds=round(time.monotonic() - parse_start, 2))

write_start = time.monotonic()
bronze = events.where(F.col("type").isin("WatchEvent", "ForkEvent", "PullRequestEvent", "IssuesEvent"))
bronze.select(
    F.lit(hour).alias("source_hour"), "id", "type", "created_at",
    F.col("repo.id").alias("repo_id"), F.col("repo.name").alias("repo_name"),
    F.col("payload.action").alias("action"), F.col("payload.pull_request.merged").alias("merged"),
).write.format("delta").mode("overwrite").option(
    "replaceWhere", f"source_hour = '{hour}'"
).saveAsTable("github_activity.benchmark.bronze")
metrics["bronze_write_seconds"] = round(time.monotonic() - write_start, 2)
metrics["notebook_seconds"] = round(time.monotonic() - started, 2)
dbutils.notebook.exit(json.dumps(metrics))

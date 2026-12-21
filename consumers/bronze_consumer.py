"""
bronze_consumer.py

Append-only Bronze ingestion for the AIOps Incident Intelligence Platform.

Architecture:
    Redpanda/Kafka -> Bronze Parquet -> Silver Deduplication

Features:
- JSON deserialization with malformed-message preservation.
- Kafka header metadata fallback.
- Append-only Parquet storage.
- Partitioned output by dataset and ingest_date.
- UUID-based batch filenames.
- Atomic Parquet writes.
- Explicit per-partition Kafka offset commits after persistence.
- No offset commits on empty polls.
- Capped exponential commit retry.
- Atomic JSON metrics output.
- Accurate partial-write tracking.

Deduplication is intentionally handled in Silver using:
- (dataset, topic, event_id) when event_id is present.
- (topic, partition, offset) otherwise.
"""

import argparse
import hashlib
import json
import logging
import math
import os
import re
import time
import uuid

from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from kafka import KafkaConsumer
from kafka.structs import OffsetAndMetadata, TopicPartition


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parents[1]

DEFAULT_TOPIC = "raw-logs"
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_GROUP_ID = "bronze-log-consumer"

DEFAULT_OUTPUT_DIR = BASE_DIR / "data" / "bronze"
DEFAULT_METRICS_FILE = DEFAULT_OUTPUT_DIR / "bronze_metrics.json"

DEFAULT_MAX_MESSAGES = 500
DEFAULT_TIMEOUT_MS = 10000

DEFAULT_COMMIT_RETRIES = 3
DEFAULT_COMMIT_BACKOFF_SEC = 0.5

MAX_COMMIT_BACKOFF_SEC = 30.0


# ============================================================
# BRONZE SCHEMA
# ============================================================

BRONZE_SCHEMA = pa.schema(
    [
        ("topic", pa.string()),
        ("partition", pa.int64()),
        ("offset", pa.int64()),
        ("schema_version", pa.string()),
        ("event_id", pa.string()),
        ("dataset", pa.string()),
        ("line_number", pa.int64()),
        ("ingested_at", pa.string()),
        ("encoding_replaced", pa.bool_()),
        ("raw_line", pa.string()),
    ]
)


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ============================================================
# UTILITY FUNCTIONS
# ============================================================

def to_optional_str(value: Any) -> Optional[str]:
    if value is None:
        return None

    return str(value)


def to_optional_int(value: Any) -> Optional[int]:
    if value is None:
        return None

    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def to_optional_bool(value: Any) -> Optional[bool]:
    if value is None:
        return None

    if isinstance(value, bool):
        return value

    if isinstance(value, str):
        value = value.strip().lower()

        if value in {"true", "1"}:
            return True

        if value in {"false", "0"}:
            return False

    if isinstance(value, int) and value in (0, 1):
        return bool(value)

    return None


def extract_headers(msg: Any) -> Dict[str, str]:
    """Decode Kafka headers into a dictionary."""

    headers: Dict[str, str] = {}

    for key, value in getattr(msg, "headers", None) or []:

        if key is None or value is None:
            continue

        decoded_key = (
            key.decode("utf-8", errors="replace")
            if isinstance(key, bytes)
            else str(key)
        )

        decoded_value = (
            value.decode("utf-8", errors="replace")
            if isinstance(value, bytes)
            else str(value)
        )

        headers[decoded_key] = decoded_value

    return headers


def safe_partition_value(value: Optional[str]) -> str:
    """
    Create a filesystem-safe dataset partition name.

    Case is normalized before hashing.
    A SHA-256 prefix helps distinguish values that produce
    the same filesystem-safe slug.
    """

    if not value or not value.strip():
        return "unknown"

    canonical = value.strip().lower()

    slug = (
        re.sub(
            r"[^a-z0-9_-]+",
            "_",
            canonical,
        ).strip("_")
        or "dataset"
    )

    digest = hashlib.sha256(
        canonical.encode("utf-8")
    ).hexdigest()[:8]

    return f"{slug}_{digest}"


# ============================================================
# EXPLICIT KAFKA OFFSET CALCULATION
# ============================================================

def build_offsets_to_commit(
    rows: List[Dict[str, Any]],
) -> Dict[TopicPartition, OffsetAndMetadata]:
    """
    Build explicit next-offset commit targets per Kafka partition.

    The committed offset is max consumed offset + 1.
    """

    max_offsets: Dict[TopicPartition, int] = {}

    for row in rows:

        topic = row.get("topic")
        partition = row.get("partition")
        offset = row.get("offset")

        if topic is None or partition is None or offset is None:
            continue

        topic_partition = TopicPartition(
            str(topic),
            int(partition),
        )

        current_max = max_offsets.get(topic_partition)

        if current_max is None or int(offset) > current_max:
            max_offsets[topic_partition] = int(offset)

    return {
        topic_partition: OffsetAndMetadata(
            max_offset + 1,
            "",
        )
        for topic_partition, max_offset in max_offsets.items()
    }


# ============================================================
# CONFIGURATION VALIDATION
# ============================================================

def validate_config(
    topic: str,
    bootstrap: str,
    group_id: str,
    max_messages: int,
    timeout_ms: int,
    commit_retries: int,
    commit_backoff_sec: float,
) -> List[str]:

    if not topic or not topic.strip():
        raise ValueError("Kafka topic cannot be empty.")

    if not group_id or not group_id.strip():
        raise ValueError("Consumer group ID cannot be empty.")

    if max_messages <= 0:
        raise ValueError(
            "max_messages must be greater than zero."
        )

    if timeout_ms <= 0:
        raise ValueError(
            "timeout_ms must be greater than zero."
        )

    if commit_retries < 0:
        raise ValueError(
            "commit_retries cannot be negative."
        )

    if (
        not math.isfinite(commit_backoff_sec)
        or commit_backoff_sec < 0
    ):
        raise ValueError(
            "commit_backoff_sec must be finite and non-negative."
        )

    bootstrap_servers = [
        item.strip()
        for item in bootstrap.split(",")
        if item.strip()
    ]

    if not bootstrap_servers:
        raise ValueError(
            "At least one Kafka broker is required."
        )

    return bootstrap_servers


# ============================================================
# MESSAGE PROCESSING
# ============================================================

def process_message(msg: Any) -> Dict[str, Any]:
    """
    Convert a Kafka message into a Bronze record.

    Malformed JSON is preserved in raw_line.
    Kafka headers provide fallback metadata.
    """

    headers = extract_headers(msg)

    raw_value = msg.value

    try:

        record = (
            json.loads(raw_value)
            if raw_value is not None
            else {}
        )

        if not isinstance(record, dict):
            record = {
                "raw_line": raw_value
            }

    except (json.JSONDecodeError, TypeError):

        logger.warning(
            "Malformed JSON at partition=%s offset=%s",
            msg.partition,
            msg.offset,
        )

        record = {
            "raw_line": raw_value
        }

    raw_line = record.get(
        "raw_line",
        raw_value,
    )

    return {
        "topic": to_optional_str(msg.topic),

        "partition": to_optional_int(
            msg.partition
        ),

        "offset": to_optional_int(
            msg.offset
        ),

        "schema_version": to_optional_str(
            record.get("schema_version")
            or headers.get("schema_version")
        ),

        "event_id": to_optional_str(
            record.get("event_id")
            or headers.get("event_id")
        ),

        "dataset": to_optional_str(
            record.get("dataset")
            or headers.get("dataset")
        ),

        "line_number": to_optional_int(
            record.get("line_number")
        ),

        "ingested_at": (
            to_optional_str(
                record.get("ingested_at")
            )
            or datetime.now(
                timezone.utc
            ).isoformat()
        ),

        "encoding_replaced": to_optional_bool(
            record.get("encoding_replaced")
        ),

        "raw_line": to_optional_str(
            raw_line
        ),
    }


# ============================================================
# ATOMIC PARQUET STORAGE
# ============================================================

def write_parquet_fragment(
    rows: List[Dict[str, Any]],
    output_dir: Path,
    dataset_partition: str,
    ingest_date: str,
) -> Path:
    """
    Write one append-only Parquet fragment.

    Output:
        dataset=<dataset_partition>/
            ingest_date=<date>/
                raw_logs_bronze_<uuid>.parquet

    No historical Parquet files are scanned.
    """

    if not rows:
        raise ValueError(
            "Cannot write an empty Parquet batch."
        )

    partition_dir = (
        output_dir
        / f"dataset={dataset_partition}"
        / f"ingest_date={ingest_date}"
    )

    partition_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    batch_id = uuid.uuid4().hex

    output_file = (
        partition_dir
        / f"raw_logs_bronze_{batch_id}.parquet"
    )

    temporary_file = (
        partition_dir
        / f".tmp_{batch_id}.parquet"
    )

    table = pa.Table.from_pylist(
        rows,
        schema=BRONZE_SCHEMA,
    )

    try:

        pq.write_table(
            table,
            temporary_file,
            compression="snappy",
        )

        # Atomic replacement on the same filesystem.
        os.replace(
            temporary_file,
            output_file,
        )

    finally:

        temporary_file.unlink(
            missing_ok=True
        )

    logger.info(
        "Wrote %d records to %s",
        len(rows),
        output_file,
    )

    return output_file


# ============================================================
# BATCH PERSISTENCE
# ============================================================

def persist_bronze_batch(
    rows: List[Dict[str, Any]],
    output_dir: Path,
    ingest_date: str,
    write_state: Optional[Dict[str, int]] = None,
) -> int:
    """
    Group records by dataset partition and persist each group.

    Updates write_state after every successfully written fragment.
    This preserves accurate partial-write metrics if a later
    dataset fragment fails.
    """

    grouped_rows: Dict[
        str,
        List[Dict[str, Any]]
    ] = defaultdict(list)

    for row in rows:

        partition_key = safe_partition_value(
            row.get("dataset")
        )

        grouped_rows[partition_key].append(row)

    total_written = 0

    for dataset_partition, dataset_rows in grouped_rows.items():

        write_parquet_fragment(
            rows=dataset_rows,
            output_dir=output_dir,
            dataset_partition=dataset_partition,
            ingest_date=ingest_date,
        )

        total_written += len(dataset_rows)

        if write_state is not None:
            write_state["written"] = total_written

    return total_written


# ============================================================
# METRICS
# ============================================================

def save_metrics(
    metrics_file: Path,
    status: str,
    consumed: int,
    written: int,
    failed: int,
    commit_retries_used: int,
    error: Optional[str] = None,
) -> None:
    """
    Save Bronze ingestion metrics atomically.

    records_not_persisted includes records consumed but not
    successfully written to Bronze.
    """

    metrics_file.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    metrics = {
        "layer": "bronze",

        "status": status,

        "timestamp": datetime.now(
            timezone.utc
        ).isoformat(),

        "records_consumed": consumed,

        "records_written": written,

        "failed_records": failed,

        "records_not_persisted": max(
            consumed - written,
            0,
        ),

        "commit_retries_used": commit_retries_used,

        "error": error,
    }

    temporary_file = metrics_file.with_name(
        f".{metrics_file.name}.{uuid.uuid4().hex}.tmp"
    )

    try:

        with temporary_file.open(
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                metrics,
                file,
                indent=4,
            )

            file.write("\n")

        os.replace(
            temporary_file,
            metrics_file,
        )

    finally:

        temporary_file.unlink(
            missing_ok=True
        )

    logger.info(
        "Metrics saved: %s",
        metrics_file,
    )


# ============================================================
# KAFKA OFFSET COMMIT
# ============================================================

def commit_offsets_with_retry(
    consumer: KafkaConsumer,
    offsets: Dict[TopicPartition, OffsetAndMetadata],
    max_retries: int,
    backoff_sec: float,
) -> int:
    """
    Commit explicit Kafka offsets with capped exponential backoff.

    Returns the number of retries used.
    """

    if not offsets:
        raise ValueError(
            "No valid Kafka offsets available for commit."
        )

    for attempt in range(max_retries + 1):

        try:

            consumer.commit(
                offsets=offsets
            )

            return attempt

        except Exception:

            if attempt >= max_retries:
                raise

            sleep_for = min(
                backoff_sec * (2 ** attempt),
                MAX_COMMIT_BACKOFF_SEC,
            )

            logger.warning(
                "Offset commit failed. "
                "Retry %d/%d in %.2f seconds.",
                attempt + 1,
                max_retries,
                sleep_for,
            )

            time.sleep(sleep_for)

    return max_retries


# ============================================================
# CONSUMER SHUTDOWN
# ============================================================

def close_consumer(
    consumer: KafkaConsumer,
) -> None:

    try:

        consumer.close()

    except Exception:

        logger.exception(
            "Error while closing Kafka consumer."
        )


# ============================================================
# MAIN BRONZE INGESTION
# ============================================================

def run_bronze_ingestion(
    topic: str = DEFAULT_TOPIC,
    bootstrap: str = DEFAULT_BOOTSTRAP,
    group_id: str = DEFAULT_GROUP_ID,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    metrics_file: Path = DEFAULT_METRICS_FILE,
    max_messages: int = DEFAULT_MAX_MESSAGES,
    timeout_ms: int = DEFAULT_TIMEOUT_MS,
    commit_retries: int = DEFAULT_COMMIT_RETRIES,
    commit_backoff_sec: float = DEFAULT_COMMIT_BACKOFF_SEC,
) -> int:

    output_dir = Path(output_dir)
    metrics_file = Path(metrics_file)

    bootstrap_servers = validate_config(
        topic=topic,
        bootstrap=bootstrap,
        group_id=group_id,
        max_messages=max_messages,
        timeout_ms=timeout_ms,
        commit_retries=commit_retries,
        commit_backoff_sec=commit_backoff_sec,
    )

    ingest_date = datetime.now(
        timezone.utc
    ).strftime("%Y-%m-%d")

    logger.info("=" * 60)
    logger.info("BRONZE INGESTION STARTED")
    logger.info("=" * 60)

    logger.info(
        "Topic: %s",
        topic,
    )

    logger.info(
        "Broker: %s",
        bootstrap_servers,
    )

    logger.info(
        "Consumer group: %s",
        group_id,
    )

    logger.info(
        "Output: %s",
        output_dir,
    )

    logger.info(
        "Ingest date: %s",
        ingest_date,
    )

    # --------------------------------------------------------
    # CREATE KAFKA CONSUMER
    # --------------------------------------------------------

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: value.decode(
            "utf-8",
            errors="replace",
        ),
        consumer_timeout_ms=timeout_ms,
    )

    consumed = 0
    written = 0
    failed = 0

    commit_retries_used = 0
    offsets_committed = False

    write_state = {
        "written": 0
    }

    rows: List[Dict[str, Any]] = []

    try:

        # ----------------------------------------------------
        # 1. CONSUME MESSAGES
        # ----------------------------------------------------

        for msg in consumer:

            consumed += 1

            try:

                row = process_message(msg)

                rows.append(row)

            except Exception:

                failed += 1

                logger.exception(
                    "Message processing failed at "
                    "partition=%s offset=%s",
                    msg.partition,
                    msg.offset,
                )

                raise

            if consumed >= max_messages:
                break

        # ----------------------------------------------------
        # 2. HANDLE EMPTY INGESTION
        # ----------------------------------------------------

        if not rows:

            logger.info(
                "No messages received."
            )

            save_metrics(
                metrics_file=metrics_file,
                status="empty",
                consumed=consumed,
                written=written,
                failed=failed,
                commit_retries_used=commit_retries_used,
            )

            # Never commit offsets on an empty poll.
            return 0

        # ----------------------------------------------------
        # 3. PERSIST BRONZE FRAGMENTS
        # ----------------------------------------------------

        written = persist_bronze_batch(
            rows=rows,
            output_dir=output_dir,
            ingest_date=ingest_date,
            write_state=write_state,
        )

        # ----------------------------------------------------
        # 4. BUILD EXPLICIT OFFSETS
        # ----------------------------------------------------

        offsets_to_commit = build_offsets_to_commit(
            rows
        )

        # ----------------------------------------------------
        # 5. COMMIT ONLY AFTER SUCCESSFUL PERSISTENCE
        # ----------------------------------------------------

        commit_retries_used = commit_offsets_with_retry(
            consumer=consumer,
            offsets=offsets_to_commit,
            max_retries=commit_retries,
            backoff_sec=commit_backoff_sec,
        )

        offsets_committed = True

        logger.info(
            "Kafka offsets successfully confirmed "
            "for %d partition(s).",
            len(offsets_to_commit),
        )

        # ----------------------------------------------------
        # 6. SAVE SUCCESS METRICS
        # ----------------------------------------------------

        save_metrics(
            metrics_file=metrics_file,
            status="succeeded",
            consumed=consumed,
            written=written,
            failed=failed,
            commit_retries_used=commit_retries_used,
        )

        logger.info("=" * 60)
        logger.info("BRONZE INGESTION COMPLETED")

        logger.info(
            "Consumed: %d",
            consumed,
        )

        logger.info(
            "Written: %d",
            written,
        )

        logger.info(
            "Failed: %d",
            failed,
        )

        logger.info("=" * 60)

        return written

    except Exception as exc:

        # Preserve successful fragment counts even if a later
        # dataset fragment or offset commit fails.
        written = max(
            written,
            write_state["written"],
        )

        logger.exception(
            "Bronze ingestion failed."
        )

        if offsets_committed:

            status = "failed_after_commit"

            logger.error(
                "Offsets were committed, but a later operation failed."
            )

        else:

            status = "failed"

            logger.error(
                "Kafka offsets were not successfully confirmed. "
                "Records may be replayed on the next run."
            )

        # ----------------------------------------------------
        # SAVE FAILURE METRICS
        # ----------------------------------------------------

        try:

            save_metrics(
                metrics_file=metrics_file,
                status=status,
                consumed=consumed,
                written=written,
                failed=failed,
                commit_retries_used=commit_retries_used,
                error=f"{type(exc).__name__}: {exc}",
            )

        except Exception:

            logger.exception(
                "Unable to save failure metrics."
            )

        raise

    finally:

        close_consumer(
            consumer
        )


# ============================================================
# COMMAND-LINE ARGUMENTS
# ============================================================

def parse_args() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Append-only partitioned Bronze Kafka consumer."
        )
    )

    parser.add_argument(
        "--topic",
        default=DEFAULT_TOPIC,
    )

    parser.add_argument(
        "--bootstrap",
        default=DEFAULT_BOOTSTRAP,
    )

    parser.add_argument(
        "--group-id",
        default=DEFAULT_GROUP_ID,
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
    )

    parser.add_argument(
        "--metrics-file",
        type=Path,
        default=DEFAULT_METRICS_FILE,
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=DEFAULT_MAX_MESSAGES,
    )

    parser.add_argument(
        "--timeout-ms",
        type=int,
        default=DEFAULT_TIMEOUT_MS,
    )

    parser.add_argument(
        "--commit-retries",
        type=int,
        default=DEFAULT_COMMIT_RETRIES,
    )

    parser.add_argument(
        "--commit-backoff-sec",
        type=float,
        default=DEFAULT_COMMIT_BACKOFF_SEC,
    )

    return parser.parse_args()


# ============================================================
# ENTRY POINT
# ============================================================

def main() -> None:

    args = parse_args()

    try:

        run_bronze_ingestion(
            topic=args.topic,
            bootstrap=args.bootstrap,
            group_id=args.group_id,
            output_dir=args.output,
            metrics_file=args.metrics_file,
            max_messages=args.max_messages,
            timeout_ms=args.timeout_ms,
            commit_retries=args.commit_retries,
            commit_backoff_sec=args.commit_backoff_sec,
        )

    except Exception as exc:

        logger.error(
            "Bronze consumer terminated: %s",
            exc,
        )

        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()

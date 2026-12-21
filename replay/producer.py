"""
producer.py

Purpose:
    Implements the data ingestion producer component of the AIOps
    log analytics pipeline (Workstream 1: live replay of HDFS and BGL
    logs to Redpanda/Kafka).

Delivery Guarantees:
    The producer supports at-least-once delivery through Kafka acknowledgements
    and retries. Each log event receives a deterministic SHA-256 event_id,
    enabling downstream consumers, Bronze Parquet writers, and dbt models to
    identify and deduplicate duplicate events.

    Exactly-once processing is not guaranteed by the producer alone and
    requires downstream deduplication logic.

    Note on failed_confirmations:
        failed_confirmations counts messages whose delivery could not be
        confirmed within the configured timeout or that returned a delivery
        error. It does not necessarily indicate that the broker failed
        to store those messages.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import inspect
import json
import logging
import math
from pathlib import Path
import time
from typing import Any, Dict, List, Optional, Tuple

from kafka import KafkaProducer


# ---------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------

DEFAULT_TOPIC = "raw-logs"
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_DATASET = "hdfs"
SCHEMA_VERSION = "1.0"

DEFAULT_LIMIT = 100
DEFAULT_START_LINE = 1
DEFAULT_FLUSH_EVERY = 500
DEFAULT_RATE = 0.0
DEFAULT_TIMEOUT = 30.0

FAILED_CONFIRMATIONS_NOTE = (
    "Counts messages whose delivery could not be confirmed within the "
    "configured timeout or that returned a delivery error; does not "
    "necessarily indicate that the broker failed to store those messages."
)

UNCONFIRMED_NOTE = (
    "Accounting remainder: submitted minus delivered minus failed "
    "confirmations. It does not represent a definitive count of messages "
    "absent from the broker."
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------
# Custom Exceptions
# ---------------------------------------------------------------------

class DeliveryBatchError(RuntimeError):
    """Raised when one or more Kafka deliveries fail or time out."""

    def __init__(
        self,
        delivered: int,
        failed: int,
        cause: Exception,
    ) -> None:
        self.delivered = delivered
        self.failed = failed
        self.cause = cause

        super().__init__(
            f"{failed} Kafka message(s) failed delivery confirmation. "
            f"{delivered} message(s) succeeded in this batch."
        )


# ---------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------

def build_event_id(
    dataset: str,
    line_number: int,
    raw_line: str,
) -> str:
    """
    Generate a deterministic SHA-256 event ID.

    Event IDs remain consistent across repeated replays of an unchanged
    source file. Changes to source line positions may generate different IDs.
    """

    material = f"{dataset}:{line_number}:{raw_line}".encode("utf-8")

    return hashlib.sha256(material).hexdigest()


def validate_config(
    file_path: Path,
    dataset: str,
    limit: int,
    start_line: int,
    topic: str,
    bootstrap: str,
    flush_every: int,
    rate: float,
    timeout: float,
) -> List[str]:
    """Validate producer configuration before opening connections."""

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Log file not found: {file_path}"
        )

    if not dataset.strip():
        raise ValueError(
            "Dataset identifier cannot be empty."
        )

    if not topic.strip():
        raise ValueError(
            "Kafka topic cannot be empty."
        )

    if start_line <= 0:
        raise ValueError(
            "start_line must be greater than zero."
        )

    if limit <= 0:
        raise ValueError(
            "Message limit must be greater than zero."
        )

    if flush_every <= 0:
        raise ValueError(
            "flush_every must be greater than zero."
        )

    if not math.isfinite(rate) or rate < 0:
        raise ValueError(
            "Replay rate must be a finite, non-negative number."
        )

    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError(
            "Delivery timeout must be a finite, positive number."
        )

    bootstrap_servers = [
        host.strip()
        for host in bootstrap.split(",")
        if host.strip()
    ]

    if not bootstrap_servers:
        raise ValueError(
            "At least one Kafka broker address is required."
        )

    return bootstrap_servers


def flush_futures(
    futures: List[Any],
    timeout: float = DEFAULT_TIMEOUT,
) -> int:
    """
    Confirm pending Kafka futures using a shared batch deadline.

    Timed-out futures are counted as failed confirmations. A timeout does
    not prove that the broker did not persist the corresponding record.

    Returns:
        Number of messages successfully confirmed.

    Raises:
        DeliveryBatchError:
            If one or more futures fail or exceed the deadline.
    """

    deadline = time.monotonic() + timeout

    delivered = 0
    errors: List[Exception] = []

    for future in futures:
        remaining = max(
            0.0,
            deadline - time.monotonic(),
        )

        try:
            future.get(timeout=remaining)
            delivered += 1

        except Exception as exc:
            errors.append(exc)

    futures.clear()

    if errors:
        raise DeliveryBatchError(
            delivered=delivered,
            failed=len(errors),
            cause=errors[0],
        ) from errors[0]

    return delivered


def apply_replay_rate(
    submitted: int,
    first_event_time: Optional[float],
    rate: float,
) -> None:
    """
    Pace submissions to the configured events-per-second rate.

    A rate of zero disables pacing.
    """

    if rate <= 0 or submitted <= 1 or first_event_time is None:
        return

    target_elapsed = (submitted - 1) / rate
    actual_elapsed = time.monotonic() - first_event_time

    remaining_delay = target_elapsed - actual_elapsed

    if remaining_delay > 0:
        time.sleep(remaining_delay)


def _flush_batch(
    pending_futures: List[Any],
    timeout: float,
) -> Tuple[int, int, Optional[DeliveryBatchError]]:
    """
    Flush a batch and return delivered count, failed count, and error.
    """

    if not pending_futures:
        return 0, 0, None

    expected = len(pending_futures)

    try:
        delivered = flush_futures(
            pending_futures,
            timeout=timeout,
        )

        return delivered, 0, None

    except DeliveryBatchError as exc:
        failed = (
            exc.failed
            if exc.failed > 0
            else max(0, expected - exc.delivered)
        )

        return exc.delivered, failed, exc


def _write_metrics_file(
    metrics_path: Path,
    summary: Dict[str, Any],
) -> None:
    """Persist run metrics as JSON."""

    metrics_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    metrics_path.write_text(
        json.dumps(
            summary,
            indent=2,
            ensure_ascii=False,
        ) + "\n",
        encoding="utf-8",
    )


def _close_producer(
    producer: KafkaProducer,
    timeout: float,
) -> Optional[str]:
    """Close the Kafka producer and return any shutdown error."""

    try:
        try:
            parameters = inspect.signature(
                producer.close
            ).parameters

            accepts_timeout = (
                "timeout" in parameters
                or any(
                    parameter.kind == inspect.Parameter.VAR_KEYWORD
                    for parameter in parameters.values()
                )
            )

        except (TypeError, ValueError):
            accepts_timeout = True

        if accepts_timeout:
            producer.close(timeout=timeout)
        else:
            producer.close()

        return None

    except Exception as exc:
        logger.error(
            "Producer shutdown failed: %s",
            exc,
        )

        return f"{type(exc).__name__}: {exc}"


# ---------------------------------------------------------------------
# Event Production
# ---------------------------------------------------------------------

def run_producer(
    file_path: Path,
    dataset: str,
    limit: int,
    topic: str,
    bootstrap: str,
    start_line: int = DEFAULT_START_LINE,
    flush_every: int = DEFAULT_FLUSH_EVERY,
    skip_empty: bool = True,
    rate: float = DEFAULT_RATE,
    timeout: float = DEFAULT_TIMEOUT,
    metrics_file: Optional[Path] = None,
) -> Tuple[int, int]:
    """
    Read raw log lines and publish them to Kafka/Redpanda.

    Returns:
        Tuple of (submitted_count, delivered_count).
    """

    bootstrap_servers = validate_config(
        file_path=file_path,
        dataset=dataset,
        limit=limit,
        start_line=start_line,
        topic=topic,
        bootstrap=bootstrap,
        flush_every=flush_every,
        rate=rate,
        timeout=timeout,
    )

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=5,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
        ).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
    )

    # Delivery counters
    submitted = 0
    delivered = 0
    failed_confirmations = 0

    # Input quality counters
    skipped_empty = 0
    replaced_encoding_lines = 0

    pending_futures: List[Any] = []

    # Timing
    run_start = time.monotonic()
    first_event_time: Optional[float] = None

    run_started_at = datetime.now(
        timezone.utc
    ).isoformat()

    # Error tracking
    execution_error: Optional[BaseException] = None
    interrupted_error: Optional[BaseException] = None
    flush_error: Optional[DeliveryBatchError] = None

    try:
        logger.info(
            "Starting Log Producer (schema_version=%s)",
            SCHEMA_VERSION,
        )

        logger.info(
            "file=%s dataset=%s topic=%s start_line=%d "
            "limit=%d flush_every=%d rate=%.2f",
            file_path,
            dataset,
            topic,
            start_line,
            limit,
            flush_every,
            rate,
        )

        with file_path.open("rb") as handle:

            for line_number, raw_bytes in enumerate(
                handle,
                start=1,
            ):

                if line_number < start_line:
                    continue

                # Decode input
                try:
                    decoded_line = raw_bytes.decode(
                        "utf-8",
                        errors="strict",
                    )

                    encoding_replaced = False

                except UnicodeDecodeError:
                    decoded_line = raw_bytes.decode(
                        "utf-8",
                        errors="replace",
                    )

                    encoding_replaced = True
                    replaced_encoding_lines += 1

                cleaned_line = decoded_line.rstrip("\r\n")

                # Handle empty lines
                if skip_empty and not cleaned_line.strip():
                    skipped_empty += 1
                    continue

                # Generate event ID
                event_id = build_event_id(
                    dataset,
                    line_number,
                    cleaned_line,
                )

                # Build Kafka payload
                payload = {
                    "schema_version": SCHEMA_VERSION,
                    "event_id": event_id,
                    "dataset": dataset,
                    "line_number": line_number,
                    "ingested_at": datetime.now(
                        timezone.utc
                    ).isoformat(),
                    "encoding_replaced": encoding_replaced,
                    "raw_line": cleaned_line,
                }

                key = f"{dataset}:{line_number}"

                headers = [
                    (
                        "dataset",
                        dataset.encode("utf-8"),
                    ),
                    (
                        "event_id",
                        event_id.encode("utf-8"),
                    ),
                    (
                        "schema_version",
                        SCHEMA_VERSION.encode("utf-8"),
                    ),
                ]

                # Submit Kafka message
                if first_event_time is None:
                    first_event_time = time.monotonic()

                future = producer.send(
                    topic,
                    key=key,
                    value=payload,
                    headers=headers,
                )

                pending_futures.append(future)
                submitted += 1

                # Apply replay rate
                apply_replay_rate(
                    submitted=submitted,
                    first_event_time=first_event_time,
                    rate=rate,
                )

                # Flush batch when threshold is reached
                if len(pending_futures) >= flush_every:

                    (
                        batch_delivered,
                        batch_failed,
                        batch_err,
                    ) = _flush_batch(
                        pending_futures,
                        timeout=timeout,
                    )

                    delivered += batch_delivered
                    failed_confirmations += batch_failed

                    logger.info(
                        "Progress: delivered=%d failed=%d "
                        "submitted=%d limit=%d",
                        delivered,
                        failed_confirmations,
                        submitted,
                        limit,
                    )

                    if batch_err is not None:
                        flush_error = batch_err
                        raise batch_err

                # Enforce message limit
                if submitted >= limit:
                    break

        # Flush remaining messages
        (
            batch_delivered,
            batch_failed,
            batch_err,
        ) = _flush_batch(
            pending_futures,
            timeout=timeout,
        )

        delivered += batch_delivered
        failed_confirmations += batch_failed

        if batch_err is not None:
            flush_error = batch_err
            raise batch_err

        # Ensure producer buffer is flushed
        producer.flush(timeout=timeout)

    except (KeyboardInterrupt, SystemExit) as exc:
        interrupted_error = exc
        raise

    except BaseException as exc:
        execution_error = exc
        raise

    finally:

        # 1. Flush remaining pending futures
        (
            final_delivered,
            final_failed,
            final_flush_err,
        ) = _flush_batch(
            pending_futures,
            timeout=timeout,
        )

        delivered += final_delivered
        failed_confirmations += final_failed

        if final_flush_err is not None:
            flush_error = final_flush_err

            logger.error(
                "Final flush failed: %s",
                final_flush_err,
            )

        # 2. Close producer
        shutdown_error = _close_producer(
            producer,
            timeout=timeout,
        )

        # 3. Calculate final metrics
        elapsed = time.monotonic() - run_start

        throughput = (
            delivered / elapsed
            if elapsed > 0
            else 0.0
        )

        raw_unconfirmed = (
            submitted
            - delivered
            - failed_confirmations
        )

        if raw_unconfirmed < 0:
            logger.warning(
                "Accounting mismatch: submitted=%d delivered=%d "
                "failed=%d (clamping unconfirmed to 0)",
                submitted,
                delivered,
                failed_confirmations,
            )

        unconfirmed = max(
            0,
            raw_unconfirmed,
        )

        # 4. Determine run status
        if interrupted_error is not None:
            status = "interrupted"

        elif execution_error is not None or flush_error is not None:
            status = "failed"

        elif shutdown_error is not None or unconfirmed > 0:
            status = "degraded"

        else:
            status = "succeeded"

        # 5. Build metrics summary
        summary = {
            "status": status,
            "delivery_guarantee": "at-least-once",

            "run_started_at": run_started_at,
            "run_finished_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "file": str(file_path),
            "dataset": dataset,
            "topic": topic,

            "start_line": start_line,
            "limit": limit,

            "submitted": submitted,
            "delivered": delivered,
            "failed_confirmations": failed_confirmations,
            "failed_confirmations_note": FAILED_CONFIRMATIONS_NOTE,

            "unconfirmed_at_exit": unconfirmed,
            "unconfirmed_at_exit_note": UNCONFIRMED_NOTE,

            "skipped_empty": skipped_empty,
            "replaced_encoding_lines": replaced_encoding_lines,

            "shutdown_error": shutdown_error,

            "elapsed_seconds": round(elapsed, 3),
            "throughput_eps": round(throughput, 3),
        }

        # 6. Write metrics JSON
        metrics_write_error: Optional[str] = None

        if metrics_file is not None:
            try:
                _write_metrics_file(
                    metrics_file,
                    summary,
                )

            except Exception as metrics_exc:
                metrics_write_error = (
                    f"{type(metrics_exc).__name__}: {metrics_exc}"
                )

                # Preserve stronger existing statuses
                if status == "succeeded":
                    status = "degraded"

                summary["status"] = status
                summary["metrics_write_error"] = metrics_write_error

                logger.error(
                    "Failed to write metrics file %s: %s",
                    metrics_file,
                    metrics_exc,
                )

        # 7. Log final status
        logger.info(
            "Producer closed "
            "(status=%s submitted=%d delivered=%d failed=%d "
            "unconfirmed=%d shutdown_error=%s metrics_write_error=%s "
            "elapsed=%.2fs eps=%.2f)",
            status,
            submitted,
            delivered,
            failed_confirmations,
            unconfirmed,
            shutdown_error or "none",
            metrics_write_error or "none",
            elapsed,
            throughput,
        )

        # 8. Propagate finalization errors when appropriate.
        # Preserve any existing execution or interruption exception.
        if (
            execution_error is None
            and interrupted_error is None
        ):

            if shutdown_error is not None:
                message = (
                    f"Producer shutdown failed: {shutdown_error}"
                )

                if metrics_write_error is not None:
                    message += (
                        "; metrics file writing also failed: "
                        f"{metrics_write_error}"
                    )

                raise RuntimeError(message)

            if metrics_write_error is not None:
                raise RuntimeError(
                    "Metrics file writing failed: "
                    f"{metrics_write_error}"
                )

    return submitted, delivered


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    """Parse command-line arguments."""

    parser = argparse.ArgumentParser(
        description=(
            "Publish raw HDFS/BGL log lines to Redpanda/Kafka."
        )
    )

    parser.add_argument(
        "--file",
        type=Path,
        required=True,
    )

    parser.add_argument(
        "--dataset",
        default=DEFAULT_DATASET,
    )

    parser.add_argument(
        "--start-line",
        type=int,
        default=DEFAULT_START_LINE,
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_LIMIT,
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
        "--flush-every",
        type=int,
        default=DEFAULT_FLUSH_EVERY,
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=DEFAULT_RATE,
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT,
    )

    parser.add_argument(
        "--metrics-file",
        type=Path,
        default=None,
    )

    parser.add_argument(
        "--keep-empty",
        action="store_true",
    )

    return parser.parse_args()


def main() -> None:
    """Execute the log producer."""

    args = parse_args()

    try:
        submitted, delivered = run_producer(
            file_path=args.file,
            dataset=args.dataset,
            limit=args.limit,
            start_line=args.start_line,
            topic=args.topic,
            bootstrap=args.bootstrap,
            flush_every=args.flush_every,
            skip_empty=not args.keep_empty,
            rate=args.rate,
            timeout=args.timeout,
            metrics_file=args.metrics_file,
        )

        logger.info(
            "Finished: submitted=%d delivered=%d",
            submitted,
            delivered,
        )

    except Exception as exc:
        logger.exception(
            "Producer execution failed: %s",
            exc,
        )

        raise SystemExit(1) from exc


if __name__ == "__main__":
    main()
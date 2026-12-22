"""
Dataset-independent Kafka/Redpanda log producer.

Features:
- Reads plain-text datasets one line at a time.
- Supports UTF-8 files with LF and CRLF line endings.
- Generates deterministic SHA-256 event IDs from original record bytes.
- Uses source-file fingerprints to validate checkpoints.
- Supports checkpoint-based resume and replay.
- Uses cross-platform file locking through portalocker.
- Writes checkpoints and metrics atomically.
- Confirms Kafka delivery before advancing checkpoints.
- Supports configurable batch size, replay rate, and message size.

Delivery semantics: at-least-once, not exactly-once.
"""

import argparse
import hashlib
import json
import logging
import math
import os
import re
import tempfile
import time

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import portalocker

from kafka import KafkaProducer
from kafka.errors import KafkaTimeoutError


SCHEMA_VERSION = "1.0"
CHECKPOINT_VERSION = "1.0"

DEFAULT_MAX_REQUEST_SIZE = 1048576
DEFAULT_TIMEOUT = 30
DEFAULT_RETRIES = 5

BASE_DIR = Path(__file__).resolve().parent.parent


# ==================================================
# LOGGING
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("log-producer")


# ==================================================
# PATH UTILITIES
# ==================================================

def resolve_path(value) -> Path:
    """Resolve paths relative to the project root."""

    path = Path(value).expanduser()

    if not path.is_absolute():
        path = BASE_DIR / path

    return path.resolve()


def default_checkpoint_path(dataset: str) -> Path:
    return (
        BASE_DIR
        / "replay"
        / "checkpoints"
        / f"{dataset}_checkpoint.json"
    )


def default_metrics_path(dataset: str) -> Path:
    return (
        BASE_DIR
        / "output"
        / "metrics"
        / f"{dataset}_producer_metrics.json"
    )


# ==================================================
# GENERAL UTILITIES
# ==================================================

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def build_event_id(
    dataset: str,
    line_number: int,
    raw_line: bytes,
    source_tag: str | None = None
) -> str:
    """
    Generate a deterministic SHA-256 event ID.

    Original bytes are used rather than decoded text.
    Length-prefixing prevents ambiguous concatenation.
    """

    digest = hashlib.sha256()

    parts = [
        dataset.encode("utf-8"),
        (source_tag or "").encode("utf-8"),
        str(line_number).encode("ascii"),
        raw_line
    ]

    for part in parts:
        digest.update(len(part).to_bytes(8, byteorder="big"))
        digest.update(part)

    return digest.hexdigest()


def get_source_fingerprint(file_path: Path) -> str:
    """Calculate full-file SHA-256 fingerprint in 1 MB chunks."""

    digest = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(
            lambda: file.read(1024 * 1024),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


# ==================================================
# CROSS-PLATFORM CHECKPOINT LOCK
# ==================================================

@contextmanager
def checkpoint_lock(checkpoint_path: Path):
    """
    Acquire an exclusive, non-blocking checkpoint lock.

    The operating system releases the lock if the process exits.
    The lock file itself is intentionally retained.
    """

    lock_path = checkpoint_path.with_suffix(
        checkpoint_path.suffix + ".lock"
    )

    lock_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with lock_path.open("a+") as lock_file:

        try:
            portalocker.lock(
                lock_file,
                portalocker.LOCK_EX | portalocker.LOCK_NB
            )

        except portalocker.exceptions.LockException as error:
            raise RuntimeError(
                f"Another producer holds the checkpoint lock: {lock_path}"
            ) from error

        try:
            lock_file.seek(0)
            lock_file.truncate()

            json.dump(
                {
                    "pid": os.getpid(),
                    "acquired_at": utc_now()
                },
                lock_file
            )

            lock_file.flush()
            os.fsync(lock_file.fileno())

            yield lock_path

        finally:
            portalocker.unlock(lock_file)


# ==================================================
# CONFIGURATION LOADING
# ==================================================

def load_json_object(path: Path, label: str) -> dict:

    if not path.exists():
        raise FileNotFoundError(
            f"{label} not found: {path}"
        )

    with path.open("r", encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError(
            f"{label} must be a JSON object."
        )

    return data


def load_config_from_dataset_file(
    config_path: str,
    bootstrap_fallback: str | None = None
) -> dict:

    path = resolve_path(config_path)

    config = load_json_object(
        path,
        "Configuration file"
    )

    if bootstrap_fallback and not config.get("bootstrap"):
        config["bootstrap"] = bootstrap_fallback

    return validate_config(config)


def resolve_configs_from_pipeline(
    pipeline_config_path: str,
    selected_dataset: str | None = None
) -> list[dict]:
    """
    Resolve enabled dataset configurations from pipeline_config.json.

    --dataset selects only datasets marked enabled=true.
    Disabled datasets are never executed.
    """

    path = resolve_path(pipeline_config_path)

    pipeline_cfg = load_json_object(
        path,
        "Pipeline configuration file"
    )

    datasets_cfg = pipeline_cfg.get("datasets")

    if not isinstance(datasets_cfg, dict) or not datasets_cfg:
        raise ValueError(
            "pipeline_config.json must define a non-empty 'datasets' object."
        )

    redpanda_cfg = pipeline_cfg.get("redpanda", {})

    default_bootstrap = (
        redpanda_cfg.get("host")
        if isinstance(redpanda_cfg, dict)
        else None
    )

    target_filter = (
        selected_dataset.strip().lower()
        if selected_dataset
        else None
    )

    resolved = []

    for name, entry in datasets_cfg.items():

        if not isinstance(entry, dict):
            raise ValueError(
                f"Dataset entry '{name}' must be a JSON object."
            )

        norm_name = str(name).strip().lower()

        enabled = entry.get("enabled", False)

        if not isinstance(enabled, bool):
            raise ValueError(
                f"datasets.{name}.enabled must be a JSON boolean."
            )

        if not enabled:
            continue

        if target_filter and norm_name != target_filter:
            continue

        config_file = entry.get("config_file")

        if (
            not isinstance(config_file, str)
            or not config_file.strip()
        ):
            raise ValueError(
                f"datasets.{name}.config_file is required."
            )

        dataset_config = load_config_from_dataset_file(
            config_file,
            bootstrap_fallback=default_bootstrap
        )

        if dataset_config["dataset"] != norm_name:
            raise ValueError(
                f"Dataset mismatch: pipeline key '{norm_name}' "
                f"does not match config dataset "
                f"'{dataset_config['dataset']}'."
            )

        resolved.append(dataset_config)

    if not resolved:
        raise ValueError(
            "No matching enabled datasets found in pipeline configuration."
        )

    return resolved


# ==================================================
# CONFIGURATION VALIDATION
# ==================================================

def validate_config(config: dict) -> dict:

    if not isinstance(config, dict):
        raise ValueError(
            "Configuration must be a JSON object."
        )

    required = (
        "dataset",
        "file",
        "topic",
        "bootstrap",
        "limit",
        "flush_every"
    )

    for key in required:
        if key not in config:
            raise ValueError(
                f"Missing configuration field: {key}"
            )

    if (
        not isinstance(config["dataset"], str)
        or not config["dataset"].strip()
    ):
        raise ValueError(
            "Dataset name cannot be empty."
        )

    dataset = config["dataset"].strip().lower()

    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", dataset):
        raise ValueError(
            "Dataset name may contain only lowercase letters, "
            "numbers, underscores, and hyphens."
        )

    config["dataset"] = dataset

    source_file = resolve_path(config["file"])

    if not source_file.exists():
        raise FileNotFoundError(
            f"Dataset file not found: {source_file}"
        )

    if not source_file.is_file():
        raise ValueError(
            f"Dataset path is not a file: {source_file}"
        )

    config["file"] = str(source_file)

    if (
        not isinstance(config["topic"], str)
        or not config["topic"].strip()
    ):
        raise ValueError(
            "Kafka topic cannot be empty."
        )

    config["topic"] = config["topic"].strip()

    if (
        not isinstance(config["bootstrap"], str)
        or not config["bootstrap"].strip()
    ):
        raise ValueError(
            "Kafka bootstrap server cannot be empty."
        )

    config["bootstrap"] = config["bootstrap"].strip()

    checkpoint_path = resolve_path(
        config.get("checkpoint_file")
        or default_checkpoint_path(dataset)
    )

    metrics_path = resolve_path(
        config.get("metrics_file")
        or default_metrics_path(dataset)
    )

    lock_path = checkpoint_path.with_suffix(
        checkpoint_path.suffix + ".lock"
    )

    if source_file in (
        checkpoint_path,
        metrics_path,
        lock_path
    ):
        raise ValueError(
            "Output and lock files cannot overwrite the source dataset."
        )

    if checkpoint_path == metrics_path:
        raise ValueError(
            "Checkpoint and metrics files must differ."
        )

    if lock_path == metrics_path:
        raise ValueError(
            "Checkpoint lock and metrics paths must differ."
        )

    for output_path in (
        checkpoint_path,
        metrics_path
    ):
        if output_path.exists() and not output_path.is_file():
            raise ValueError(
                f"Output path must be a file: {output_path}"
            )

    config["checkpoint_file"] = str(checkpoint_path)
    config["metrics_file"] = str(metrics_path)

    start_line = config.get("start_line", 1)

    if (
        not isinstance(start_line, int)
        or isinstance(start_line, bool)
        or start_line != 1
    ):
        raise ValueError(
            "start_line must be 1. Use checkpoints to control replay position."
        )

    config["start_line"] = 1

    for field in ("limit", "flush_every"):
        value = config[field]
        if (
            not isinstance(value, int)
            or isinstance(value, bool)
            or value <= 0
        ):
            raise ValueError(
                f"{field} must be a positive integer."
            )

    rate_value = config.get("rate", 0)

    if isinstance(rate_value, bool):
        raise ValueError("rate must be numeric, not a boolean.")

    try:
        rate = float(rate_value)
    except (TypeError, ValueError) as error:
        raise ValueError("rate must be numeric.") from error

    if not math.isfinite(rate) or rate < 0:
        raise ValueError("rate must be finite and non-negative.")

    config["rate"] = rate

    timeout_value = config.get("timeout", DEFAULT_TIMEOUT)

    if isinstance(timeout_value, bool):
        raise ValueError("timeout must be numeric, not a boolean.")

    try:
        timeout = float(timeout_value)
    except (TypeError, ValueError) as error:
        raise ValueError("timeout must be numeric.") from error

    if not math.isfinite(timeout) or timeout < 1:
        raise ValueError("timeout must be finite and at least 1 second.")

    config["timeout"] = timeout

    retries = config.get("retries", DEFAULT_RETRIES)

    if (
        not isinstance(retries, int)
        or isinstance(retries, bool)
        or retries < 0
    ):
        raise ValueError("retries must be a non-negative integer.")

    config["retries"] = retries

    max_request_size = config.get(
        "max_request_size",
        DEFAULT_MAX_REQUEST_SIZE
    )

    if (
        not isinstance(max_request_size, int)
        or isinstance(max_request_size, bool)
        or max_request_size <= 0
    ):
        raise ValueError("max_request_size must be a positive integer.")

    config["max_request_size"] = max_request_size

    for field, default in (
        ("skip_empty", True),
        ("include_source_tag_in_event_id", False)
    ):
        value = config.get(field, default)
        if not isinstance(value, bool):
            raise ValueError(f"{field} must be a JSON boolean.")
        config[field] = value

    return config


# ==================================================
# ATOMIC JSON WRITING
# ==================================================

def write_json_atomic(
    target_path: Path,
    payload: dict
):
    """Write JSON atomically using a unique temporary file."""

    target_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_path = None

    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target_path.parent,
            prefix=target_path.name + ".",
            suffix=".tmp",
            delete=False
        ) as file:
            temp_path = Path(file.name)

            json.dump(
                payload,
                file,
                indent=4,
                ensure_ascii=False
            )

            file.flush()
            os.fsync(file.fileno())

        os.replace(temp_path, target_path)

        if os.name == "posix":
            directory_fd = os.open(
                target_path.parent,
                os.O_RDONLY
            )
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)

    finally:
        if temp_path is not None and temp_path.exists():
            temp_path.unlink()


# ==================================================
# CHECKPOINT POSITION VALIDATION
# ==================================================

def validate_checkpoint_position(
    source_file: Path,
    last_line: int,
    byte_offset: int
):
    """
    Validate checkpoint byte position in O(1).

    This checks local byte-boundary validity, not historical
    line count. It assumes checkpoints are producer-generated
    and have not been manually modified.

    Full source integrity is checked separately using SHA-256.
    """

    file_size = source_file.stat().st_size

    if byte_offset > file_size:
        raise ValueError("Checkpoint offset exceeds source file size.")

    if last_line == 0:
        if byte_offset != 0:
            raise ValueError("Invalid initial checkpoint position.")
        return

    if byte_offset == 0:
        raise ValueError("Invalid checkpoint position.")

    with source_file.open("rb") as file:
        file.seek(byte_offset - 1)
        previous_byte = file.read(1)

        if previous_byte != b"\n" and byte_offset != file_size:
            raise ValueError(
                "Checkpoint offset is not at a valid line boundary."
            )


# ==================================================
# CHECKPOINT MANAGEMENT
# ==================================================

def load_checkpoint(
    checkpoint_path: Path,
    source_file: Path,
    fingerprint: str,
    dataset: str,
    include_source_tag: bool
) -> dict:

    if not checkpoint_path.exists():
        return {
            "last_published_line": 0,
            "next_byte_offset": 0
        }

    with checkpoint_path.open("r", encoding="utf-8") as file:
        checkpoint = json.load(file)

    if not isinstance(checkpoint, dict):
        raise ValueError("Invalid checkpoint format.")

    required_fields = (
        "checkpoint_version",
        "dataset",
        "source_file",
        "source_fingerprint",
        "include_source_tag_in_event_id",
        "last_published_line",
        "next_byte_offset"
    )

    for field in required_fields:
        if field not in checkpoint:
            raise ValueError(f"Checkpoint missing required field: {field}")

    if checkpoint["checkpoint_version"] != CHECKPOINT_VERSION:
        raise ValueError(
            "Unsupported checkpoint version. Reset or explicitly migrate."
        )

    if checkpoint["dataset"] != dataset:
        raise ValueError("Checkpoint dataset mismatch.")

    if checkpoint["source_file"] != str(source_file.resolve()):
        raise ValueError("Checkpoint belongs to a different source file.")

    if checkpoint["source_fingerprint"] != fingerprint:
        raise ValueError(
            "Source file fingerprint has changed. "
            "Checkpoint is no longer valid."
        )

    checkpoint_source_tag = checkpoint["include_source_tag_in_event_id"]

    if (
        not isinstance(checkpoint_source_tag, bool)
        or checkpoint_source_tag != include_source_tag
    ):
        raise ValueError("Event ID configuration differs from checkpoint.")

    last_line = checkpoint["last_published_line"]
    byte_offset = checkpoint["next_byte_offset"]

    if (
        not isinstance(last_line, int)
        or isinstance(last_line, bool)
        or last_line < 0
    ):
        raise ValueError("Invalid last_published_line.")

    if (
        not isinstance(byte_offset, int)
        or isinstance(byte_offset, bool)
        or byte_offset < 0
    ):
        raise ValueError("Invalid next_byte_offset.")

    validate_checkpoint_position(source_file, last_line, byte_offset)

    logger.info(
        "Resuming from line %s, byte offset %s",
        last_line + 1,
        byte_offset
    )

    return {
        "last_published_line": last_line,
        "next_byte_offset": byte_offset
    }


def save_checkpoint(
    checkpoint_path: Path,
    source_file: Path,
    fingerprint: str,
    last_line: int,
    next_byte_offset: int,
    dataset: str,
    include_source_tag: bool
):

    checkpoint = {
        "checkpoint_version": CHECKPOINT_VERSION,
        "dataset": dataset,
        "source_file": str(source_file.resolve()),
        "source_fingerprint": fingerprint,
        "include_source_tag_in_event_id": include_source_tag,
        "last_published_line": last_line,
        "next_byte_offset": next_byte_offset,
        "updated_at": utc_now()
    }

    write_json_atomic(checkpoint_path, checkpoint)


# ==================================================
# METRICS
# ==================================================

def write_metrics(metrics_path: Path, metrics: dict):
    write_json_atomic(metrics_path, metrics)


# ==================================================
# KAFKA DELIVERY CONFIRMATION
# ==================================================

@dataclass
class BatchConfirmationResult:
    confirmed: int
    delivery_errors: int
    unknown_status: int
    latency_ms: float
    first_error: Exception | None = None


def confirm_batch(
    pending: list,
    timeout: float
) -> BatchConfirmationResult:

    start = time.monotonic()
    deadline = start + timeout

    confirmed = 0
    delivery_errors = 0
    unknown_status = 0
    first_error = None

    for idx, future in enumerate(pending):
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            unknown_status = len(pending) - idx
            if first_error is None:
                first_error = TimeoutError("Batch delivery confirmation timed out.")
            break

        try:
            future.get(timeout=remaining)
            confirmed += 1
        except Exception as error:
            if first_error is None:
                first_error = error
            if isinstance(error, (TimeoutError, KafkaTimeoutError)):
                unknown_status = len(pending) - idx
                break
            delivery_errors += 1

    latency_ms = round((time.monotonic() - start) * 1000, 2)

    return BatchConfirmationResult(
        confirmed=confirmed,
        delivery_errors=delivery_errors,
        unknown_status=unknown_status,
        latency_ms=latency_ms,
        first_error=first_error
    )


# ==================================================
# REPLAY RATE
# ==================================================

def apply_replay_rate(
    rate: float,
    submitted: int,
    first_event_time: float
):
    if rate <= 0 or submitted <= 1:
        return

    delay = (submitted - 1) / rate - (time.monotonic() - first_event_time)

    if delay > 0:
        time.sleep(delay)


# ==================================================
# RAW LINE PROCESSING
# ==================================================

def decode_record(raw_bytes: bytes) -> tuple[bytes, str, bool]:
    record_bytes = raw_bytes

    if record_bytes.endswith(b"\n"):
        record_bytes = record_bytes[:-1]
        if record_bytes.endswith(b"\r"):
            record_bytes = record_bytes[:-1]

    try:
        decoded = record_bytes.decode("utf-8", errors="strict")
        return record_bytes, decoded, False
    except UnicodeDecodeError:
        decoded = record_bytes.decode("utf-8", errors="replace")
        return record_bytes, decoded, True


# ==================================================
# MAIN PRODUCER
# ==================================================

def run_producer(config: dict) -> dict:

    dataset = config["dataset"]
    source_file = Path(config["file"]).resolve()
    topic = config["topic"]
    bootstrap = config["bootstrap"]
    limit = config["limit"]
    flush_every = config["flush_every"]
    rate = config["rate"]
    timeout = config["timeout"]
    retries = config["retries"]
    max_request_size = config["max_request_size"]
    skip_empty = config["skip_empty"]
    include_source_tag = config["include_source_tag_in_event_id"]
    checkpoint_path = Path(config["checkpoint_file"])
    metrics_path = Path(config["metrics_file"])

    with checkpoint_lock(checkpoint_path):

        fingerprint = get_source_fingerprint(source_file)
        source_tag = fingerprint if include_source_tag else None

        checkpoint = load_checkpoint(
            checkpoint_path=checkpoint_path,
            source_file=source_file,
            fingerprint=fingerprint,
            dataset=dataset,
            include_source_tag=include_source_tag
        )

        last_confirmed_line = checkpoint["last_published_line"]
        next_byte_offset = checkpoint["next_byte_offset"]

        metrics = {
            "dataset": dataset,
            "source_file": str(source_file),
            "topic": topic,
            "status": "running",
            "started_at": utc_now(),
            "submitted": 0,
            "delivered": 0,
            "delivery_errors": 0,
            "unknown_delivery_status": 0,
            "failed_confirmations": 0,
            "skipped_empty": 0,
            "encoding_replaced_lines": 0,
            "batch_confirmation_latency_ms": {
                "count": 0,
                "min": None,
                "max": None,
                "avg": 0,
                "last": None
            },
            "last_confirmed_line": last_confirmed_line,
            "elapsed_seconds": 0,
            "throughput_eps": 0
        }

        start_time = time.monotonic()
        producer = None
        pending = []

        batch_end_line = last_confirmed_line
        batch_end_offset = next_byte_offset

        submitted = 0
        delivered = 0
        delivery_errors = 0
        unknown_status = 0

        first_event_time = None
        execution_error = None

        logger.info("Starting producer")
        logger.info("Dataset: %s", dataset)
        logger.info("Topic: %s", topic)
        logger.info("Source: %s", source_file)
        logger.info("Limit: %s", limit)

        def flush_pending(final_line: int, final_offset: int):
            nonlocal delivered, delivery_errors, unknown_status, last_confirmed_line

            if not pending:
                return

            result = confirm_batch(pending, timeout)

            delivered += result.confirmed
            delivery_errors += result.delivery_errors
            unknown_status += result.unknown_status
            pending.clear()

            metrics["delivered"] = delivered
            metrics["delivery_errors"] = delivery_errors
            metrics["unknown_delivery_status"] = unknown_status
            metrics["failed_confirmations"] = delivery_errors + unknown_status

            latency = metrics["batch_confirmation_latency_ms"]
            latency["count"] += 1
            latency["last"] = result.latency_ms
            latency["min"] = (
                result.latency_ms
                if latency["min"] is None
                else min(latency["min"], result.latency_ms)
            )
            latency["max"] = (
                result.latency_ms
                if latency["max"] is None
                else max(latency["max"], result.latency_ms)
            )
            latency["avg"] = round(
                (latency["avg"] * (latency["count"] - 1) + result.latency_ms)
                / latency["count"],
                2
            )

            if result.first_error is not None:
                raise RuntimeError(
                    "Batch confirmation incomplete: "
                    f"confirmed={result.confirmed}, "
                    f"delivery_errors={result.delivery_errors}, "
                    f"unknown_status={result.unknown_status}."
                ) from result.first_error

            save_checkpoint(
                checkpoint_path,
                source_file,
                fingerprint,
                final_line,
                final_offset,
                dataset,
                include_source_tag
            )

            last_confirmed_line = final_line
            metrics["last_confirmed_line"] = last_confirmed_line

        try:
            producer = KafkaProducer(
                bootstrap_servers=bootstrap,
                acks="all",
                retries=retries,
                max_in_flight_requests_per_connection=1,
                request_timeout_ms=int(timeout * 1000),
                max_block_ms=int(timeout * 1000),
                max_request_size=max_request_size,
                value_serializer=lambda value: json.dumps(
                    value,
                    ensure_ascii=False
                ).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8")
            )

            with source_file.open("rb") as file:
                file.seek(next_byte_offset)
                current_line = last_confirmed_line

                while submitted < limit:
                    raw_bytes = file.readline()
                    if not raw_bytes:
                        break

                    line_end_offset = file.tell()
                    current_line += 1

                    record_bytes, raw_line, encoding_replaced = decode_record(raw_bytes)
                    if encoding_replaced:
                        metrics["encoding_replaced_lines"] += 1

                    if skip_empty and not raw_line.strip():
                        metrics["skipped_empty"] += 1
                        batch_end_line = current_line
                        batch_end_offset = line_end_offset
                        continue

                    event_id = build_event_id(
                        dataset,
                        current_line,
                        record_bytes,
                        source_tag
                    )

                    payload = {
                        "schema_version": SCHEMA_VERSION,
                        "event_id": event_id,
                        "dataset": dataset,
                        "line_number": current_line,
                        "ingested_at": utc_now(),
                        "encoding_replaced": encoding_replaced,
                        "raw_line": raw_line
                    }

                    future = producer.send(
                        topic,
                        key=event_id,
                        value=payload,
                        headers=[
                            ("dataset", dataset.encode("utf-8")),
                            ("event_id", event_id.encode("utf-8")),
                            ("schema_version", SCHEMA_VERSION.encode("utf-8"))
                        ]
                    )

                    pending.append(future)
                    submitted += 1
                    metrics["submitted"] = submitted

                    batch_end_line = current_line
                    batch_end_offset = line_end_offset

                    if first_event_time is None:
                        first_event_time = time.monotonic()

                    apply_replay_rate(rate, submitted, first_event_time)

                    if len(pending) >= flush_every:
                        flush_pending(batch_end_line, batch_end_offset)
                        logger.info(
                            "Progress: submitted=%s delivered=%s line=%s",
                            submitted,
                            delivered,
                            last_confirmed_line
                        )

                flush_pending(batch_end_line, batch_end_offset)

                if batch_end_line > last_confirmed_line:
                    save_checkpoint(
                        checkpoint_path,
                        source_file,
                        fingerprint,
                        batch_end_line,
                        batch_end_offset,
                        dataset,
                        include_source_tag
                    )
                    last_confirmed_line = batch_end_line

                metrics["status"] = "completed"

        except KeyboardInterrupt as error:
            execution_error = error
            metrics["status"] = "interrupted"
            logger.warning("Producer interrupted.")

        except Exception as error:
            execution_error = error
            metrics["status"] = "failed"
            logger.exception("Producer failed.")

        finally:
            if producer is not None:
                try:
                    producer.close(timeout=timeout)
                except Exception as error:
                    metrics["shutdown_error"] = str(error)
                    if execution_error is None:
                        execution_error = error
                        metrics["status"] = "failed"

            elapsed = time.monotonic() - start_time

            metrics["submitted"] = submitted
            metrics["delivered"] = delivered
            metrics["delivery_errors"] = delivery_errors
            metrics["unknown_delivery_status"] = unknown_status
            metrics["failed_confirmations"] = delivery_errors + unknown_status
            metrics["last_confirmed_line"] = last_confirmed_line
            metrics["finished_at"] = utc_now()
            metrics["elapsed_seconds"] = round(elapsed, 3)
            metrics["throughput_eps"] = round(
                delivered / elapsed if elapsed > 0 else 0,
                2
            )

            try:
                write_metrics(metrics_path, metrics)
                logger.info("Metrics saved: %s", metrics_path)
            except Exception as metrics_error:
                logger.exception(
                    "Failed to write metrics to %s: %s",
                    metrics_path,
                    metrics_error
                )

            logger.info("Producer finished.")
            logger.info("Status: %s", metrics["status"])
            logger.info("Submitted: %s", submitted)
            logger.info("Delivered: %s", delivered)
            logger.info("Delivery errors: %s", delivery_errors)
            logger.info("Unknown delivery status: %s", unknown_status)
            logger.info("Last confirmed line: %s", last_confirmed_line)

        if execution_error is not None:
            raise execution_error

        return metrics


# ==================================================
# CLI ENTRY POINT
# ==================================================

def main():
    parser = argparse.ArgumentParser(
        description="Dataset-independent Kafka log producer"
    )

    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--config", help="Path to a dataset configuration JSON")
    group.add_argument("--pipeline-config", help="Path to pipeline_config.json")
    parser.add_argument(
        "--dataset",
        help="Optional dataset key to run from pipeline_config.json"
    )

    args = parser.parse_args()

    if args.config:
        if args.dataset:
            raise ValueError("--dataset is only valid with --pipeline-config.")
        configs = [load_config_from_dataset_file(args.config)]
    else:
        configs = resolve_configs_from_pipeline(
            args.pipeline_config,
            args.dataset
        )

    for config in configs:
        run_producer(config)


if __name__ == "__main__":
    main()
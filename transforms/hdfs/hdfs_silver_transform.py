"""
bronze_consumer.py

Bronze Layer ingestion for the AIOps Incident Intelligence Platform.

Features:
    - Consume HDFS/BGL events from Redpanda/Kafka.
    - Deserialize JSON messages.
    - Extract Kafka headers and event metadata.
    - Preserve original raw_line values.
    - Persist records as Apache Parquet.
    - Deduplicate using dataset/topic-scoped event IDs.
    - Use Kafka topic/partition/offset as fallback identity.
    - Write Parquet files atomically.
    - Commit Kafka offsets only after successful persistence.
    - Retry Kafka offset commits with capped exponential backoff.
    - Maintain ingestion metrics for successful, empty, and failed runs.

Output:
    data/bronze/raw_logs_bronze_<batch_id>.parquet
    data/bronze/bronze_metrics.json
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import uuid

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

DEFAULT_BRONZE_INPUT = PROJECT_ROOT / "data" / "bronze"
DEFAULT_SILVER_OUTPUT = (
    PROJECT_ROOT / "data" / "silver" / "hdfs_logs_silver.parquet"
)
DEFAULT_METRICS_FILE = (
    PROJECT_ROOT / "data" / "silver" / "silver_metrics.json"
)

LOG_PATTERN = (
    r"^(\d{6})\s+"
    r"(\d{6})\s+"
    r"(\d+)\s+"
    r"([A-Z]+)\s+"
    r"([^:]+):\s*"
    r"(.*)$"
)

BLOCK_ID_PATTERN = r"blk_-?\d+"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("silver_transform")


# ---------------------------------------------------------
# Utility functions
# ---------------------------------------------------------

def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def quote_identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def atomic_write_json(
    path: Path,
    data: dict[str, Any],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)

    temp_path = path.with_name(
        f"{path.stem}.{uuid.uuid4().hex}.tmp"
    )

    try:
        with temp_path.open("w", encoding="utf-8") as file:
            json.dump(
                data,
                file,
                indent=4,
                ensure_ascii=False,
                default=str,
            )
            file.write("\n")

        os.replace(temp_path, path)

    finally:
        temp_path.unlink(missing_ok=True)


def resolve_bronze_input(input_path: Path) -> str:
    """
    Supports:
    - Single Parquet file
    - Directory containing Parquet files
    - Recursive directory
    - Glob pattern
    """

    raw_path = str(input_path)

    if any(char in raw_path for char in ("*", "?", "[")):
        return Path(raw_path).expanduser().absolute().as_posix()

    resolved = input_path.expanduser().resolve()

    if not resolved.exists():
        raise FileNotFoundError(
            f"Bronze input does not exist: {resolved}"
        )

    if resolved.is_file():

        if resolved.suffix.lower() != ".parquet":
            raise ValueError(
                f"Input file must be Parquet: {resolved}"
            )

        return resolved.as_posix()

    return (resolved / "**" / "*.parquet").as_posix()


def get_source_columns(
    con: duckdb.DuckDBPyConnection,
    input_pattern: str,
) -> set[str]:
    """
    Inspect Bronze schema and DuckDB virtual columns.
    """

    result = con.execute(
        """
        DESCRIBE
        SELECT *
        FROM read_parquet(
            ?,
            union_by_name = true,
            hive_partitioning = false,
            filename = true,
            file_row_number = true
        )
        """,
        [input_pattern],
    ).fetchall()

    return {
        str(row[0]).lower()
        for row in result
    }


def source_column(
    columns: set[str],
    name: str,
    default: str = "NULL",
) -> str:
    """
    Return a source column if available.
    Otherwise return a SQL default.
    """

    if name.lower() in columns:
        return quote_identifier(name)

    return default


# ---------------------------------------------------------
# Silver transformation
# ---------------------------------------------------------

def run_silver_transform(
    bronze_input: Path,
    silver_output: Path,
    metrics_file: Path,
) -> dict[str, Any]:

    metrics: dict[str, Any] = {
        "status": "running",
        "bronze_input": str(bronze_input),
        "silver_output": str(silver_output),
        "input_records": 0,
        "output_records": 0,
        "duplicates_removed": 0,
        "parsed_records": 0,
        "unparsed_records": 0,
        "failed_records": 0,
        "started_at": utc_timestamp(),
        "completed_at": None,
        "error": None,
    }

    silver_output.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temp_output = silver_output.with_name(
        f"{silver_output.stem}.{uuid.uuid4().hex}.tmp.parquet"
    )

    con = None

    try:

        # -------------------------------------------------
        # 1. Resolve Bronze input
        # -------------------------------------------------

        input_pattern = resolve_bronze_input(bronze_input)

        logger.info(
            "Reading Bronze input: %s",
            input_pattern,
        )

        con = duckdb.connect(database=":memory:")

        # -------------------------------------------------
        # 2. Inspect Bronze schema
        # -------------------------------------------------

        columns = get_source_columns(
            con,
            input_pattern,
        )

        logger.info(
            "Bronze columns detected: %s",
            sorted(columns),
        )

        # -------------------------------------------------
        # 3. Count Bronze records
        # -------------------------------------------------

        input_count = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(
                ?,
                union_by_name = true,
                hive_partitioning = false
            )
            """,
            [input_pattern],
        ).fetchone()[0]

        metrics["input_records"] = input_count

        if input_count == 0:
            raise ValueError(
                "Bronze input contains zero records."
            )

        logger.info(
            "Bronze records found: %s",
            input_count,
        )

        # -------------------------------------------------
        # 4. Resolve optional columns
        # -------------------------------------------------

        dataset_col = source_column(columns, "dataset")
        topic_col = source_column(columns, "topic")
        event_id_col = source_column(columns, "event_id")
        partition_col = source_column(columns, "partition")
        offset_col = source_column(columns, "offset")
        ingested_at_col = source_column(columns, "ingested_at")
        raw_line_col = source_column(columns, "raw_line")

        # -------------------------------------------------
        # 5. Build transformation SQL
        # -------------------------------------------------

        sql = f"""
        COPY (

            WITH source_data AS (

                SELECT *
                FROM read_parquet(
                    ?,
                    union_by_name = true,
                    hive_partitioning = false,
                    filename = true,
                    file_row_number = true
                )

            ),

            normalized AS (

                SELECT
                    *,

                    LOWER(
                        TRIM(
                            COALESCE(
                                CAST({dataset_col} AS VARCHAR),
                                ''
                            )
                        )
                    ) AS _silver_dataset,

                    TRIM(
                        COALESCE(
                            CAST({topic_col} AS VARCHAR),
                            ''
                        )
                    ) AS _silver_topic,

                    NULLIF(
                        TRIM(
                            CAST({event_id_col} AS VARCHAR)
                        ),
                        ''
                    ) AS _silver_event_id,

                    TRY_CAST(
                        {partition_col} AS BIGINT
                    ) AS _silver_partition,

                    TRY_CAST(
                        {offset_col} AS BIGINT
                    ) AS _silver_offset,

                    TRY_CAST(
                        {ingested_at_col} AS TIMESTAMP
                    ) AS _silver_ingested_at,

                    CAST(
                        {raw_line_col} AS VARCHAR
                    ) AS _silver_raw_line

                FROM source_data

            ),

            identity_keys AS (

                SELECT
                    *,

                    CASE
                        WHEN _silver_dataset <> ''
                             AND _silver_topic <> ''
                             AND _silver_event_id IS NOT NULL
                            THEN 1

                        WHEN _silver_topic <> ''
                             AND _silver_partition IS NOT NULL
                             AND _silver_offset IS NOT NULL
                            THEN 2

                        ELSE 3

                    END AS _identity_type,

                    CASE
                        WHEN _silver_dataset <> ''
                             AND _silver_topic <> ''
                             AND _silver_event_id IS NOT NULL
                            THEN _silver_dataset
                        ELSE NULL
                    END AS _identity_dataset,

                    CASE
                        WHEN _silver_topic <> ''
                             AND (
                                 _silver_event_id IS NOT NULL
                                 OR (
                                     _silver_partition IS NOT NULL
                                     AND _silver_offset IS NOT NULL
                                 )
                             )
                            THEN _silver_topic
                        ELSE NULL
                    END AS _identity_topic,

                    CASE
                        WHEN _silver_dataset <> ''
                             AND _silver_topic <> ''
                             AND _silver_event_id IS NOT NULL
                            THEN _silver_event_id
                        ELSE NULL
                    END AS _identity_event_id,

                    CASE
                        WHEN _silver_topic <> ''
                             AND _silver_partition IS NOT NULL
                             AND _silver_offset IS NOT NULL
                             AND NOT (
                                 _silver_dataset <> ''
                                 AND _silver_event_id IS NOT NULL
                             )
                            THEN _silver_partition
                        ELSE NULL
                    END AS _identity_partition,

                    CASE
                        WHEN _silver_topic <> ''
                             AND _silver_partition IS NOT NULL
                             AND _silver_offset IS NOT NULL
                             AND NOT (
                                 _silver_dataset <> ''
                                 AND _silver_event_id IS NOT NULL
                             )
                            THEN _silver_offset
                        ELSE NULL
                    END AS _identity_offset,

                    CASE
                        WHEN NOT (
                            _silver_dataset <> ''
                            AND _silver_topic <> ''
                            AND _silver_event_id IS NOT NULL
                        )
                        AND NOT (
                            _silver_topic <> ''
                            AND _silver_partition IS NOT NULL
                            AND _silver_offset IS NOT NULL
                        )
                            THEN filename
                        ELSE NULL
                    END AS _identity_filename,

                    CASE
                        WHEN NOT (
                            _silver_dataset <> ''
                            AND _silver_topic <> ''
                            AND _silver_event_id IS NOT NULL
                        )
                        AND NOT (
                            _silver_topic <> ''
                            AND _silver_partition IS NOT NULL
                            AND _silver_offset IS NOT NULL
                        )
                            THEN file_row_number
                        ELSE NULL
                    END AS _identity_file_row

                FROM normalized

            ),

            ranked AS (

                SELECT
                    *,

                    ROW_NUMBER() OVER (

                        PARTITION BY
                            _identity_type,
                            _identity_dataset,
                            _identity_topic,
                            _identity_event_id,
                            _identity_partition,
                            _identity_offset,
                            _identity_filename,
                            _identity_file_row

                        ORDER BY
                            _silver_ingested_at DESC NULLS LAST,
                            _silver_offset DESC NULLS LAST,
                            filename ASC,
                            file_row_number ASC

                    ) AS _dedup_rank

                FROM identity_keys

            ),

            deduplicated AS (

                SELECT *
                FROM ranked
                WHERE _dedup_rank = 1

            ),

            parsed AS (

                SELECT
                    *,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        1
                    ) AS _date_token,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        2
                    ) AS _time_token,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        3
                    ) AS _thread_id,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        4
                    ) AS _log_level,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        5
                    ) AS _component,

                    regexp_extract(
                        _silver_raw_line,
                        ?,
                        6
                    ) AS _message

                FROM deduplicated

            ),

            final_data AS (

                SELECT

                    * EXCLUDE (

                        _silver_dataset,
                        _silver_topic,
                        _silver_event_id,
                        _silver_partition,
                        _silver_offset,
                        _silver_ingested_at,
                        _silver_raw_line,

                        _identity_type,
                        _identity_dataset,
                        _identity_topic,
                        _identity_event_id,
                        _identity_partition,
                        _identity_offset,
                        _identity_filename,
                        _identity_file_row,

                        _dedup_rank,

                        _date_token,
                        _time_token,
                        _thread_id,
                        _log_level,
                        _component,
                        _message

                    ),

                    TRY_STRPTIME(
                        '20' || _date_token || _time_token,
                        '%Y%m%d%H%M%S'
                    ) AS event_timestamp,

                    NULLIF(_thread_id, '') AS thread_id,
                    NULLIF(_log_level, '') AS log_level,
                    NULLIF(_component, '') AS component,
                    NULLIF(_message, '') AS message,

                    NULLIF(
                        regexp_extract(
                            _silver_raw_line,
                            ?,
                            0
                        ),
                        ''
                    ) AS block_id,

                    _silver_raw_line AS parsed_raw_line,

                    CASE
                        WHEN TRY_STRPTIME(
                            '20' || _date_token || _time_token,
                            '%Y%m%d%H%M%S'
                        ) IS NOT NULL
                            THEN TRUE
                        ELSE FALSE
                    END AS is_parsed

                FROM parsed

            )

            SELECT *
            FROM final_data

        )
        TO '{str(temp_output.resolve()).replace("'", "''")}'
        (
            FORMAT PARQUET,
            COMPRESSION SNAPPY
        )
        """

        parameters = [
            input_pattern,
            LOG_PATTERN,
            LOG_PATTERN,
            LOG_PATTERN,
            LOG_PATTERN,
            LOG_PATTERN,
            LOG_PATTERN,
            BLOCK_ID_PATTERN,
        ]

        logger.info("Running Silver transformation...")

        con.execute(sql, parameters)

        # -------------------------------------------------
        # 6. Validate Silver output
        # -------------------------------------------------

        if not temp_output.exists():
            raise RuntimeError(
                "Silver Parquet output was not generated."
            )

        output_count = con.execute(
            """
            SELECT COUNT(*)
            FROM read_parquet(?)
            """,
            [str(temp_output.resolve())],
        ).fetchone()[0]

        parse_metrics = con.execute(
            """
            SELECT
                COUNT(*) FILTER (
                    WHERE is_parsed = TRUE
                ),
                COUNT(*) FILTER (
                    WHERE is_parsed = FALSE
                )
            FROM read_parquet(?)
            """,
            [str(temp_output.resolve())],
        ).fetchone()

        parsed_count = parse_metrics[0] or 0
        unparsed_count = parse_metrics[1] or 0

        metrics["output_records"] = output_count
        metrics["duplicates_removed"] = input_count - output_count
        metrics["parsed_records"] = parsed_count
        metrics["unparsed_records"] = unparsed_count
        metrics["failed_records"] = 0

        if output_count > input_count:
            raise RuntimeError(
                "Silver output contains more records than Bronze input."
            )

        if output_count == 0:
            raise RuntimeError(
                "Silver output contains zero records."
            )

        # -------------------------------------------------
        # 7. Atomic Parquet replacement
        # -------------------------------------------------

        os.replace(temp_output, silver_output)

        metrics["status"] = "success"
        metrics["completed_at"] = utc_timestamp()

        logger.info("Silver transformation completed successfully.")
        logger.info("Bronze records: %s", input_count)
        logger.info("Silver records: %s", output_count)
        logger.info(
            "Duplicates removed: %s",
            metrics["duplicates_removed"],
        )
        logger.info("Parsed records: %s", parsed_count)
        logger.info("Unparsed records: %s", unparsed_count)

        return metrics

    except Exception as exc:

        metrics["status"] = "failed"
        metrics["error"] = str(exc)
        metrics["completed_at"] = utc_timestamp()

        logger.exception("Silver transformation failed.")

        raise

    finally:

        if con is not None:
            con.close()

        temp_output.unlink(missing_ok=True)

        try:
            atomic_write_json(metrics_file, metrics)
        except Exception:
            logger.exception("Unable to write Silver metrics file.")


# ---------------------------------------------------------
# CLI
# ---------------------------------------------------------

def parse_args() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description=(
            "Transform Bronze Parquet data into "
            "deduplicated Silver Parquet."
        )
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_BRONZE_INPUT,
        help="Bronze Parquet file or directory.",
    )

    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_SILVER_OUTPUT,
        help="Silver Parquet output file.",
    )

    parser.add_argument(
        "--metrics-file",
        type=Path,
        default=DEFAULT_METRICS_FILE,
        help="Silver metrics JSON output.",
    )

    return parser.parse_args()


def main() -> int:

    args = parse_args()

    try:

        metrics = run_silver_transform(
            bronze_input=args.input,
            silver_output=args.output,
            metrics_file=args.metrics_file,
        )

        print(
            json.dumps(
                metrics,
                indent=4,
                ensure_ascii=False,
            )
        )

        return 0

    except Exception as exc:

        logger.error("Silver pipeline failed: %s", exc)

        return 1


if __name__ == "__main__":
    sys.exit(main())
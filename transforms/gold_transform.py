"""
gold_transform.py

Gold layer transformation for the AIOps Incident Intelligence Platform.

Pipeline:
    Silver Parquet -> Gold Analytics Parquet

Gold datasets:
1. gold_event_metrics.parquet
2. gold_component_health.parquet
3. gold_block_incidents.parquet
4. gold_metrics.json

Architecture:
    Raw Logs -> Kafka -> Bronze -> Silver -> Gold

Technology:
    DuckDB
    Parquet
    Python
"""

import argparse
import json
import logging
import os
import sys
import uuid

from datetime import datetime, timezone
from pathlib import Path

import duckdb


# ==================================================
# 1. PROJECT PATHS
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

DEFAULT_INPUT = (
    BASE_DIR
    / "data"
    / "silver"
    / "hdfs_logs_silver.parquet"
)

DEFAULT_OUTPUT_DIR = (
    BASE_DIR
    / "data"
    / "gold"
)

DEFAULT_METRICS_FILE = (
    DEFAULT_OUTPUT_DIR
    / "gold_metrics.json"
)


# ==================================================
# 2. GOLD OUTPUT FILES
# ==================================================

EVENT_METRICS_FILE = "gold_event_metrics.parquet"

COMPONENT_HEALTH_FILE = "gold_component_health.parquet"

BLOCK_INCIDENTS_FILE = "gold_block_incidents.parquet"


# ==================================================
# 3. LOGGING
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger("gold_transform")


# ==================================================
# 4. UTILITY FUNCTIONS
# ==================================================

def utc_timestamp() -> str:
    """Return current UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


def quote_identifier(value: str) -> str:
    """Safely quote a DuckDB SQL identifier."""

    return '"' + value.replace('"', '""') + '"'


def quote_literal(value: str) -> str:
    """Safely quote a SQL string literal."""

    return "'" + value.replace("'", "''") + "'"


def atomic_write_json(
    output_path: Path,
    payload: dict,
) -> None:
    """Write JSON metrics atomically."""

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = output_path.with_name(
        output_path.name + "." + uuid.uuid4().hex + ".tmp"
    )

    try:
        with temporary_path.open(
            "w",
            encoding="utf-8",
        ) as file:

            json.dump(
                payload,
                file,
                indent=4,
                ensure_ascii=False,
                default=str,
            )

            file.write("\n")

        os.replace(
            temporary_path,
            output_path,
        )

    finally:
        temporary_path.unlink(missing_ok=True)


def resolve_input_files(
    input_path: Path,
) -> list[Path]:
    """Resolve a Silver Parquet file or directory."""

    input_path = input_path.expanduser().resolve()

    if input_path.is_file():

        if input_path.suffix.lower() != ".parquet":
            raise ValueError(
                f"Input file must be Parquet: {input_path}"
            )

        return [input_path]

    if input_path.is_dir():

        files = sorted(
            input_path.rglob("*.parquet")
        )

        if not files:
            raise FileNotFoundError(
                f"No Parquet files found in: {input_path}"
            )

        return files

    raise FileNotFoundError(
        f"Silver input does not exist: {input_path}"
    )


def get_column_expression(
    columns: set[str],
    column_name: str,
    fallback: str = "NULL",
) -> str:
    """Return a safely quoted column expression."""

    actual_name = next(
        (
            column
            for column in columns
            if column.lower() == column_name.lower()
        ),
        None,
    )

    if actual_name is None:
        return fallback

    return quote_identifier(actual_name)


def normalize_text(
    expression: str,
    default: str = "unknown",
) -> str:
    """Normalize nullable text columns."""

    return (
        "COALESCE("
        f"NULLIF(TRIM(CAST({expression} AS VARCHAR)), ''), "
        f"{quote_literal(default)}"
        ")"
    )


# ==================================================
# 5. INPUT SCHEMA
# ==================================================

def inspect_silver_schema(
    connection,
    input_files: list[Path],
) -> set[str]:
    """Inspect the Silver Parquet schema."""

    file_list = ", ".join(
        quote_literal(str(path))
        for path in input_files
    )

    query = f"""
        DESCRIBE
        SELECT *
        FROM read_parquet(
            [{file_list}],
            union_by_name = true,
            hive_partitioning = false
        )
    """

    schema = connection.execute(
        query
    ).fetchall()

    columns = {
        row[0]
        for row in schema
    }

    if not columns:
        raise ValueError(
            "Silver input contains no columns."
        )

    logger.info(
        "Silver columns detected: %s",
        sorted(columns),
    )

    return columns


# ==================================================
# 6. CREATE NORMALIZED SOURCE VIEW
# ==================================================

def create_gold_source_view(
    connection,
    input_files: list[Path],
    columns: set[str],
) -> None:
    """Create a normalized temporary view for Gold aggregation."""

    file_list = ", ".join(
        quote_literal(str(path))
        for path in input_files
    )

    timestamp_column = get_column_expression(
        columns,
        "event_timestamp",
    )

    component_column = get_column_expression(
        columns,
        "component",
    )

    level_column = get_column_expression(
        columns,
        "log_level",
    )

    block_column = get_column_expression(
        columns,
        "block_id",
    )

    parsed_column = get_column_expression(
        columns,
        "is_parsed",
        fallback="FALSE",
    )

    dataset_column = get_column_expression(
        columns,
        "dataset",
    )

    message_column = get_column_expression(
        columns,
        "message",
    )

    timestamp_expression = (
        f"TRY_CAST({timestamp_column} AS TIMESTAMP)"
        if timestamp_column != "NULL"
        else "NULL::TIMESTAMP"
    )

    parsed_expression = (
        f"COALESCE(TRY_CAST({parsed_column} AS BOOLEAN), FALSE)"
    )

    query = f"""
        CREATE OR REPLACE TEMP VIEW gold_source AS

        SELECT

            {timestamp_expression}
                AS event_timestamp,

            DATE_TRUNC(
                'minute',
                {timestamp_expression}
            ) AS event_minute,

            {normalize_text(component_column)}
                AS component,

            UPPER(
                {normalize_text(level_column)}
            ) AS log_level,

            {normalize_text(block_column)}
                AS block_id,

            {normalize_text(dataset_column)}
                AS dataset,

            {normalize_text(message_column, default="")}
                AS message,

            {parsed_expression}
                AS is_parsed

        FROM read_parquet(
            [{file_list}],
            union_by_name = true,
            hive_partitioning = false
        )
    """

    connection.execute(query)

    logger.info(
        "Normalized Gold source view created."
    )


# ==================================================
# 7. GOLD EVENT METRICS
# ==================================================

def create_event_metrics(
    connection,
    output_path: Path,
) -> int:
    """Generate minute-level event metrics."""

    query = """
        SELECT

            event_minute,

            component,

            log_level,

            COUNT(*) AS total_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'ERROR',
                    'FATAL',
                    'CRITICAL'
                )
            ) AS error_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'WARN',
                    'WARNING'
                )
            ) AS warning_events,

            COUNT(*) FILTER (
                WHERE log_level = 'INFO'
            ) AS info_events,

            COUNT(*) FILTER (
                WHERE is_parsed = TRUE
            ) AS parsed_events,

            COUNT(*) FILTER (
                WHERE is_parsed = FALSE
            ) AS unparsed_events

        FROM gold_source

        GROUP BY
            event_minute,
            component,
            log_level

        ORDER BY
            event_minute,
            component,
            log_level
    """

    return write_parquet(
        connection,
        query,
        output_path,
    )


# ==================================================
# 8. GOLD COMPONENT HEALTH
# ==================================================

def create_component_health(
    connection,
    output_path: Path,
) -> int:
    """Generate component-level health summaries."""

    query = """
        SELECT

            component,

            COUNT(*) AS total_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'ERROR',
                    'FATAL',
                    'CRITICAL'
                )
            ) AS error_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'WARN',
                    'WARNING'
                )
            ) AS warning_events,

            COUNT(*) FILTER (
                WHERE log_level = 'INFO'
            ) AS info_events,

            COUNT(DISTINCT block_id) FILTER (
                WHERE block_id <> 'unknown'
            ) AS affected_blocks,

            COUNT(*) FILTER (
                WHERE is_parsed = TRUE
            ) AS parsed_events,

            COUNT(*) FILTER (
                WHERE is_parsed = FALSE
            ) AS unparsed_events,

            MIN(event_timestamp)
                AS first_event_timestamp,

            MAX(event_timestamp)
                AS last_event_timestamp,

            CASE

                WHEN COUNT(*) FILTER (
                    WHERE log_level IN (
                        'ERROR',
                        'FATAL',
                        'CRITICAL'
                    )
                ) > 0
                THEN 'ERROR'

                WHEN COUNT(*) FILTER (
                    WHERE log_level IN (
                        'WARN',
                        'WARNING'
                    )
                ) > 0
                THEN 'WARNING'

                ELSE 'HEALTHY'

            END AS component_status

        FROM gold_source

        GROUP BY component

        ORDER BY
            error_events DESC,
            warning_events DESC,
            component
    """

    return write_parquet(
        connection,
        query,
        output_path,
    )


# ==================================================
# 9. GOLD BLOCK INCIDENT SUMMARY
# ==================================================

def create_block_incidents(
    connection,
    output_path: Path,
) -> int:
    """Generate block-level incident candidates."""

    query = """
        SELECT

            dataset,

            block_id,

            component,

            COUNT(*) AS total_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'ERROR',
                    'FATAL',
                    'CRITICAL'
                )
            ) AS error_events,

            COUNT(*) FILTER (
                WHERE log_level IN (
                    'WARN',
                    'WARNING'
                )
            ) AS warning_events,

            COUNT(*) FILTER (
                WHERE log_level = 'INFO'
            ) AS info_events,

            MIN(event_timestamp)
                AS first_event_timestamp,

            MAX(event_timestamp)
                AS last_event_timestamp,

            CASE

                WHEN COUNT(*) FILTER (
                    WHERE log_level IN (
                        'FATAL',
                        'CRITICAL'
                    )
                ) > 0
                THEN 'CRITICAL'

                WHEN COUNT(*) FILTER (
                    WHERE log_level = 'ERROR'
                ) > 0
                THEN 'HIGH'

                WHEN COUNT(*) FILTER (
                    WHERE log_level IN (
                        'WARN',
                        'WARNING'
                    )
                ) > 0
                THEN 'MEDIUM'

                ELSE 'LOW'

            END AS incident_severity,

            CASE

                WHEN COUNT(*) FILTER (
                    WHERE log_level IN (
                        'ERROR',
                        'FATAL',
                        'CRITICAL'
                    )
                ) > 0
                THEN TRUE

                ELSE FALSE

            END AS is_incident_candidate

        FROM gold_source

        WHERE block_id <> 'unknown'

        GROUP BY
            dataset,
            block_id,
            component

        ORDER BY
            error_events DESC,
            warning_events DESC,
            block_id
    """

    return write_parquet(
        connection,
        query,
        output_path,
    )


# ==================================================
# 10. PARQUET OUTPUT WRITER
# ==================================================

def write_parquet(
    connection,
    query: str,
    output_path: Path,
) -> int:
    """Write a Gold Parquet dataset atomically."""

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = output_path.with_name(
        output_path.stem
        + "."
        + uuid.uuid4().hex
        + ".tmp.parquet"
    )

    escaped_path = str(
        temporary_path
    ).replace("'", "''")

    try:

        connection.execute(
            f"""
            COPY (
                {query}
            )
            TO '{escaped_path}'
            (
                FORMAT PARQUET,
                COMPRESSION SNAPPY
            )
            """
        )

        # Validate that the file exists before reading it.

        if not temporary_path.is_file():
            raise RuntimeError(
                f"Parquet output was not created: {temporary_path}"
            )

        # Validate the generated Parquet file.

        row_count = connection.execute(
            f"""
            SELECT COUNT(*)
            FROM read_parquet(
                {quote_literal(str(temporary_path))},
                hive_partitioning = false
            )
            """
        ).fetchone()[0]

        # Replace the final output only after validation.

        os.replace(
            temporary_path,
            output_path,
        )

        logger.info(
            "Created Gold dataset: %s (%s rows)",
            output_path,
            row_count,
        )

        return row_count

    finally:

        temporary_path.unlink(missing_ok=True)


# ==================================================
# 11. GOLD TRANSFORMATION
# ==================================================

def transform_silver_to_gold(
    input_path: Path,
    output_dir: Path,
) -> dict:
    """Execute the complete Silver-to-Gold transformation."""

    started_at = utc_timestamp()

    start_time = datetime.now(
        timezone.utc
    )

    input_files = resolve_input_files(
        input_path
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    connection = duckdb.connect(
        database=":memory:"
    )

    try:

        logger.info(
            "Starting Silver-to-Gold transformation."
        )

        logger.info(
            "Silver input files: %s",
            len(input_files),
        )

        logger.info(
            "Gold output directory: %s",
            output_dir,
        )

        # Step 1: Inspect Silver schema.

        columns = inspect_silver_schema(
            connection,
            input_files,
        )

        # Step 2: Create normalized source.

        create_gold_source_view(
            connection,
            input_files,
            columns,
        )

        # Step 3: Count input records.

        input_records = connection.execute(
            """
            SELECT COUNT(*)
            FROM gold_source
            """
        ).fetchone()[0]

        if input_records == 0:
            raise ValueError(
                "Silver input contains zero records."
            )

        # Step 4: Generate event metrics.

        event_metrics_count = create_event_metrics(
            connection,
            output_dir / EVENT_METRICS_FILE,
        )

        # Step 5: Generate component health.

        component_health_count = create_component_health(
            connection,
            output_dir / COMPONENT_HEALTH_FILE,
        )

        # Step 6: Generate block incident summaries.

        block_incidents_count = create_block_incidents(
            connection,
            output_dir / BLOCK_INCIDENTS_FILE,
        )

        # Step 7: Calculate execution metrics.

        error_events = connection.execute(
            """
            SELECT COUNT(*)
            FROM gold_source
            WHERE log_level IN (
                'ERROR',
                'FATAL',
                'CRITICAL'
            )
            """
        ).fetchone()[0]

        warning_events = connection.execute(
            """
            SELECT COUNT(*)
            FROM gold_source
            WHERE log_level IN (
                'WARN',
                'WARNING'
            )
            """
        ).fetchone()[0]

        parsed_events = connection.execute(
            """
            SELECT COUNT(*)
            FROM gold_source
            WHERE is_parsed = TRUE
            """
        ).fetchone()[0]

        unparsed_events = connection.execute(
            """
            SELECT COUNT(*)
            FROM gold_source
            WHERE is_parsed = FALSE
            """
        ).fetchone()[0]

        component_count = connection.execute(
            """
            SELECT COUNT(DISTINCT component)
            FROM gold_source
            """
        ).fetchone()[0]

        block_count = connection.execute(
            """
            SELECT COUNT(DISTINCT block_id)
            FROM gold_source
            WHERE block_id <> 'unknown'
            """
        ).fetchone()[0]

        incident_candidates = connection.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT 1
                FROM gold_source
                WHERE block_id <> 'unknown'
                GROUP BY dataset, block_id, component
                HAVING COUNT(*) FILTER (
                    WHERE log_level IN (
                        'ERROR',
                        'FATAL',
                        'CRITICAL'
                    )
                ) > 0
            )
            """
        ).fetchone()[0]

        end_time = datetime.now(
            timezone.utc
        )

        duration = (
            end_time - start_time
        ).total_seconds()

        # Step 8: Build execution metrics.

        metrics = {
            "status": "success",
            "started_at": started_at,
            "completed_at": utc_timestamp(),

            "input_path": str(input_path),
            "input_files": len(input_files),
            "input_records": input_records,

            "output_directory": str(output_dir),

            "event_metrics_records": event_metrics_count,
            "component_health_records": component_health_count,
            "block_incident_records": block_incidents_count,

            "total_error_events": error_events,
            "total_warning_events": warning_events,

            "parsed_events": parsed_events,
            "unparsed_events": unparsed_events,

            "distinct_components": component_count,
            "distinct_blocks": block_count,

            "incident_candidates": incident_candidates,

            "failed_records": 0,

            "execution_time_seconds": round(
                duration,
                3,
            ),

            "error": None,
        }

        logger.info(
            "Silver-to-Gold transformation completed."
        )

        return metrics

    finally:

        connection.close()


# ==================================================
# 12. ARGUMENT PARSING
# ==================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description=(
            "Transform Silver Parquet data into Gold analytics datasets."
        )
    )

    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help="Silver Parquet file or directory.",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help="Gold output directory.",
    )

    parser.add_argument(
        "--metrics-file",
        type=Path,
        default=DEFAULT_METRICS_FILE,
        help="Gold execution metrics JSON file.",
    )

    return parser.parse_args()


# ==================================================
# 13. MAIN
# ==================================================

def main() -> int:

    args = parse_args()

    metrics = {
        "status": "failed",
        "started_at": utc_timestamp(),
        "completed_at": None,
        "input_path": str(args.input),
        "output_directory": str(args.output_dir),
        "input_records": 0,
        "failed_records": 0,
        "error": None,
    }

    try:

        logger.info("=" * 65)
        logger.info("AIOPS GOLD TRANSFORMATION STARTED")
        logger.info("=" * 65)

        args.input = args.input.expanduser().resolve()

        args.output_dir = (
            args.output_dir.expanduser().resolve()
        )

        args.metrics_file = (
            args.metrics_file.expanduser().resolve()
        )

        metrics = transform_silver_to_gold(
            args.input,
            args.output_dir,
        )

        metrics["metrics_file"] = str(
            args.metrics_file
        )

        metrics["completed_at"] = utc_timestamp()

        atomic_write_json(
            args.metrics_file,
            metrics,
        )

        logger.info("=" * 65)
        logger.info("GOLD TRANSFORMATION COMPLETED SUCCESSFULLY")
        logger.info("=" * 65)

        logger.info(
            "Event metrics: %s",
            args.output_dir / EVENT_METRICS_FILE,
        )

        logger.info(
            "Component health: %s",
            args.output_dir / COMPONENT_HEALTH_FILE,
        )

        logger.info(
            "Block incidents: %s",
            args.output_dir / BLOCK_INCIDENTS_FILE,
        )

        logger.info(
            "Gold metrics: %s",
            args.metrics_file,
        )

        logger.info("=" * 65)

        return 0

    except Exception as exc:

        metrics["status"] = "failed"
        metrics["completed_at"] = utc_timestamp()
        metrics["error"] = str(exc)

        logger.exception(
            "Gold transformation failed."
        )

        try:

            args.metrics_file.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            atomic_write_json(
                args.metrics_file,
                metrics,
            )

        except Exception:

            logger.exception(
                "Could not write Gold failure metrics."
            )

        return 1


# ==================================================
# 14. ENTRY POINT
# ==================================================

if __name__ == "__main__":
    sys.exit(main())

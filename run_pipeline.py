
"""
run_pipeline.py

End-to-end orchestration for the AIOps Incident Intelligence Platform.

Pipeline:
    Raw Logs
       |
       v
    Redpanda / Kafka
       |
       v
    Producer
       |
       v
    Bronze Consumer
       |
       v
    Bronze Parquet
       |
       v
    Silver Transformation
       |
       v
    Silver Parquet
       |
       v
    Gold Transformation
       |
       v
    Gold Analytics Parquet

Technology:
    Python
    Kafka
    Redpanda
    DuckDB
    Parquet
"""

import argparse
import logging
import subprocess
import sys
import time

from pathlib import Path


# ==================================================
# 1. PROJECT PATHS
# ==================================================

BASE_DIR = Path(__file__).resolve().parent

DEFAULT_LOG_FILE = (
    BASE_DIR
    / "data"
    / "raw"
    / "HDFS_v1"
    / "HDFS.log"
)

PRODUCER_SCRIPT = (
    BASE_DIR
    / "replay"
    / "producer.py"
)

BRONZE_SCRIPT = (
    BASE_DIR
    / "consumers"
    / "bronze_consumer.py"
)

SILVER_SCRIPT = (
    BASE_DIR
     / "transforms"
    / "silver_transform.py"
)

GOLD_SCRIPT = (
    BASE_DIR
    / "transforms"
    / "gold_transform.py"
)


# ==================================================
# 2. OUTPUT DIRECTORIES
# ==================================================

OUTPUT_DIR = BASE_DIR / "output"

BRONZE_OUTPUT_DIR = (
    BASE_DIR
    / "data"
    / "bronze"
)

SILVER_OUTPUT_DIR = (
    BASE_DIR
    / "data"
    / "silver"
)

GOLD_OUTPUT_DIR = (
    BASE_DIR
    / "data"
    / "gold"
)


# ==================================================
# 3. METRICS FILES
# ==================================================

PRODUCER_METRICS_FILE = (
    OUTPUT_DIR
    / "producer_metrics.json"
)

BRONZE_METRICS_FILE = (
    BRONZE_OUTPUT_DIR
    / "bronze_metrics.json"
)

SILVER_METRICS_FILE = (
    SILVER_OUTPUT_DIR
    / "silver_metrics.json"
)

GOLD_METRICS_FILE = (
    GOLD_OUTPUT_DIR
    / "gold_metrics.json"
)


# ==================================================
# 4. PARQUET OUTPUT FILES
# ==================================================

SILVER_OUTPUT_FILE = (
    SILVER_OUTPUT_DIR
    / "hdfs_logs_silver.parquet"
)


# ==================================================
# 5. KAFKA CONFIGURATION
# ==================================================

KAFKA_BOOTSTRAP = "localhost:9092"

KAFKA_TOPIC = "raw-logs"

DEFAULT_DATASET = "hdfs"


# ==================================================
# 6. LOGGING
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
    ],
)

logger = logging.getLogger("aiops_pipeline")


# ==================================================
# 7. COMMAND EXECUTION
# ==================================================

def run_command(
    command: list[str],
    description: str,
) -> None:
    """
    Execute a subprocess command.

    Raise an exception if the command fails.
    """

    logger.info("=" * 70)
    logger.info("STARTING: %s", description)
    logger.info("COMMAND: %s", " ".join(command))
    logger.info("=" * 70)

    result = subprocess.run(
        command,
        cwd=BASE_DIR,
        check=False,
    )

    if result.returncode != 0:

        raise RuntimeError(
            f"{description} failed with exit code "
            f"{result.returncode}"
        )

    logger.info(
        "COMPLETED: %s",
        description,
    )


# ==================================================
# 8. VALIDATE PROJECT FILES
# ==================================================

def validate_project_files(
    args,
) -> None:
    """
    Validate scripts and input files before execution.
    """

    required_files = [
        PRODUCER_SCRIPT,
        BRONZE_SCRIPT,
        SILVER_SCRIPT,
        GOLD_SCRIPT,
    ]

    for file_path in required_files:

        if not file_path.is_file():

            raise FileNotFoundError(
                f"Required project file not found: {file_path}"
            )

    if not args.file.is_file():

        raise FileNotFoundError(
            f"Raw log file not found: {args.file}"
        )

    logger.info(
        "Project files validated successfully."
    )


# ==================================================
# 9. START REDPANDA
# ==================================================

def start_redpanda(
    args,
) -> None:
    """
    Start Redpanda using Docker Compose
    and wait until the cluster is healthy.
    """

    if args.skip_docker:

        logger.info(
            "Skipping Docker startup. "
            "Assuming Redpanda is already running."
        )

    else:

        run_command(
            [
                "docker",
                "compose",
                "up",
                "-d",
                "redpanda",
            ],
            "Starting Redpanda",
        )

    logger.info(
        "Waiting for Redpanda cluster health..."
    )

    health_command = [
        "docker",
        "compose",
        "exec",
        "-T",
        "redpanda",
        "rpk",
        "cluster",
        "health",
    ]

    for attempt in range(
        1,
        args.health_retries + 1,
    ):

        result = subprocess.run(
            health_command,
            cwd=BASE_DIR,
            capture_output=True,
            text=True,
            check=False,
        )

        if result.returncode == 0:

            logger.info(
                "Redpanda cluster is healthy."
            )

            return

        logger.warning(
            "Redpanda health check %s/%s failed.",
            attempt,
            args.health_retries,
        )

        if result.stdout:
            logger.info(result.stdout.strip())

        if result.stderr:
            logger.info(result.stderr.strip())

        if attempt < args.health_retries:

            time.sleep(
                args.health_interval
            )

    raise RuntimeError(
        "Redpanda did not become healthy within the configured timeout."
    )


# ==================================================
# 10. RUN PRODUCER
# ==================================================

def run_producer(
    args,
) -> None:
    """
    Replay raw logs into Kafka.
    """

    command = [
        sys.executable,
        str(PRODUCER_SCRIPT),

        "--file",
        str(args.file),

        "--dataset",
        args.dataset,

        "--topic",
        args.topic,

        "--bootstrap",
        args.bootstrap,

        "--limit",
        str(args.limit),

        "--flush-every",
        str(args.flush_every),

        "--rate",
        str(args.rate),

        "--timeout",
        str(args.timeout),

        "--metrics-file",
        str(PRODUCER_METRICS_FILE),
    ]

    run_command(
        command,
        "Kafka Producer",
    )


# ==================================================
# 11. RUN BRONZE CONSUMER
# ==================================================

def run_bronze_consumer(
    args,
) -> None:
    """
    Consume Kafka messages and write Bronze Parquet.
    """

    command = [
        sys.executable,
        str(BRONZE_SCRIPT),

        "--topic",
        args.topic,

        "--bootstrap",
        args.bootstrap,

        "--group-id",
        args.bronze_group_id,

        "--output",
        str(BRONZE_OUTPUT_DIR),

        "--metrics-file",
        str(BRONZE_METRICS_FILE),

        "--max-messages",
        str(args.bronze_max_messages),

        "--timeout-ms",
        str(args.bronze_timeout_ms),

        "--commit-retries",
        str(args.commit_retries),
    ]

    run_command(
        command,
        "Bronze Kafka Consumer",
    )


# ==================================================
# 12. RUN SILVER TRANSFORMATION
# ==================================================

def run_silver_transform() -> None:
    """
    Transform Bronze Parquet into Silver Parquet.

    Uses the default paths configured in silver_transform.py.
    """

    run_command(
        [
            sys.executable,
            str(SILVER_SCRIPT),
        ],
        "Silver Transformation",
    )

    if not SILVER_OUTPUT_FILE.is_file():

        raise FileNotFoundError(
            "Silver transformation completed, but the expected "
            f"output file was not found: {SILVER_OUTPUT_FILE}"
        )

    logger.info(
        "Silver Parquet output verified: %s",
        SILVER_OUTPUT_FILE,
    )


# ==================================================
# 13. RUN GOLD TRANSFORMATION
# ==================================================

def run_gold_transform() -> None:
    """
    Transform Silver Parquet into Gold analytics datasets.
    """

    if not SILVER_OUTPUT_FILE.is_file():

        raise FileNotFoundError(
            "Gold transformation requires Silver Parquet: "
            f"{SILVER_OUTPUT_FILE}"
        )

    command = [
        sys.executable,
        str(GOLD_SCRIPT),

        "--input",
        str(SILVER_OUTPUT_FILE),

        "--output-dir",
        str(GOLD_OUTPUT_DIR),

        "--metrics-file",
        str(GOLD_METRICS_FILE),
    ]

    run_command(
        command,
        "Gold Transformation",
    )


# ==================================================
# 14. PIPELINE SUMMARY
# ==================================================

def print_pipeline_summary() -> None:
    """
    Display pipeline output locations.
    """

    logger.info("")
    logger.info("=" * 70)
    logger.info("AIOPS PIPELINE COMPLETED SUCCESSFULLY")
    logger.info("=" * 70)

    logger.info("Producer metrics:")
    logger.info("  %s", PRODUCER_METRICS_FILE)

    logger.info("Bronze output:")
    logger.info("  %s", BRONZE_OUTPUT_DIR)

    logger.info("Bronze metrics:")
    logger.info("  %s", BRONZE_METRICS_FILE)

    logger.info("Silver output:")
    logger.info("  %s", SILVER_OUTPUT_FILE)

    logger.info("Silver metrics:")
    logger.info("  %s", SILVER_METRICS_FILE)

    logger.info("Gold output:")
    logger.info("  %s", GOLD_OUTPUT_DIR)

    logger.info("Gold metrics:")
    logger.info("  %s", GOLD_METRICS_FILE)

    logger.info("=" * 70)


# ==================================================
# 15. ARGUMENT PARSING
# ==================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description=(
            "Run the complete AIOps Incident Intelligence Platform pipeline."
        )
    )

    # Raw input configuration.

    parser.add_argument(
        "--file",
        type=Path,
        default=DEFAULT_LOG_FILE,
        help="Raw HDFS log input file.",
    )

    parser.add_argument(
        "--dataset",
        type=str,
        default=DEFAULT_DATASET,
        help="Dataset name.",
    )

    # Kafka configuration.

    parser.add_argument(
        "--topic",
        type=str,
        default=KAFKA_TOPIC,
        help="Kafka topic.",
    )

    parser.add_argument(
        "--bootstrap",
        type=str,
        default=KAFKA_BOOTSTRAP,
        help="Kafka bootstrap server.",
    )

    # Producer configuration.

    parser.add_argument(
        "--limit",
        type=int,
        default=500,
        help="Maximum number of raw log records to produce.",
    )

    parser.add_argument(
        "--flush-every",
        type=int,
        default=100,
        help="Producer flush interval.",
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=0,
        help="Producer replay rate.",
    )

    parser.add_argument(
        "--timeout",
        type=float,
        default=30,
        help="Producer timeout in seconds.",
    )

    # Bronze configuration.

    parser.add_argument(
        "--bronze-max-messages",
        type=int,
        default=500,
        help="Maximum Kafka messages consumed by Bronze.",
    )

    parser.add_argument(
        "--bronze-group-id",
        type=str,
        default="bronze-append-test-001",
        help="Kafka consumer group ID.",
    )

    parser.add_argument(
        "--bronze-timeout-ms",
        type=int,
        default=10000,
        help="Bronze consumer polling timeout in milliseconds.",
    )

    parser.add_argument(
        "--commit-retries",
        type=int,
        default=3,
        help="Number of Kafka commit retries.",
    )

    # Redpanda configuration.

    parser.add_argument(
        "--skip-docker",
        action="store_true",
        help="Skip Docker startup.",
    )

    parser.add_argument(
        "--health-retries",
        type=int,
        default=20,
        help="Number of Redpanda health checks.",
    )

    parser.add_argument(
        "--health-interval",
        type=int,
        default=3,
        help="Seconds between Redpanda health checks.",
    )

    # Transformation configuration.

    parser.add_argument(
        "--skip-silver",
        action="store_true",
        help="Skip Silver transformation.",
    )

    parser.add_argument(
        "--skip-gold",
        action="store_true",
        help="Skip Gold transformation.",
    )

    return parser.parse_args()


# ==================================================
# 16. MAIN PIPELINE
# ==================================================

def main() -> int:

    args = parse_args()

    try:

        args.file = args.file.expanduser().resolve()

        # Validate arguments.

        if args.limit <= 0:
            raise ValueError(
                "--limit must be greater than zero."
            )

        if args.flush_every <= 0:
            raise ValueError(
                "--flush-every must be greater than zero."
            )

        if args.rate < 0:
            raise ValueError(
                "--rate cannot be negative."
            )

        if args.timeout <= 0:
            raise ValueError(
                "--timeout must be greater than zero."
            )

        if args.bronze_max_messages <= 0:
            raise ValueError(
                "--bronze-max-messages must be greater than zero."
            )

        if args.bronze_timeout_ms <= 0:
            raise ValueError(
                "--bronze-timeout-ms must be greater than zero."
            )

        if args.commit_retries < 0:
            raise ValueError(
                "--commit-retries cannot be negative."
            )

        if args.health_retries <= 0:
            raise ValueError(
                "--health-retries must be greater than zero."
            )

        if args.health_interval <= 0:
            raise ValueError(
                "--health-interval must be greater than zero."
            )

        if args.bronze_max_messages < args.limit:
            raise ValueError(
                "--bronze-max-messages should be at least "
                "equal to --limit."
            )

        logger.info("=" * 70)
        logger.info("AIOPS INCIDENT INTELLIGENCE PIPELINE")
        logger.info("=" * 70)

        # Step 1: Validate project files.

        validate_project_files(args)

        # Step 2: Start Redpanda.

        start_redpanda(args)

        # Step 3: Run Kafka producer.

        run_producer(args)

        # Step 4: Run Bronze consumer.

        run_bronze_consumer(args)

        # Step 5: Run Silver transformation.

        if args.skip_silver:

            logger.warning(
                "Skipping Silver transformation."
            )

            if not SILVER_OUTPUT_FILE.is_file():

                raise FileNotFoundError(
                    "Cannot continue to Gold: existing Silver output "
                    f"not found at {SILVER_OUTPUT_FILE}"
                )

        else:

            run_silver_transform()

        # Step 6: Run Gold transformation.

        if args.skip_gold:

            logger.warning(
                "Skipping Gold transformation."
            )

        else:

            run_gold_transform()

        # Step 7: Display summary.

        print_pipeline_summary()

        return 0

    except Exception:

        logger.exception(
            "AIOPS PIPELINE FAILED."
        )

        return 1


# ==================================================
# 17. ENTRY POINT
# ==================================================

if __name__ == "__main__":
    sys.exit(main())

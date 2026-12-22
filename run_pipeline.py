"""
run_pipeline.py

End-to-end orchestration for the AIOps Incident Intelligence Platform,
driven by config/pipeline_config.json (or --pipeline-config), with
per-dataset Bronze / Silver / Gold directories and metrics.
"""

import argparse
import json
import logging
import re
import shlex
import subprocess
import sys
import time

from pathlib import Path


# ==================================================
# 1. PROJECT PATHS & DEFAULTS
# ==================================================

BASE_DIR = Path(__file__).resolve().parent

DEFAULT_PIPELINE_CONFIG = BASE_DIR / "config" / "pipeline_config.json"

PRODUCER_SCRIPT = BASE_DIR / "replay" / "producer.py"
BRONZE_SCRIPT = BASE_DIR / "consumers" / "bronze_consumer.py"
SILVER_SCRIPT = BASE_DIR / "transforms" / "silver_transform.py"
GOLD_SCRIPT = BASE_DIR / "transforms" / "gold_transform.py"

OUTPUT_DIR = BASE_DIR / "output"
BRONZE_ROOT = BASE_DIR / "data" / "bronze"
SILVER_ROOT = BASE_DIR / "data" / "silver"
GOLD_ROOT = BASE_DIR / "data" / "gold"

DEFAULT_BOOTSTRAP = "127.0.0.1:9092"


# ==================================================
# 2. LOGGING
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

logger = logging.getLogger("aiops_pipeline")


def resolve_project_path(value: str | Path) -> Path:
    path = Path(value).expanduser()
    return path.resolve() if path.is_absolute() else (BASE_DIR / path).resolve()


def bronze_dir(dataset: str) -> Path:
    return BRONZE_ROOT / dataset


def silver_dir(dataset: str) -> Path:
    return SILVER_ROOT / dataset


def gold_dir(dataset: str) -> Path:
    return GOLD_ROOT / dataset


def silver_output_file(dataset: str) -> Path:
    return silver_dir(dataset) / f"{dataset}_logs_silver.parquet"


# ==================================================
# 3. CONFIG LOADING
# ==================================================

def load_json_object(path: Path, label: str) -> dict:
    if not path.is_file():
        raise FileNotFoundError(f"{label} not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise ValueError(f"{label} must be a JSON object: {path}")
    return data


def normalize_dataset_name(name: str) -> str:
    norm = str(name).strip().lower()
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", norm):
        raise ValueError(f"Invalid dataset name: '{name}'")
    return norm


def select_enabled_datasets(
    pipeline_cfg: dict,
    dataset_override: str | None,
) -> list[tuple[str, dict, Path]]:
    datasets_cfg = pipeline_cfg.get("datasets")
    if not isinstance(datasets_cfg, dict) or not datasets_cfg:
        raise ValueError("pipeline_config.json is missing a non-empty 'datasets' object.")

    override_norm = normalize_dataset_name(dataset_override) if dataset_override else None
    selected = []
    seen_keys = set()

    for name, entry in datasets_cfg.items():
        if not isinstance(entry, dict):
            raise ValueError(f"Dataset entry '{name}' must be a JSON object.")

        norm_name = normalize_dataset_name(name)
        if norm_name in seen_keys:
            raise ValueError(f"Duplicate normalized dataset key in pipeline config: '{norm_name}'")
        seen_keys.add(norm_name)

        enabled = entry.get("enabled", False)
        if not isinstance(enabled, bool):
            raise ValueError(f"datasets.{name}.enabled must be a JSON boolean.")

        if override_norm:
            if norm_name != override_norm:
                continue
        elif not enabled:
            continue

        cfg_rel = entry.get("config_file")
        if not isinstance(cfg_rel, str) or not cfg_rel.strip():
            raise ValueError(f"Dataset '{norm_name}' is missing 'config_file'.")

        cfg_path = resolve_project_path(cfg_rel)
        ds_cfg = load_json_object(cfg_path, f"Dataset config for '{norm_name}'")

        topic = ds_cfg.get("topic")
        if not isinstance(topic, str) or not topic.strip():
            raise ValueError(f"Dataset '{norm_name}' config is missing a non-empty 'topic'.")

        selected.append((norm_name, ds_cfg, cfg_path))

    if not selected:
        if override_norm:
            raise ValueError(
                f"Dataset '{override_norm}' was not found in pipeline_config.json."
            )
        raise ValueError(
            "No datasets selected to run. Enable one in pipeline_config.json or pass --dataset."
        )

    return selected


# ==================================================
# 4. COMMAND EXECUTION
# ==================================================

def format_command(command: list[str]) -> str:
    return " ".join(shlex.quote(part) for part in command)


def run_command(command: list[str], description: str) -> None:
    logger.info("=" * 70)
    logger.info("STARTING: %s", description)
    logger.info("COMMAND: %s", format_command(command))
    logger.info("=" * 70)

    result = subprocess.run(command, cwd=BASE_DIR, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"{description} failed with exit code {result.returncode}")

    logger.info("COMPLETED: %s", description)


# ==================================================
# 5. VALIDATION & STAGES
# ==================================================

def validate_project_files(
    enabled_datasets: list[tuple[str, dict, Path]],
    stages: dict,
) -> None:
    required_scripts = []
    if stages.get("run_producer", True):
        required_scripts.append(PRODUCER_SCRIPT)
    if stages.get("run_consumer", True):
        required_scripts.append(BRONZE_SCRIPT)
    if stages.get("run_transformations", True):
        required_scripts.extend([SILVER_SCRIPT, GOLD_SCRIPT])

    for script_path in required_scripts:
        if not script_path.is_file():
            raise FileNotFoundError(f"Required project file not found: {script_path}")

    for name, ds_cfg, _ in enabled_datasets:
        raw_file = ds_cfg.get("file")
        if not isinstance(raw_file, str) or not raw_file.strip():
            raise ValueError(f"Dataset '{name}' config is missing 'file'.")
        resolved_raw = resolve_project_path(raw_file)
        if not resolved_raw.is_file():
            raise FileNotFoundError(f"Raw log file for '{name}' not found: {resolved_raw}")

    logger.info("Project files and dataset configs validated successfully.")


def start_redpanda(redpanda_cfg: dict, args) -> None:
    start_flag = redpanda_cfg.get("start", True)
    if not isinstance(start_flag, bool):
        raise ValueError("redpanda.start must be a JSON boolean.")

    should_start = start_flag and not args.skip_docker

    if not should_start:
        logger.info("Skipping Docker startup. Assuming Redpanda is already running.")
    else:
        run_command(
            ["docker", "compose", "up", "-d", "--remove-orphans", "redpanda"],
            "Starting Redpanda",
        )

    logger.info("Waiting for Redpanda cluster health...")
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

    for attempt in range(1, args.health_retries + 1):
        result = subprocess.run(
            health_command,
            cwd=BASE_DIR,
            capture_output=True,
            text=True,
            check=False,
        )
        output_text = f"{result.stdout or ''}\n{result.stderr or ''}"
        if result.returncode == 0 and re.search(r"Healthy:\s*true", output_text, re.IGNORECASE):
            logger.info("Redpanda cluster is healthy.")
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
            time.sleep(args.health_interval)

    raise RuntimeError("Redpanda did not become healthy within the configured timeout.")


def run_producer_for_dataset(cfg_path: Path) -> None:
    command = [
        sys.executable,
        str(PRODUCER_SCRIPT),
        "--config",
        str(cfg_path),
    ]
    run_command(command, f"Kafka Producer ({cfg_path.name})")


def run_bronze_consumer(dataset_name: str, ds_cfg: dict, bootstrap: str, args) -> None:
    out_dir = bronze_dir(dataset_name)
    out_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = out_dir / "bronze_metrics.json"
    group_id = args.bronze_group_id or f"bronze-{dataset_name}"

    ds_bootstrap = ds_cfg.get("bootstrap")
    resolved_bootstrap = (
        ds_bootstrap.strip()
        if isinstance(ds_bootstrap, str) and ds_bootstrap.strip()
        else bootstrap
    )

    command = [
        sys.executable,
        str(BRONZE_SCRIPT),
        "--dataset", dataset_name,
        "--topic", ds_cfg["topic"].strip(),
        "--bootstrap", resolved_bootstrap,
        "--group-id", group_id,
        "--output", str(out_dir),
        "--metrics-file", str(metrics_path),
        "--max-messages", str(args.bronze_max_messages),
        "--timeout-ms", str(args.bronze_timeout_ms),
        "--commit-retries", str(args.commit_retries),
    ]
    run_command(command, f"Bronze Kafka Consumer ({dataset_name})")


def run_silver_transform(dataset_name: str) -> Path:
    in_dir = bronze_dir(dataset_name)
    out_dir = silver_dir(dataset_name)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = silver_output_file(dataset_name)
    metrics_path = out_dir / "silver_metrics.json"

    command = [
        sys.executable,
        str(SILVER_SCRIPT),
        "--dataset", dataset_name,
        "--input-dir", str(in_dir),
        "--output", str(out_file),
        "--metrics-file", str(metrics_path),
    ]
    run_command(command, f"Silver Transformation ({dataset_name})")

    if not out_file.is_file():
        raise FileNotFoundError(
            f"Silver transformation for '{dataset_name}' completed, but output missing: {out_file}"
        )
    logger.info("Silver Parquet output verified (%s): %s", dataset_name, out_file)
    return out_file


def run_gold_transform(dataset_name: str, silver_file: Path) -> None:
    out_dir = gold_dir(dataset_name)
    out_dir.mkdir(parents=True, exist_ok=True)
    metrics_path = out_dir / "gold_metrics.json"

    command = [
        sys.executable,
        str(GOLD_SCRIPT),
        "--dataset", dataset_name,
        "--input", str(silver_file),
        "--output-dir", str(out_dir),
        "--metrics-file", str(metrics_path),
    ]
    run_command(command, f"Gold Transformation ({dataset_name})")


def print_pipeline_summary(enabled_datasets: list[tuple[str, dict, Path]]) -> None:
    logger.info("")
    logger.info("=" * 70)
    logger.info("AIOPS PIPELINE COMPLETED SUCCESSFULLY")
    logger.info("=" * 70)
    for name, ds_cfg, _ in enabled_datasets:
        producer_metrics = resolve_project_path(
            ds_cfg.get("metrics_file") or (OUTPUT_DIR / "metrics" / f"{name}_producer_metrics.json")
        )
        logger.info("[%s] Producer metrics : %s", name, producer_metrics)
        logger.info("[%s] Bronze dir       : %s", name, bronze_dir(name))
        logger.info("[%s] Bronze metrics   : %s", name, bronze_dir(name) / "bronze_metrics.json")
        logger.info("[%s] Silver output    : %s", name, silver_output_file(name))
        logger.info("[%s] Silver metrics   : %s", name, silver_dir(name) / "silver_metrics.json")
        logger.info("[%s] Gold dir         : %s", name, gold_dir(name))
        logger.info("[%s] Gold metrics     : %s", name, gold_dir(name) / "gold_metrics.json")
    logger.info("=" * 70)


# ==================================================
# 6. ARGUMENT PARSING & MAIN
# ==================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="Run the AIOps Incident Intelligence Platform pipeline."
    )
    parser.add_argument(
        "--pipeline-config",
        type=Path,
        default=DEFAULT_PIPELINE_CONFIG,
        help="Path to pipeline_config.json.",
    )
    parser.add_argument(
        "--dataset",
        type=str,
        default=None,
        help="Optional override to run a single dataset defined in pipeline_config.json regardless of 'enabled'.",
    )
    parser.add_argument("--bronze-max-messages", type=int, default=100000)
    parser.add_argument("--bronze-group-id", type=str, default=None)
    parser.add_argument("--bronze-timeout-ms", type=int, default=10000)
    parser.add_argument("--commit-retries", type=int, default=3)
    parser.add_argument("--skip-docker", action="store_true")
    parser.add_argument("--health-retries", type=int, default=20)
    parser.add_argument("--health-interval", type=int, default=3)
    parser.add_argument("--skip-silver", action="store_true")
    parser.add_argument("--skip-gold", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    try:
        pipeline_cfg = load_json_object(
            resolve_project_path(args.pipeline_config),
            "Pipeline config",
        )
        redpanda_cfg = pipeline_cfg.get("redpanda", {})
        if not isinstance(redpanda_cfg, dict):
            raise ValueError("pipeline_config.json 'redpanda' must be a JSON object.")

        stages = pipeline_cfg.get("pipeline", {})
        if not isinstance(stages, dict):
            raise ValueError("pipeline_config.json 'pipeline' must be a JSON object.")

        cfg_host = redpanda_cfg.get("host")
        bootstrap = (
            cfg_host.strip()
            if isinstance(cfg_host, str) and cfg_host.strip()
            else DEFAULT_BOOTSTRAP
        )

        enabled_datasets = select_enabled_datasets(pipeline_cfg, args.dataset)

        if args.bronze_max_messages <= 0:
            raise ValueError("--bronze-max-messages must be greater than zero.")
        if args.bronze_timeout_ms <= 0:
            raise ValueError("--bronze-timeout-ms must be greater than zero.")
        if args.commit_retries < 0:
            raise ValueError("--commit-retries cannot be negative.")
        if args.health_retries <= 0:
            raise ValueError("--health-retries must be greater than zero.")
        if args.health_interval <= 0:
            raise ValueError("--health-interval must be greater than zero.")

        validate_project_files(enabled_datasets, stages)
        start_redpanda(redpanda_cfg, args)

        if stages.get("run_producer", True):
            for _, _, cfg_path in enabled_datasets:
                run_producer_for_dataset(cfg_path)

        if stages.get("run_consumer", True):
            for name, ds_cfg, _ in enabled_datasets:
                run_bronze_consumer(name, ds_cfg, bootstrap, args)

        if stages.get("run_transformations", True):
            for name, _, _ in enabled_datasets:
                out_file = silver_output_file(name)

                if args.skip_silver:
                    logger.warning("Skipping Silver transformation for '%s'.", name)
                    if not out_file.is_file():
                        raise FileNotFoundError(
                            f"Cannot continue to Gold for '{name}': existing Silver output not found at {out_file}"
                        )
                else:
                    out_file = run_silver_transform(name)

                if args.skip_gold:
                    logger.warning("Skipping Gold transformation for '%s'.", name)
                else:
                    run_gold_transform(name, out_file)

        print_pipeline_summary(enabled_datasets)
        return 0

    except Exception:
        logger.exception("AIOPS PIPELINE FAILED.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
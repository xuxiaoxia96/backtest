"""Entry point for the backtest-engine scheduler service.

Loads configuration from conf/scheduler.yaml, creates the appropriate
queue backend (Kafka or Redis), initialises the executor and
Dispatcher, and runs the main scheduling loop.

Usage:
    backtest-engine
    backtest-engine --config /path/to/scheduler.yaml
    backtest-engine --engine-config /path/to/engine.yaml
"""

import logging
import os
import signal
import sys
from pathlib import Path
from typing import Optional

import typer
import yaml

from backtest_engine.components.mq.base import QueueConsumer, QueueProducer
from backtest_engine.components.mq.kafka_queue import KafkaConsumer, KafkaProducer
from backtest_engine.components.mq.redis_queue import RedisStreamConsumer, RedisStreamProducer
from backtest_engine.service.scheduler.checkpoint import CheckpointManager
from backtest_engine.service.scheduler.dispatcher import Dispatcher
from backtest_engine.service.scheduler.executor.local import LocalExecutor
from backtest_engine.service.scheduler.state import TaskStateManager
from backtest_engine.service.scheduler.worker_pool import WorkerPool

app = typer.Typer(help="Backtest Engine Scheduler")

logger = logging.getLogger("backtest-engine")

# Default config paths relative to the service root
# launcher/main.py
# .parent   = launcher/
# .parent×2 = backtest-engine/  ← service root (where conf/ lives)
_PACKAGE_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_SCHEDULER_CONFIG = str(_PACKAGE_ROOT / "conf" / "scheduler.yaml")
_DEFAULT_ENGINE_CONFIG = str(_PACKAGE_ROOT / "conf" / "engine.yaml")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _setup_logging() -> None:
    """Configure the root logger for structured console output."""
    log_level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, log_level, logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )


def _load_config(path: str) -> dict:
    """Load and return the YAML configuration file.

    Args:
        path: Absolute or relative path to the YAML config file.

    Returns:
        Parsed configuration dictionary.

    Raises:
        FileNotFoundError: If the config file does not exist.
        yaml.YAMLError: If the file is not valid YAML.
    """
    config_path = Path(path).resolve()
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with open(config_path, "r", encoding="utf-8") as fh:
        config = yaml.safe_load(fh)

    logger.info("Loaded config from %s", config_path)
    return config


def _create_consumer(config: dict) -> QueueConsumer:
    """Instantiate the correct QueueConsumer based on config.

    Args:
        config: Full scheduler configuration dict.

    Returns:
        A QueueConsumer instance (Kafka or Redis).
    """
    queue_type = config.get("queue", {}).get("type", "kafka").lower()

    if queue_type == "kafka":
        kafka_cfg = config["queue"]["kafka"]
        return KafkaConsumer(
            brokers=kafka_cfg["brokers"],
            group_id=kafka_cfg["group_id"],
        )
    elif queue_type == "redis":
        redis_cfg = config["queue"]["redis"]
        return RedisStreamConsumer(
            redis_url=redis_cfg["url"],
            group_name=redis_cfg["group_name"],
            consumer_name=redis_cfg["consumer_name"],
        )
    else:
        raise ValueError(f"Unsupported queue type: {queue_type}")


def _create_producer(config: dict) -> QueueProducer:
    """Instantiate the correct QueueProducer based on config.

    Args:
        config: Full scheduler configuration dict.

    Returns:
        A QueueProducer instance (Kafka or Redis).
    """
    queue_type = config.get("queue", {}).get("type", "kafka").lower()

    if queue_type == "kafka":
        kafka_cfg = config["queue"]["kafka"]
        return KafkaProducer(brokers=kafka_cfg["brokers"])
    elif queue_type == "redis":
        redis_cfg = config["queue"]["redis"]
        return RedisStreamProducer(redis_url=redis_cfg["url"])
    else:
        raise ValueError(f"Unsupported queue type: {queue_type}")


# ---------------------------------------------------------------------------
# CLI command
# ---------------------------------------------------------------------------

@app.command()
def run(
    config: str = typer.Option(
        _DEFAULT_SCHEDULER_CONFIG,
        "--config",
        "-c",
        help="Path to scheduler.yaml config file",
    ),
    engine_config: str = typer.Option(
        _DEFAULT_ENGINE_CONFIG,
        "--engine-config",
        "-e",
        help="Path to engine.yaml config file",
    ),
) -> None:
    """Start the backtest engine scheduler service."""
    _setup_logging()

    # Load scheduler configuration
    sched_cfg = _load_config(config)

    # Load engine configuration (used by individual workers)
    eng_cfg: dict = {}
    try:
        eng_cfg = _load_config(engine_config)
        logger.info("Loaded engine config from %s", engine_config)
    except FileNotFoundError:
        logger.warning("Engine config not found at %s, using defaults", engine_config)

    # Build queue consumer and producer
    consumer = _create_consumer(sched_cfg)
    producer = _create_producer(sched_cfg)

    # Build state and checkpoint managers (shared by both modes)
    redis_url = sched_cfg.get("redis", {}).get("url", "redis://localhost:6379/0")
    state_manager = TaskStateManager(redis_url=redis_url)
    checkpoint_manager = CheckpointManager(redis_url=redis_url)

    # Determine operating mode
    mode: str = sched_cfg.get("mode", "local").lower()
    worker_cfg = sched_cfg.get("worker", {})
    max_workers: int = worker_cfg.get("max_workers", 4)

    if mode == "ray":
        # ── Ray distributed mode ────────────────────────────────────
        try:
            import ray
            from backtest_engine.service.scheduler.executor.ray_executor import RayExecutor
        except ImportError as exc:
            logger.error(
                "Ray mode requested but 'ray' is not installed: %s.  "
                "Install with: pip install 'ray[default]>=2.9.0'",
                exc,
            )
            raise typer.Exit(code=1)

        ray_cfg = sched_cfg.get("ray", {})
        ray_address: str = ray_cfg.get("address", "auto")
        dashboard_host: str = ray_cfg.get("dashboard_host", "0.0.0.0")

        logger.info(
            "Initialising Ray (address=%s, dashboard_host=%s)",
            ray_address,
            dashboard_host,
        )
        ray.init(
            address=ray_address,
            dashboard_host=dashboard_host,
            ignore_reinit_error=True,
        )

        executor = RayExecutor(
            max_workers=max_workers,
            engine_config=eng_cfg,
            ray_config=ray_cfg,
        )

        logger.info(
            "Starting backtest-engine scheduler in RAY mode "
            "(queue=%s, max_workers=%d, ray_address=%s)",
            sched_cfg.get("queue", {}).get("type", "kafka"),
            max_workers,
            ray_address,
        )

    else:
        # ── Local multiprocessing mode (default) ─────────────────────
        cpu_pinning: bool = worker_cfg.get("cpu_pinning", False)
        cpu_list: list[int] | None = worker_cfg.get("cpu_list")
        pool = WorkerPool(
            max_workers=max_workers,
            engine_config=eng_cfg,
            cpu_pinning=cpu_pinning,
            cpu_list=cpu_list,
        )

        executor = LocalExecutor(pool)

        logger.info(
            "Starting backtest-engine scheduler in LOCAL mode "
            "(queue=%s, max_workers=%d)",
            sched_cfg.get("queue", {}).get("type", "kafka"),
            max_workers,
        )

    dispatcher = Dispatcher(
        consumer=consumer,
        producer=producer,
        executor=executor,
        config=sched_cfg,
        state_manager=state_manager,
        checkpoint_manager=checkpoint_manager,
    )

    # Register signal handlers for graceful shutdown
    def _signal_handler(signum: int, frame) -> None:
        sig_name = signal.Signals(signum).name
        logger.info("Received %s, initiating graceful shutdown...", sig_name)
        dispatcher.shutdown()

    signal.signal(signal.SIGTERM, _signal_handler)
    signal.signal(signal.SIGINT, _signal_handler)

    try:
        dispatcher.run()
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt received")
        dispatcher.shutdown()
    except Exception:
        logger.exception("Fatal error in scheduler")
        dispatcher.shutdown()
        raise typer.Exit(code=1)

    logger.info("Backtest engine scheduler stopped")


def main() -> None:
    """Package entry point registered in pyproject.toml."""
    app()


if __name__ == "__main__":
    main()

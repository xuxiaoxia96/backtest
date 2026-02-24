"""Dynamic strategy loading and discovery.

Loads strategy classes by name using importlib, scanning the
``backtest_engine/components/strategies/examples/`` directory for available
implementations.  Each strategy module is expected to contain exactly
one subclass of :class:`backtest_engine.components.strategies.base.BacktestStrategy`.
"""

import importlib
import importlib.util
import inspect
import logging
import os
import sys
from pathlib import Path
from typing import Optional

from backtest_engine.components.strategies.base import BacktestStrategy

logger = logging.getLogger(__name__)

# service/engine/strategy_loader.py
# .parent   = service/engine/
# .parent×2 = service/
# .parent×3 = backtest-engine/  ← service root (where conf/ lives)
_ENGINE_ROOT = Path(__file__).resolve().parent.parent.parent
_DEFAULT_STRATEGIES_DIR = str(
    _ENGINE_ROOT / "components" / "strategies" / "examples"
)

# Mapping from strategy short name to module path.
# This can be extended at runtime via register_strategy().
_STRATEGY_REGISTRY: dict[str, str] = {}


def _find_strategy_class(module) -> Optional[type]:
    """Find the first BacktestStrategy subclass defined in a module.

    Args:
        module: An imported Python module.

    Returns:
        The strategy class, or None if none found.
    """
    for name, obj in inspect.getmembers(module, inspect.isclass):
        if (
            issubclass(obj, BacktestStrategy)
            and obj is not BacktestStrategy
            and obj.__module__ == module.__name__
        ):
            return obj
    return None


def register_strategy(name: str, module_path: str) -> None:
    """Register a strategy name -> module path mapping.

    Args:
        name: Short strategy name (e.g. "dual_ma").
        module_path: Dotted module path
                     (e.g. "backtest_engine.components.strategies.examples.dual_ma").
    """
    _STRATEGY_REGISTRY[name] = module_path
    logger.info("Registered strategy '%s' -> %s", name, module_path)


def load_strategy(
    strategy_name: str,
    params: dict,
    strategies_dir: Optional[str] = None,
) -> BacktestStrategy:
    """Load and instantiate a strategy by name.

    Resolution order:
    1. Check the in-memory registry (_STRATEGY_REGISTRY).
    2. Try ``backtest_engine.components.strategies.examples.{strategy_name}`` as a module path.
    3. Scan ``strategies_dir`` for a matching ``.py`` file.

    Args:
        strategy_name: Strategy identifier (e.g. "dual_ma").
        params: Parameter dict to pass to the strategy constructor.
        strategies_dir: Optional directory to search for strategy
                        modules.  Defaults to
                        ``backtest_engine/components/strategies/examples/``.

    Returns:
        An instantiated BacktestStrategy subclass.

    Raises:
        ValueError: If the strategy cannot be found or loaded.
    """
    strategies_dir = strategies_dir or _DEFAULT_STRATEGIES_DIR

    # 1. Check registry
    module_path = _STRATEGY_REGISTRY.get(strategy_name)

    # 2. Default convention: backtest_engine.components.strategies.examples.<name>
    if module_path is None:
        module_path = f"backtest_engine.components.strategies.examples.{strategy_name}"

    # Attempt import
    try:
        logger.debug("Importing strategy module: %s", module_path)
        module = importlib.import_module(module_path)
    except ModuleNotFoundError:
        # 3. Try importing from the strategies_dir as a file path fallback.
        py_file = os.path.join(strategies_dir, f"{strategy_name}.py")
        if os.path.isfile(py_file):
            spec = importlib.util.spec_from_file_location(
                f"backtest_engine.components.strategies.examples.{strategy_name}", py_file
            )
            if spec is not None and spec.loader is not None:
                module = importlib.util.module_from_spec(spec)
                sys.modules[spec.name] = module
                spec.loader.exec_module(module)
                logger.info("Loaded strategy from file: %s", py_file)
            else:
                raise ValueError(
                    f"Could not create module spec for strategy file: {py_file}"
                )
        else:
            raise ValueError(
                f"Strategy '{strategy_name}' not found. "
                f"Tried module '{module_path}' and file '{py_file}'."
            )

    # Find the strategy class in the module.
    strategy_cls = _find_strategy_class(module)
    if strategy_cls is None:
        raise ValueError(
            f"No BacktestStrategy subclass found in module '{module_path}'. "
            f"Available names: {[n for n, _ in inspect.getmembers(module, inspect.isclass)]}"
        )

    # Instantiate with params.
    instance = strategy_cls(params)
    logger.info(
        "Loaded strategy '%s' (%s) with params: %s",
        instance.name, strategy_cls.__name__, params,
    )
    return instance


def list_strategies(strategies_dir: Optional[str] = None) -> list[dict]:
    """Discover all available strategies in the examples directory.

    Scans for ``.py`` files (excluding ``__init__.py``), imports each
    module, and extracts the strategy metadata.

    Args:
        strategies_dir: Directory to scan.  Defaults to
                        ``backtest_engine/components/strategies/examples/``.

    Returns:
        A list of dicts, each containing: name, description,
        param_schema, module_path, and file_path.
    """
    strategies_dir = strategies_dir or _DEFAULT_STRATEGIES_DIR
    dir_path = Path(strategies_dir)

    if not dir_path.is_dir():
        logger.warning("Strategies directory not found: %s", strategies_dir)
        return []

    results: list[dict] = []

    for py_file in sorted(dir_path.glob("*.py")):
        if py_file.name.startswith("__"):
            continue

        module_name = py_file.stem
        module_path = f"backtest_engine.components.strategies.examples.{module_name}"

        try:
            module = importlib.import_module(module_path)

            # Reload in case the module was cached from a previous scan.
            importlib.reload(module)

            strategy_cls = _find_strategy_class(module)
            if strategy_cls is None:
                logger.debug("No strategy class in %s, skipping", py_file)
                continue

            results.append({
                "name": strategy_cls.name,
                "description": strategy_cls.description,
                "param_schema": strategy_cls.param_schema,
                "module_path": module_path,
                "file_path": str(py_file.resolve()),
            })

        except Exception:
            logger.exception("Failed to load strategy from %s", py_file)

    logger.info("Discovered %d strategies in %s", len(results), strategies_dir)
    return results

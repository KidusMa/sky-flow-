"""Configuration loading: configs/settings.yaml merged with SKYFLOW__SECTION__KEY env overrides."""

from __future__ import annotations

import copy
import os
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(os.environ.get("SKYFLOW_HOME", Path(__file__).resolve().parents[2]))
DEFAULT_CONFIG = PROJECT_ROOT / "configs" / "settings.yaml"
ENV_PREFIX = "SKYFLOW__"


def _coerce(value: str) -> Any:
    """Parse env strings as YAML scalars so 'true', '10', 'null' get proper types."""
    try:
        return yaml.safe_load(value)
    except yaml.YAMLError:
        return value


def apply_env_overrides(config: dict[str, Any], environ: dict[str, str] | None = None) -> dict[str, Any]:
    environ = dict(os.environ if environ is None else environ)
    result = copy.deepcopy(config)
    for key, raw in environ.items():
        if not key.startswith(ENV_PREFIX):
            continue
        path = [p.lower() for p in key[len(ENV_PREFIX) :].split("__") if p]
        node = result
        for part in path[:-1]:
            node = node.setdefault(part, {})
        node[path[-1]] = _coerce(raw)
    return result


@lru_cache(maxsize=4)
def load_settings(path: str | None = None) -> dict[str, Any]:
    cfg_path = Path(path or os.environ.get("SKYFLOW_CONFIG", DEFAULT_CONFIG))
    with cfg_path.open() as fh:
        config = yaml.safe_load(fh) or {}
    return apply_env_overrides(config)


def resolve_path(p: str | Path) -> Path:
    p = Path(p)
    return p if p.is_absolute() else PROJECT_ROOT / p

"""Expand environment references in parsed configuration values."""

import os
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from dotenv import dotenv_values


_REFERENCE = re.compile(r"\${([A-Za-z_][A-Za-z_0-9]*)(?::([^}]*))?}")


def environment(root: Path) -> dict[str, str]:
    values = {k: v for k, v in dotenv_values(root / ".env", interpolate=False).items() if v is not None}
    return {**values, **os.environ}


def expand_env(value: Any, variables: Mapping[str, str]) -> Any:
    if isinstance(value, dict):
        return {key: expand_env(item, variables) for key, item in value.items()}
    if isinstance(value, list):
        return [expand_env(item, variables) for item in value]
    if not isinstance(value, str):
        return value

    def replace(match: re.Match) -> str:
        name, fallback = match.groups()
        if name in variables:
            return variables[name]
        if fallback is not None:
            return fallback
        raise ValueError(f"Missing environment variable: {name}")

    return _REFERENCE.sub(replace, value)

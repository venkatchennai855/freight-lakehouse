"""Load source configs and reject mistakes before a pipeline starts."""

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

import yaml

CONFIG_DIR = Path(__file__).parent
SUPPORTED_FORMATS = {"csv", "json", "xml"}
REQUIRED_KEYS = {"name", "format", "path", "schema_file", "target"}
ALLOWED_KEYS = REQUIRED_KEYS | {"reader_options"}
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]*")


class ConfigError(ValueError):
    """A source config is invalid."""


@dataclass(frozen=True)
class SourceConfig:
    name: str
    format: str
    path: str
    schema: str
    target: str
    reader_options: dict[str, str] = field(default_factory=dict)


def load_source(file: Path, schema_dir: Path = CONFIG_DIR / "schemas") -> SourceConfig:
    """Read and validate one source config."""

    def fail(message: str) -> ConfigError:
        return ConfigError(f"{file.name}: {message}")

    try:
        raw: Any = yaml.safe_load(file.read_text(encoding="utf-8"))
    except yaml.YAMLError as error:
        raise fail(f"not valid YAML: {error}") from error
    if not isinstance(raw, dict):
        raise fail("expected a mapping of settings")

    if missing := REQUIRED_KEYS - raw.keys():
        raise fail(f"missing {', '.join(sorted(missing))}")
    if unknown := raw.keys() - ALLOWED_KEYS:
        raise fail(f"unknown setting {', '.join(sorted(map(str, unknown)))}")
    for key in sorted(REQUIRED_KEYS):
        if not isinstance(raw[key], str) or not raw[key].strip():
            raise fail(f"{key} must be non-empty text")

    for key in ("name", "target"):
        if not IDENTIFIER.fullmatch(raw[key]):
            raise fail(f"{key} must use lowercase letters, digits and underscores")
    if raw["format"] not in SUPPORTED_FORMATS:
        raise fail(f"format must be one of {', '.join(sorted(SUPPORTED_FORMATS))}")

    path = PurePosixPath(raw["path"])
    if path.is_absolute() or ".." in path.parts:
        raise fail("path must stay inside the landing volume")

    options = raw.get("reader_options") or {}
    if not isinstance(options, dict):
        raise fail("reader_options must be a mapping")
    if raw["format"] == "xml" and not options.get("rowTag"):
        raise fail("xml sources need reader_options.rowTag")

    if Path(raw["schema_file"]).name != raw["schema_file"]:
        raise fail("schema_file must be a file name, not a path")
    schema_file = schema_dir / raw["schema_file"]
    if not schema_file.is_file():
        raise fail(f"schema file {raw['schema_file']} does not exist")

    return SourceConfig(
        name=raw["name"],
        format=raw["format"],
        path=raw["path"],
        schema=schema_file.read_text(encoding="utf-8").strip(),
        target=raw["target"],
        reader_options={str(key): _option_text(value) for key, value in options.items()},
    )


def load_sources(config_dir: Path = CONFIG_DIR) -> list[SourceConfig]:
    """Read every source config, in name order, and check that they do not clash."""
    files = sorted((config_dir / "sources").glob("*.yml"))
    if not files:
        raise ConfigError(f"no source configs found in {config_dir / 'sources'}")
    sources = [load_source(file, config_dir / "schemas") for file in files]

    for key in ("name", "target", "path"):
        values = [getattr(source, key).rstrip("/") for source in sources]
        if repeated := {value for value in values if values.count(value) > 1}:
            raise ConfigError(f"{key} is used by more than one source: {', '.join(repeated)}")
    return sources


def _option_text(value: Any) -> str:
    """Spark reader options are text, and booleans must be lowercase."""
    return str(value).lower() if isinstance(value, bool) else str(value)

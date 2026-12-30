from pathlib import Path

import pytest
import yaml

from freight.config import ConfigError, load_source, load_sources

VALID = {
    "name": "orders",
    "format": "json",
    "path": "orders/",
    "schema_file": "orders.ddl",
    "target": "orders_raw",
}


@pytest.fixture
def config_dir(tmp_path: Path) -> Path:
    (tmp_path / "sources").mkdir()
    (tmp_path / "schemas").mkdir()
    (tmp_path / "schemas" / "orders.ddl").write_text("id STRING\n", encoding="utf-8")
    return tmp_path


def save(config_dir: Path, settings: object, name: str = "orders") -> Path:
    file = config_dir / "sources" / f"{name}.yml"
    file.write_text(yaml.safe_dump(settings), encoding="utf-8")
    return file


def test_project_sources_are_valid():
    sources = load_sources()
    options = {source.name: source.reader_options for source in sources}
    assert options == {
        "carriers": {"header": "true"},
        "customers": {},
        "shipments": {"rowTag": "manifest"},
        "tracking_events": {},
    }
    assert all(source.schema for source in sources)


def test_reader_options_become_spark_text(config_dir):
    file = save(config_dir, VALID | {"reader_options": {"multiLine": True, "limit": 5}})
    source = load_source(file, config_dir / "schemas")
    assert source.reader_options == {"multiLine": "true", "limit": "5"}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"format": "parquet"}, "format must be one of"),
        ({"format": "xml"}, "rowTag"),
        ({"formt": "json"}, "unknown setting formt"),
        ({"name": "Orders!"}, "name must use lowercase"),
        ({"target": ""}, "target must be non-empty"),
        ({"path": "../secrets"}, "inside the landing volume"),
        ({"path": "/Volumes/other"}, "inside the landing volume"),
        ({"schema_file": "nope.ddl"}, "does not exist"),
        ({"schema_file": "../orders.ddl"}, "not a path"),
        ({"reader_options": ["rowTag"]}, "must be a mapping"),
    ],
)
def test_mistakes_are_rejected(config_dir, change, message):
    file = save(config_dir, VALID | change)
    with pytest.raises(ConfigError, match=message):
        load_source(file, config_dir / "schemas")


def test_missing_setting_is_named(config_dir):
    file = save(config_dir, {key: value for key, value in VALID.items() if key != "target"})
    with pytest.raises(ConfigError, match="orders.yml: missing target"):
        load_source(file, config_dir / "schemas")


@pytest.mark.parametrize("text", ["", "- a\n- b\n", "name: [unclosed"])
def test_malformed_files_are_rejected(config_dir, text):
    file = config_dir / "sources" / "orders.yml"
    file.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigError):
        load_source(file, config_dir / "schemas")


def test_two_sources_cannot_share_a_target(config_dir):
    save(config_dir, VALID)
    save(config_dir, VALID | {"name": "returns", "path": "returns/"}, name="returns")
    with pytest.raises(ConfigError, match="target is used by more than one source"):
        load_sources(config_dir)


def test_two_sources_cannot_share_a_path(config_dir):
    save(config_dir, VALID)
    save(
        config_dir,
        VALID | {"name": "returns", "target": "returns_raw", "path": "orders"},
        name="returns",
    )
    with pytest.raises(ConfigError, match="path is used by more than one source"):
        load_sources(config_dir)


def test_no_sources_is_an_error(config_dir):
    with pytest.raises(ConfigError, match="no source configs"):
        load_sources(config_dir)

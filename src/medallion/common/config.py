"""
Load and validate the YAML configuration.

Two kinds of config:
  config/sources/<name>.yaml        WHAT to extract (same in every environment)
  config/environments/<env>.yaml    WHERE / HOW MUCH (differs per environment)

Every file is checked against a schema here, so a typo fails immediately with a
clear message instead of causing strange behaviour halfway through a run.
"""
from __future__ import annotations

from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, HttpUrl, ValidationError, model_validator

NAME_PATTERN = r"^[a-z][a-z0-9_]*$"


class ConfigError(Exception):
    """Raised when configuration is missing or invalid."""


class StrictModel(BaseModel):
    # extra="forbid": unknown keys (typos like "primery_key") are errors, not silently ignored.
    # frozen=True: config cannot be changed by code after loading.
    model_config = ConfigDict(extra="forbid", frozen=True)


class AuthConfig(StrictModel):
    app_token_env: str | None = None


class ExtractionConfig(StrictModel):
    mode: Literal["incremental", "snapshot"]
    watermark_column: str | None = None
    order_by: list[str] = Field(min_length=1)
    page_size: int = Field(default=1000, ge=1, le=50_000)

    @model_validator(mode="after")
    def check_watermark_rules(self) -> "ExtractionConfig":
        if self.mode == "incremental" and not self.watermark_column:
            raise ValueError("incremental mode needs a watermark_column")
        if self.watermark_column and self.order_by[0] != self.watermark_column:
            raise ValueError("order_by must start with the watermark_column")
        return self


class SourceConfig(StrictModel):
    name: str = Field(pattern=NAME_PATTERN)
    description: str
    type: Literal["socrata"]
    base_url: HttpUrl
    primary_key: list[str] = Field(min_length=1)
    include_system_fields: bool = True
    auth: AuthConfig = AuthConfig()
    extraction: ExtractionConfig


class EnvironmentConfig(StrictModel):
    environment: Literal["dev", "staging", "production"]
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"]
    enabled_sources: list[str] = Field(min_length=1)
    max_records_per_run: int | None = Field(default=None, ge=1)
    storage_mode: Literal["artifact", "persistent"]


def _read_yaml(path: Path) -> dict:
    if not path.is_file():
        raise ConfigError(f"Config file not found: {path}")
    with path.open(encoding="utf-8") as fh:
        data = yaml.safe_load(fh)  # safe_load never executes code from the file
    if not isinstance(data, dict):
        raise ConfigError(f"{path} must contain a YAML mapping (key: value pairs)")
    return data


def _validate(model: type[StrictModel], data: dict, path: Path):
    try:
        return model.model_validate(data)
    except ValidationError as e:
        raise ConfigError(f"Invalid config in {path}:\n{e}") from e


def load_environment(env: str, config_dir: Path) -> EnvironmentConfig:
    path = config_dir / "environments" / f"{env}.yaml"
    cfg = _validate(EnvironmentConfig, _read_yaml(path), path)
    if cfg.environment != env:
        raise ConfigError(f"{path} says environment '{cfg.environment}', expected '{env}'")
    return cfg


def load_source(name: str, config_dir: Path) -> SourceConfig:
    path = config_dir / "sources" / f"{name}.yaml"
    cfg = _validate(SourceConfig, _read_yaml(path), path)
    if cfg.name != name:
        raise ConfigError(f"{path} says name '{cfg.name}', expected '{name}'")
    return cfg


def load_run_config(env: str, source: str, config_dir: Path) -> tuple[EnvironmentConfig, SourceConfig]:
    """Load both files and check the source is allowed to run in this environment."""
    env_cfg = load_environment(env, config_dir)
    if source not in env_cfg.enabled_sources:
        raise ConfigError(
            f"Source '{source}' is not enabled in environment '{env}' "
            f"(enabled: {', '.join(env_cfg.enabled_sources)})"
        )
    return env_cfg, load_source(source, config_dir)

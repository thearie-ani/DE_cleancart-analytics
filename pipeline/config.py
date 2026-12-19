
from pathlib import Path

import yaml


# Standard internal columns shared across all datasets
STANDARD_COLUMNS = {
    "invoice_no",
    "stock_code",
    "description",
    "quantity",
    "invoice_date",
    "unit_price",
    "customer_id",
    "country",
}


class ConfigurationError(Exception):
    """Raised when a dataset configuration is invalid."""


class SchemaValidationError(Exception):
    """Raised when source data does not match the required schema."""


def load_mapping_config(config_path: str | Path) -> dict:
    """
    Load a dataset mapping configuration from a YAML file.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Parsed YAML configuration as a dictionary.
    """
    config_path = Path(config_path)

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_path}"
        )

    if config_path.suffix.lower() not in {".yaml", ".yml"}:
        raise ConfigurationError(
            "Configuration file must have a .yaml or .yml extension."
        )

    try:
        with config_path.open("r", encoding="utf-8") as file:
            config = yaml.safe_load(file)
    except yaml.YAMLError as error:
        raise ConfigurationError(
            f"Invalid YAML configuration: {error}"
        ) from error

    if not isinstance(config, dict):
        raise ConfigurationError(
            "YAML configuration must contain a dictionary."
        )

    validate_mapping_config(config)

    return config


def validate_mapping_config(config: dict) -> None:
    """
    Validate the structure and consistency of a mapping configuration.
    """
    required_keys = {
        "dataset_id",
        "dataset_name",
        "supported_formats",
        "required_source_columns",
        "column_mapping",
        "unavailable_internal_columns",
        "preserve_unmapped_columns",
    }

    missing_keys = required_keys - config.keys()

    if missing_keys:
        raise ConfigurationError(
            f"Missing configuration keys: {sorted(missing_keys)}"
        )

    if not isinstance(config["dataset_id"], str) or not config["dataset_id"].strip():
        raise ConfigurationError("dataset_id must be a non-empty string.")

    if not isinstance(config["dataset_name"], str) or not config["dataset_name"].strip():
        raise ConfigurationError("dataset_name must be a non-empty string.")

    formats = config["supported_formats"]

    if not isinstance(formats, list) or not formats:
        raise ConfigurationError(
            "supported_formats must be a non-empty list."
        )

    allowed_formats = {"csv", "xlsx", "xls"}

    if not all(
        isinstance(fmt, str) and fmt.lower() in allowed_formats
        for fmt in formats
    ):
        raise ConfigurationError(
            f"Supported formats must be selected from {sorted(allowed_formats)}."
        )

    required_columns = config["required_source_columns"]
    mapping = config["column_mapping"]
    unavailable = config["unavailable_internal_columns"]

    if not isinstance(required_columns, list):
        raise ConfigurationError(
            "required_source_columns must be a list."
        )

    if not all(
        isinstance(column, str) and column.strip()
        for column in required_columns
    ):
        raise ConfigurationError(
            "Required source column names must be non-empty strings."
        )

    if len(required_columns) != len(set(required_columns)):
        raise ConfigurationError(
            "required_source_columns contains duplicate names."
        )

    if not isinstance(mapping, dict):
        raise ConfigurationError(
            "column_mapping must be a dictionary."
        )

    if not all(
        isinstance(internal, str)
        and internal in STANDARD_COLUMNS
        and isinstance(source, str)
        and source.strip()
        for internal, source in mapping.items()
    ):
        raise ConfigurationError(
            "column_mapping contains invalid internal or source column names."
        )

    if len(mapping) != len(set(mapping.values())):
        raise ConfigurationError(
            "Multiple internal columns cannot map to the same source column."
        )

    if not isinstance(unavailable, list):
        raise ConfigurationError(
            "unavailable_internal_columns must be a list."
        )

    if not all(
        isinstance(column, str) and column in STANDARD_COLUMNS
        for column in unavailable
    ):
        raise ConfigurationError(
            "unavailable_internal_columns contains unknown internal columns."
        )

    if len(unavailable) != len(set(unavailable)):
        raise ConfigurationError(
            "unavailable_internal_columns contains duplicates."
        )

    mapped_columns = set(mapping.keys())
    unavailable_columns = set(unavailable)

    if mapped_columns & unavailable_columns:
        raise ConfigurationError(
            "An internal column cannot be both mapped and unavailable."
        )

    if mapped_columns | unavailable_columns != STANDARD_COLUMNS:
        raise ConfigurationError(
            "Every standard internal column must be either mapped "
            "or explicitly marked unavailable."
        )

    missing_required_mappings = set(required_columns) - set(mapping.values())

    if missing_required_mappings:
        raise ConfigurationError(
            "Required source columns are not included in column_mapping: "
            f"{sorted(missing_required_mappings)}"
        )

    if not isinstance(config["preserve_unmapped_columns"], bool):
        raise ConfigurationError(
            "preserve_unmapped_columns must be true or false."
        )


def validate_source_columns(
    actual_columns: list[str],
    config: dict,
) -> None:
    """
    Check whether a dataset contains all required source columns.

    Args:
        actual_columns: Column names found in the uploaded dataset.
        config: Loaded dataset mapping configuration.

    Raises:
        SchemaValidationError: If required columns are missing.
    """
    required_columns = set(config["required_source_columns"])
    actual_columns = set(actual_columns)

    missing_columns = required_columns - actual_columns

    if missing_columns:
        raise SchemaValidationError(
            "Dataset schema validation failed. "
            f"Missing required columns: {sorted(missing_columns)}"
        )

from pathlib import Path
import re
import yaml

STANDARD_COLUMNS = {
    "invoice_no", "stock_code", "description", "quantity",
    "invoice_date", "unit_price", "customer_id", "country",
}


class ConfigurationError(Exception):
    """Raised when a mapping configuration is invalid."""


class SchemaValidationError(Exception):
    """Raised when source data does not match the required schema."""


def load_mapping_config(config_path: str | Path) -> dict:
    config_path = Path(config_path)
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")
    if config_path.suffix.lower() not in {".yaml", ".yml"}:
        raise ConfigurationError("Configuration file must use .yaml or .yml extension.")
    try:
        with config_path.open("r", encoding="utf-8") as file:
            config = yaml.safe_load(file)
    except yaml.YAMLError as error:
        raise ConfigurationError(f"Invalid YAML syntax: {error}") from error
    if not isinstance(config, dict):
        raise ConfigurationError("Configuration must contain a YAML dictionary.")
    validate_mapping_config(config)
    return config


def validate_mapping_config(config: dict) -> None:
    if not isinstance(config, dict):
        raise ConfigurationError("Configuration must be a dictionary.")
    required_keys = {
        "dataset_id", "dataset_name", "supported_formats",
        "required_source_columns", "column_mapping",
        "unavailable_internal_columns", "preserve_unmapped_columns",
    }
    missing_keys = required_keys - set(config.keys())
    if missing_keys:
        raise ConfigurationError(f"Missing configuration keys: {sorted(missing_keys)}")
    for key in ("dataset_id", "dataset_name"):
        if not isinstance(config[key], str) or not config[key].strip():
            raise ConfigurationError(f"{key} must be a non-empty string.")
    supported_formats = config["supported_formats"]
    if (not isinstance(supported_formats, list) or not supported_formats or
        not all(isinstance(fmt, str) and fmt.lower() in {"csv", "xlsx", "xls"}
                for fmt in supported_formats)):
        raise ConfigurationError("supported_formats must be a non-empty list containing csv, xlsx, or xls.")
    required_source_columns = config["required_source_columns"]
    if (not isinstance(required_source_columns, list) or
        not all(isinstance(column, str) and column.strip() for column in required_source_columns)):
        raise ConfigurationError("required_source_columns must be a list of non-empty strings.")
    if len(required_source_columns) != len(set(required_source_columns)):
        raise ConfigurationError("required_source_columns contains duplicate columns.")
    column_mapping = config["column_mapping"]
    if not isinstance(column_mapping, dict) or not column_mapping:
        raise ConfigurationError("column_mapping must be a non-empty dictionary.")
    for internal_column, source_column in column_mapping.items():
        if internal_column not in STANDARD_COLUMNS:
            raise ConfigurationError(f"Invalid internal column: {internal_column}")
        if not isinstance(source_column, str) or not source_column.strip():
            raise ConfigurationError(f"Invalid source column for {internal_column}.")
    source_columns = list(column_mapping.values())
    if len(source_columns) != len(set(source_columns)):
        raise ConfigurationError("A source column cannot map to multiple internal columns.")
    unavailable_columns = config["unavailable_internal_columns"]
    if (not isinstance(unavailable_columns, list) or
        not all(isinstance(column, str) for column in unavailable_columns)):
        raise ConfigurationError("unavailable_internal_columns must be a list of strings.")
    invalid_unavailable = set(unavailable_columns) - STANDARD_COLUMNS
    if invalid_unavailable:
        raise ConfigurationError(f"Invalid unavailable internal columns: {sorted(invalid_unavailable)}")
    overlap = set(column_mapping.keys()) & set(unavailable_columns)
    if overlap:
        raise ConfigurationError(f"Columns cannot be both mapped and unavailable: {sorted(overlap)}")
    accounted_columns = set(column_mapping.keys()) | set(unavailable_columns)
    unaccounted_columns = STANDARD_COLUMNS - accounted_columns
    if unaccounted_columns:
        raise ConfigurationError(f"Internal columns not accounted for: {sorted(unaccounted_columns)}")
    unmapped_required_columns = set(required_source_columns) - set(column_mapping.values())
    if unmapped_required_columns:
        raise ConfigurationError("Required source columns must be included in column_mapping. "
                                  f"Unmapped columns: {sorted(unmapped_required_columns)}")
    if not isinstance(config["preserve_unmapped_columns"], bool):
        raise ConfigurationError("preserve_unmapped_columns must be True or False.")


def validate_source_columns(actual_columns: list[str], config: dict) -> None:
    missing_columns = set(config["required_source_columns"]) - set(actual_columns)
    if missing_columns:
        raise SchemaValidationError("Dataset schema validation failed. "
                                    f"Missing required columns: {sorted(missing_columns)}")


def save_mapping_config(config: dict, output_dir: str | Path = "configs/mappings",
                        overwrite: bool = False) -> Path:
    validate_mapping_config(config)
    dataset_id = config["dataset_id"]
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", dataset_id):
        raise ConfigurationError("dataset_id may contain only letters, numbers, underscores, and hyphens.")
    output_path = Path(output_dir)
    output_path.mkdir(parents=True, exist_ok=True)
    config_path = output_path / f"{dataset_id}.yaml"
    if config_path.exists() and not overwrite:
        raise FileExistsError(f"Mapping configuration already exists: {config_path}")
    with config_path.open("w", encoding="utf-8") as file:
        yaml.safe_dump(config, file, sort_keys=False, allow_unicode=True, default_flow_style=False)
    return config_path

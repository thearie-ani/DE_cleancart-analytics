# Task 3 — PySpark Transformation

## Input expected from Task 2

```text
data/raw/<run_id>/
  raw.parquet
  manifest.json
```

The manifest must contain `dataset_id` and `row_count`. The mapping file is loaded from `configs/mappings/<dataset_id>.yaml`.

## Output

```text
data/processed/<run_id>/
  kept.parquet
  separated.parquet
  rejected.parquet
  samples.json
```

`separated.parquet` contains both `SEPARATED_RETURN` and `SEPARATED_FEE`; use its `classification` field to distinguish them. Every raw row is assigned to exactly one output group.

## Run on Windows PowerShell

From the project root (the folder containing `pipeline` and `configs`):

```powershell
python -m pip install pyspark pyyaml
python -m pipeline.transform_spark --run-id YOUR_RUN_ID
```

Replace `YOUR_RUN_ID` with the actual run folder created by Task 2. The Task 2 ingestion step also needs a Parquet engine such as `pyarrow` for `DataFrame.to_parquet`.

## Main rules

- Preserve source data in Task 2; Task 3 applies the YAML mappings.
- Keep one copy of exact duplicate rows and send additional copies to `REJECTED`.
- Keep missing customer IDs as `GUEST`; replace missing descriptions with `UNKNOWN`.
- Classify cancellation invoices (invoice number starts with `C`) as `SEPARATED_RETURN`.
- Classify known fee rows as `SEPARATED_FEE` before applying the positive unit-price rule.
- Reject invalid core fields and ordinary sale rows with missing or non-positive unit price.
- Add revenue, calendar fields, `day_of_week`, and `is_return`.
- Flag large quantities with IQR and Z-score; do not automatically delete outliers.
- Check `raw_rows = kept_rows + separated_rows + rejected_rows`.

## Execution and validation results

The transformation was successfully executed against the real UCI Online Retail dataset using PySpark.

### Execution results

- Raw rows: 541,909
- Kept rows: 522,717
- Separated rows: 11,425
  - Separated returns: 9,251
  - Separated fees: 2,174
- Rejected rows: 7,767

### Validation

- Reconciliation passed: 522,717 + 11,425 + 7,767 = 541,909.
- Kept records were checked for missing invoice numbers, invoice dates, and invalid unit prices.
- Return and fee classifications were checked.
- Revenue and calendar fields were validated.
- IQR and Z-score outlier flags were checked for consistency.
- Outliers are flagged for review and are not automatically removed.

### Generated output files

- `kept.parquet`
- `separated.parquet`
- `rejected.parquet`
- `samples.json`

Run ID: `uci_online_retail_20261222T071534Z_ab25ff3d`

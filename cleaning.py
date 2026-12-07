"""Clean sensor readings with pandas. In a notebook, start with clean_readings(df_raw)."""

import argparse
from pathlib import Path

import pandas as pd


def clean_readings(df_raw):
    """Return two DataFrames: cleaned readings and original rows with rejection reasons."""
    df = df_raw.copy()

    # 1. Trim whitespace and give all missing-value markers the same meaning.
    for column in df.columns:
        values = df[column].astype("string").str.strip()
        is_missing = values.str.lower().isin(["", "nan", "n/a", "null"])
        df[column] = values.mask(is_missing)

    # 2. Convert timestamps and measurements. Invalid entries become missing.
    df["timestamp"] = pd.to_datetime(
        df["timestamp"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )
    numeric_columns = [
        "temperature", "pressure", "vibration", "humidity", "energy_consumption",
        "predicted_remaining_life", "downtime_risk", "anomaly_flag", "machine_status",
    ]
    for column in numeric_columns:
        numbers = pd.to_numeric(df[column], errors="coerce")
        df[column] = numbers.replace([float("inf"), float("-inf")], pd.NA)

    # 3. Standardize status codes, maintenance flags, and failure labels.
    allowed_codes = {"machine_status": [0, 1, 2], "anomaly_flag": [0, 1]}
    for column, codes in allowed_codes.items():
        is_valid = df[column].isin(codes)
        df[column] = df[column].where(is_valid).astype("Int64")

    maintenance_codes = {"true": 1, "yes": 1, "1": 1, "false": 0, "no": 0, "0": 0}
    maintenance = df["maintenance_required"].str.lower()
    df["maintenance_required"] = maintenance.map(maintenance_codes).astype("Int64")

    spelling_fixes = {"Vibration Isue": "Vibration Issue", "Overheatng": "Overheating"}
    df["failure_type"] = df["failure_type"].str.title().replace(spelling_fixes)

    # 4. Record every reason a row fails the pipeline's checks.
    required_columns = ["timestamp", "machine_id", "temperature", "pressure", "vibration", "machine_status"]
    reasons = pd.Series("", index=df.index, dtype="string")
    for column in required_columns:
        missing = df[column].isna()
        reasons.loc[missing] += f"missing or invalid {column}; "

    duplicate = df_raw.duplicated()
    reasons.loc[duplicate] += "exact duplicate; "

    # 5. Keep accepted readings in time order and rejected readings in their original form.
    accepted = reasons == ""
    df_clean = df.loc[accepted].sort_values("timestamp", kind="stable")
    df_rejected = df_raw.loc[~accepted].copy()
    # The CSV header is row 1, so the first reading is row 2.
    source_rows = pd.Series(range(2, len(df_raw) + 2), index=df_raw.index)
    df_rejected.insert(0, "source_row", source_rows.loc[~accepted])
    df_rejected["reason"] = reasons.loc[~accepted].str.rstrip("; ")
    return df_clean, df_rejected


def clean(source, output_dir):
    df_raw = pd.read_csv(source, dtype="string", keep_default_na=False)
    df_clean, df_rejected = clean_readings(df_raw)

    clean_path = output_dir / "sensor_data_clean.csv"
    rejected_path = output_dir / "sensor_data_rejected.csv"
    if source.resolve() in (clean_path.resolve(), rejected_path.resolve()):
        raise ValueError("Choose output files separate from the source CSV.")

    output_dir.mkdir(parents=True, exist_ok=True)
    df_clean.to_csv(clean_path, index=False)
    df_rejected.to_csv(rejected_path, index=False)
    print(f"Input: {len(df_raw):,} | Clean: {len(df_clean):,} | Rejected: {len(df_rejected):,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--output-dir", type=Path, default=Path("cleaned"))
    args = parser.parse_args()
    clean(args.source, args.output_dir)

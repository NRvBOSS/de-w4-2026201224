import json
import logging
from pathlib import Path

import pandas as pd

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    encoding="utf-8"
)

logger = logging.getLogger(__name__)


def transform(date):
    bronze_dir = Path("bronze") / date
    silver_dir = Path("silver") / f"date={date}"
    silver_dir.mkdir(parents=True, exist_ok=True)

    records = []

    for file_path in sorted(bronze_dir.glob("page_*.json")):
        with file_path.open("r", encoding="utf-8") as file:
            data = json.load(file)

        records.extend(data["items"])

    if not records:
        raise ValueError(f"No records found for {date}")

    df = pd.DataFrame(records)

    required_columns = ["sensor", "city", "ts", "temp_c", "pm25"]

    if not all(column in df.columns for column in required_columns):
        raise ValueError("Required columns are missing")

    df = df[required_columns].copy()

    df["ts"] = pd.to_datetime(df["ts"], errors="coerce")
    df["temp_c"] = pd.to_numeric(df["temp_c"], errors="coerce")
    df["pm25"] = pd.to_numeric(df["pm25"], errors="coerce")

    df = df.dropna(subset=required_columns)
    df = df.drop_duplicates(subset=["sensor", "ts"])

    output_file = silver_dir / "readings.parquet"
    df.to_parquet(output_file, index=False)

    logger.info(
        "Transform completed: date=%s records=%s output=%s",
        date,
        len(df),
        output_file
    )

    print(f"Silver records: {len(df)}")
    print(f"Parquet saved: {output_file}")
    print(df.dtypes)

    return df


if __name__ == "__main__":
    transform("2026-11-03")
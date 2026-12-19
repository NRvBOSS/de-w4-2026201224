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


def create_gold(date):
    silver_file = Path("silver") / f"date={date}" / "readings.parquet"

    if not silver_file.exists():
        raise FileNotFoundError(f"Silver file not found: {silver_file}")

    df = pd.read_parquet(silver_file)

    gold = (
        df.groupby(["sensor", "city"], as_index=False)
        .agg(
            avg_temp_c=("temp_c", "mean"),
            max_pm25=("pm25", "max"),
            pm25_exceedance_hours=("pm25", lambda values: (values > 35).sum())
        )
    )

    gold["day"] = date

    gold = gold[
        [
            "sensor",
            "city",
            "day",
            "avg_temp_c",
            "max_pm25",
            "pm25_exceedance_hours"
        ]
    ]

    output_dir = Path("gold") / f"date={date}"
    output_dir.mkdir(parents=True, exist_ok=True)

    output_file = output_dir / "daily_summary.parquet"
    gold.to_parquet(output_file, index=False)

    logger.info(
        "Gold aggregation completed: date=%s sensors=%s",
        date,
        len(gold)
    )

    print(gold.to_string(index=False))
    print(f"\nGold saved: {output_file}")

    return gold


if __name__ == "__main__":
    create_gold("2026-11-03")
import sqlite3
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


def load(date):
    gold_file = Path("gold") / f"date={date}" / "daily_summary.parquet"
    df = pd.read_parquet(gold_file)

    db_path = "gold/pipeline.db"
    Path("gold").mkdir(exist_ok=True)

    with sqlite3.connect(db_path) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS daily_metrics (
                sensor TEXT NOT NULL,
                city TEXT NOT NULL,
                day TEXT NOT NULL,
                avg_temp_c REAL,
                max_pm25 REAL,
                pm25_exceedance_hours INTEGER,
                PRIMARY KEY (sensor, day)
            )
        """)

        for _, row in df.iterrows():
            conn.execute("""
                INSERT INTO daily_metrics
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(sensor, day) DO UPDATE SET
                    city = excluded.city,
                    avg_temp_c = excluded.avg_temp_c,
                    max_pm25 = excluded.max_pm25,
                    pm25_exceedance_hours = excluded.pm25_exceedance_hours
            """, (
                row["sensor"],
                row["city"],
                row["day"],
                row["avg_temp_c"],
                row["max_pm25"],
                row["pm25_exceedance_hours"]
            ))

        count = conn.execute(
            "SELECT COUNT(*) FROM daily_metrics"
        ).fetchone()[0]

    logger.info("Load completed: date=%s rows=%s", date, count)
    print(f"Database rows: {count}")


if __name__ == "__main__":
    load("2026-11-03")
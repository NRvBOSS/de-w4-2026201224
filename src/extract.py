
import json
import logging
import os
import random
import time
from pathlib import Path

import requests

BASE_URL = os.getenv(
    "API_BASE_URL",
    "http://localhost:8000/v1/readings"
)
MAX_RETRIES = 5
PER_PAGE = 20

logging.basicConfig(
    filename="logs/pipeline.log",
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    encoding="utf-8"
)

logger = logging.getLogger(__name__)


def fetch_page(date, page):
    for attempt in range(MAX_RETRIES + 1):
        try:
            response = requests.get(
                BASE_URL,
                params={
                    "date": date,
                    "page": page,
                    "per_page": PER_PAGE
                },
                timeout=10
            )

            logger.info(
                "Request date=%s page=%s status=%s",
                date, page, response.status_code
            )

            if response.status_code == 200:
                return response.json()

            if response.status_code not in (429, 503):
                response.raise_for_status()

            if attempt == MAX_RETRIES:
                response.raise_for_status()

            retry_after = response.headers.get("Retry-After")

            if retry_after:
                delay = float(retry_after)
            else:
                delay = min(2 ** attempt, 30) + random.uniform(0, 1)

            logger.warning(
                "Retry attempt=%s page=%s delay=%.2f",
                attempt + 1, page, delay
            )

            time.sleep(delay)

        except requests.RequestException as error:
            if attempt == MAX_RETRIES:
                logger.exception("Request failed permanently")
                raise

            delay = min(2 ** attempt, 30) + random.uniform(0, 1)

            logger.warning(
                "Request error: %s | retry=%s | delay=%.2f",
                error, attempt + 1, delay
            )

            time.sleep(delay)


def extract(date):
    output_dir = Path("bronze") / date
    output_dir.mkdir(parents=True, exist_ok=True)

    page = 1
    total = 0

    while True:
        data = fetch_page(date, page)
        items = data["items"]

        if not items:
            logger.info("No more data. Extraction completed.")
            break

        output_file = output_dir / f"page_{page}.json"

        with output_file.open("w", encoding="utf-8") as file:
            json.dump(data, file, ensure_ascii=False, indent=2)

        total += len(items)

        logger.info(
            "Saved page=%s items=%s",
            page, len(items)
        )

        print(f"Page {page}: {len(items)} records saved")

        page += 1

    print(f"Extraction completed: {total} records")
    return total


if __name__ == "__main__":
    extract("2026-11-03")

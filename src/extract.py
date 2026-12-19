import json
import logging
import random
import sys
import time
from pathlib import Path

import requests

BASE = "http://localhost:8000/v1/readings"
PER_PAGE = 20
TIMEOUT = 10
MAX_RETRIES = 5
BASE_DELAY = 1.0
MAX_DELAY = 30.0
RETRY_STATUSES = (429, 503)

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "bronze"

log = logging.getLogger("pipeline")


def setup_logging():
    (ROOT / "logs").mkdir(exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(ROOT / "logs" / "pipeline.log", encoding="utf-8"),
            logging.StreamHandler(),
        ],
    )


def backoff(attempt: int, retry_after: float | None = None) -> float:
    """Eksponensial backoff + full jitter; Retry-After varsa ondan az gözləmir."""
    cap = min(MAX_DELAY, BASE_DELAY * 2 ** attempt)
    delay = random.uniform(0, cap)
    if retry_after is not None:
        delay = max(delay, retry_after)
    return delay


def fetch_page(day: str, page: int) -> dict:
    params = {"date": day, "page": page, "per_page": PER_PAGE}
    for attempt in range(MAX_RETRIES + 1):
        retry_after = None
        log.info("REQUEST date=%s page=%s attempt=%s", day, page, attempt + 1)
        try:
            r = requests.get(BASE, params=params, timeout=TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as e:
            reason = type(e).__name__
            log.warning("RESPONSE date=%s page=%s error=%s", day, page, reason)
        else:
            log.info("RESPONSE date=%s page=%s status=%s", day, page, r.status_code)
            if r.status_code == 200:
                return r.json()
            if r.status_code not in RETRY_STATUSES:
                r.raise_for_status()  # digər xətalar təkrarlanmır
            reason = str(r.status_code)
            if "Retry-After" in r.headers:
                retry_after = float(r.headers["Retry-After"])

        if attempt == MAX_RETRIES:
            raise RuntimeError(f"giving up date={day} page={page} reason={reason}")
        wait = backoff(attempt, retry_after)
        log.warning(
            "RETRY date=%s page=%s reason=%s attempt=%s wait=%.2f",
            day, page, reason, attempt + 1, wait,
        )
        time.sleep(wait)


def extract_day(day: str):
    """Generator: günün bütün səhifələrini oxuyur, bronze-a yazır, items qaytarır."""
    out_dir = BRONZE / day
    out_dir.mkdir(parents=True, exist_ok=True)
    page = 1
    while True:
        data = fetch_page(day, page)
        items = data["items"]
        if not items:
            break
        (out_dir / f"page_{page}.json").write_text(
            json.dumps(data, ensure_ascii=False), encoding="utf-8"
        )
        yield items
        if len(items) < PER_PAGE:
            break
        page += 1


if __name__ == "__main__":
    setup_logging()
    day = sys.argv[1] if len(sys.argv) > 1 else "2026-11-03"
    total = sum(len(items) for items in extract_day(day))
    log.info("DONE date=%s rows=%s", day, total)
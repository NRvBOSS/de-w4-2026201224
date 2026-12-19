# Design Decisions

## 1. Retry Strategy

**Decision:** Use a maximum of 5 retries with exponential backoff and random jitter.

- HTTP 429 and 503 responses are retried.
- The `Retry-After` header is respected when available.
- Other temporary request errors are handled through retry logic.

**Alternative considered:** Fixed retry intervals.

**Reason for rejection:** Fixed intervals can cause repeated requests at the same time and increase server load.

## 2. Idempotency

**Decision:** Use SQLite with a composite primary key `(sensor, day)` and `INSERT ... ON CONFLICT DO UPDATE`.

**Alternative considered:** Regular INSERT operations.

**Reason for rejection:** Regular INSERT operations can create duplicate records when the pipeline is executed repeatedly.

## 3. Data Storage

**Decision:** Use a Bronze, Silver, and Gold architecture.

- Bronze stores raw JSON responses.
- Silver stores structured Parquet data.
- Gold stores daily aggregated metrics.

**Alternative considered:** Processing all data directly in memory.

**Reason for rejection:** Separate layers make the pipeline easier to debug, inspect, and maintain.

## 4. Pagination

**Decision:** Request data using pages with `per_page=20` until an empty page is returned.

**Alternative considered:** Requesting all data in one request.

**Reason for rejection:** Pagination supports larger datasets and avoids depending on a single large API response.

## 5. Gold Aggregation

**Decision:** Aggregate readings by sensor and day.

Metrics:
- Average temperature
- Maximum PM2.5
- Number of readings where PM2.5 exceeds 35

This provides a daily summary of environmental conditions.

"""Plain HTTP call to the Chicago Taxi Trips endpoint, filtered with a single $where clause."""
import calendar
import logging
import os
import re

import requests

from taxi_pipeline.config import PERIOD_PATTERN

log = logging.getLogger(__name__)

API_URL = os.environ.get("TAXI_API_URL", "https://data.cityofchicago.org/resource/wrvz-psew.json")


def period_bounds(period: str) -> tuple[str, str]:
    """'2023-01' -> ('2023-01-01T00:00:00', '2023-01-31T23:59:59')."""
    if not re.match(PERIOD_PATTERN, period):
        raise ValueError(f"Invalid period '{period}', expected YYYY-MM")
    year, month = int(period[:4]), int(period[5:7])
    last_day = calendar.monthrange(year, month)[1]
    return f"{year}-{month:02d}-01T00:00:00", f"{year}-{month:02d}-{last_day:02d}T23:59:59"


def build_where(period: str) -> str:
    start, end = period_bounds(period)
    return f"trip_start_timestamp between '{start}' and '{end}'"


def fetch_trips(period: str, timeout: int = 300) -> list[dict]:
    """GET <API_URL>?$where=trip_start_timestamp between ... and return the JSON records."""
    response = requests.get(API_URL, params={"$where": build_where(period)}, timeout=timeout)
    response.raise_for_status()
    rows = response.json()
    log.info("Fetched %d rows for period %s", len(rows), period)
    return rows

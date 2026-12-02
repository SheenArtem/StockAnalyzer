"""Retry missing monthly revenue after the monthly job's scheduled publication window."""
import argparse
import logging
import math
import sys
from datetime import date
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tools import compute_revenue_scores_monthly as scores
from tools import vfvc_backfill_monthly_rev as revenue

logger = logging.getLogger(__name__)


def _period_covered(periods: pd.Series, stocks: pd.Series, target: pd.Period) -> bool:
    # Compare with recent full releases as well as the market-wide absolute floor.
    counts = stocks.groupby(periods).nunique()
    prior = counts.loc[(counts.index >= target - 12) & (counts.index < target)]
    reference = int(prior.max()) if not prior.empty else 0
    required = max(revenue.MIN_BULK_LATEST_STOCKS, math.ceil(reference * revenue.MIN_BULK_COVERAGE_RATIO))
    return int(counts.get(target, 0)) >= required


def _raw_months(raw_file: Path) -> tuple[pd.Series, pd.Series]:
    frame = pd.read_parquet(raw_file, columns=["stock_id", "revenue_year", "revenue_month"])
    months = pd.PeriodIndex.from_fields(year=frame["revenue_year"], month=frame["revenue_month"], freq="M")
    return pd.Series(months, index=frame.index), frame["stock_id"]


def _scores_current(target: pd.Period) -> bool:
    if not scores.OUT_PATH.exists():
        return False
    scored = pd.read_parquet(scores.OUT_PATH, columns=["stock_id", "date"])
    dates = pd.to_datetime(scored["date"])
    valid = dates.dt.day.eq(10)
    return _period_covered(dates.loc[valid].dt.to_period("M") - 1, scored.loc[valid, "stock_id"], target)


def ensure_current(as_of: date, dry_run: bool = False) -> int:
    # The monthly job runs at 00:30 on the 15th, after this midnight check.
    due = pd.Period(as_of, freq="M") - (1 if as_of.day > 15 else 2)
    raw_file = revenue.AGGREGATE_REVENUE_PATH
    if not raw_file.exists():
        logger.error("Revenue baseline is missing; restore or initialize the monthly history first")
        return 1
    periods, stocks = _raw_months(raw_file)
    raw_current = _period_covered(periods, stocks, due)
    score_current = _scores_current(due)
    if not raw_current and periods.max() > due:
        logger.error("Historical revenue gap in %s requires a dated official source", due)
        return 1
    if raw_current and score_current:
        logger.info("Monthly revenue and scores current through %s", due)
        return 0
    logger.warning("Monthly recovery due for %s (raw=%s scores=%s)", due, raw_current, score_current)
    if dry_run:
        return 1
    if not raw_current:
        if not revenue.run_bulk_update(target_period=due.year * 100 + due.month):
            return 1
        if not _period_covered(*_raw_months(raw_file), due):
            logger.error("Public latest release did not fill %s; a dated recovery is needed", due)
            return 1
    scores.main()
    if not _scores_current(due):
        logger.error("Rebuilt scores do not cover %s", due)
        return 1
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="check only (exit 1 if recovery is required)")
    args = parser.parse_args()
    raise SystemExit(ensure_current(date.today(), args.dry_run))

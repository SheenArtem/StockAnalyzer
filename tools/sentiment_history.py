"""Persist dated market observations and keep provenance of legacy capture-only rows."""
import os
from pathlib import Path

import pandas as pd
from filelock import FileLock


def save_observations(path: Path, rows: list[dict], *, revision_field: str | None = None) -> None:
    new = pd.DataFrame(rows)
    market_dates = pd.to_datetime(new["data_date"], errors="raise").dt.normalize()
    if market_dates.isna().any():
        raise ValueError("Each market observation needs a source date")
    new["date"] = market_dates
    new["data_date"] = market_dates.dt.strftime("%Y-%m-%d")
    new["captured_at"] = pd.Timestamp.now(tz="Asia/Taipei").tz_localize(None)
    path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(str(path) + ".lock", timeout=10):
        if path.exists():
            old = pd.read_parquet(path)
            if "captured_at" not in old:
                old["captured_at"] = pd.to_datetime(old["date"])
            if "data_date" not in old:
                old["data_date"] = None
            old["date"] = pd.to_datetime(old["data_date"], errors="coerce").dt.normalize()
            new = pd.concat([old, new], ignore_index=True)
        undated = new["date"].isna()
        known = new.loc[~undated].sort_values(["date", "captured_at"], kind="stable")
        if revision_field is None:
            known = known.drop_duplicates("date", keep="last")
        else:
            # A repeated fetch of an identical value preserves its first availability.
            # A genuine revision keeps both observations for point-in-time replay.
            previous = known.groupby("date")[revision_field].shift()
            known = known.loc[~known["date"].duplicated() | known[revision_field].ne(previous)]
        combined = pd.concat([new.loc[undated], known], ignore_index=True)
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        try:
            combined.to_parquet(tmp, index=False)
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)

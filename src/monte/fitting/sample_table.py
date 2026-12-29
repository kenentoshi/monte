from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from monte.signal_sampling.npy_output import load_npy_samples


def signal_sampling_timestamp(ts: Any) -> str:
    """Format a timestamp in the string form expected by the signal-sampling CLI."""
    try:
        import pandas as pd
    except ImportError:
        if isinstance(ts, str):
            parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        elif isinstance(ts, datetime):
            parsed = ts
        else:
            raise
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        else:
            parsed = parsed.astimezone(timezone.utc)
        return parsed.isoformat().replace("+00:00", " GMT")

    timestamp = pd.Timestamp(ts)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.isoformat().replace("+00:00", " GMT")


def short_family_label(name: str, family_key: str, instrument: str) -> str:
    """Convert a family key into the short sampling column label used in notebooks."""
    suffix = family_key.removesuffix(f"_{instrument}")
    return f"{name}_{suffix}"


def read_sample_table(output_path: str | Path):
    """Read a signal-sampling output, CSV or npy, keeping every digit it holds.

    pandas' default CSV parser is fast but inexact: it can drop digits, most
    visibly for values near zero such as returns. It also turns an integer column
    with blank cells into floats, which rounds integers above 2**53 such as
    ``Now`` timestamps; those columns come back as nullable ``Int64``.
    """
    import pandas as pd

    path = Path(output_path)
    if path.is_dir():
        return _read_npy_table(path)

    df = pd.read_csv(path, float_precision="round_trip")
    # The first unrepresentable integer on either side rounds back to ±2**53.
    rounded = [
        index
        for index, dtype in enumerate(df.dtypes)
        if dtype == "float64" and df.iloc[:, index].isna().any() and df.iloc[:, index].abs().max() >= 2**53
    ]
    if rounded:
        text = pd.read_csv(path, usecols=rounded, dtype=str)
        # By position: pandas renames repeated column names, differently here.
        for index, name in zip(rounded, text.columns, strict=True):
            cells = text[name].dropna()
            if cells.str.fullmatch(r"-?\d{1,19}").all() and cells.map(int).abs().max() < 2**63:
                integers = [pd.NA if pd.isna(cell) else int(cell) for cell in text[name]]
                df.isetitem(index, pd.array(integers, dtype="Int64"))
    return df


def _read_npy_table(path: Path):
    import numpy as np
    import pandas as pd

    samples = load_npy_samples(path)
    # pandas reserves explicit names before numbering duplicates, so p,p,p.1
    # becomes p,p.2,p.1.
    reserved = {name for name, _ in samples.schema}
    names = ["timestamp"]
    next_suffix = {"timestamp": 1}
    for name, _ in samples.schema:
        suffix = next_suffix.get(name, 0)
        while suffix and f"{name}.{suffix}" in reserved:
            suffix += 1
        names.append(f"{name}.{suffix}" if suffix else name)
        next_suffix[name] = suffix + 1

    columns = [samples.ts.astype("int64")]
    for (_, kind), array in zip(samples.schema, samples.arrays(), strict=True):
        if kind == "integer":
            mask = np.ma.getmaskarray(array)
            array = pd.arrays.IntegerArray(array.data.copy(), mask) if mask.any() else array.data
        elif kind == "text":
            array = np.where(array == None, np.nan, array)  # noqa: E711
        columns.append(array)
    if all(kind == "number" for _, kind in samples.schema):
        df = pd.DataFrame(samples.values, columns=names[1:])
        df.insert(0, "timestamp", columns[0])
        return df
    return pd.DataFrame(dict(zip(names, columns, strict=True)))


def read_labeled_sample_table(output_path: str | Path, column_labels: Mapping[str, str]):
    """Read a signal-sampling output with :func:`read_sample_table`, apply friendly labels, and coerce signal columns numeric."""
    import pandas as pd

    df = read_sample_table(output_path).rename(columns=column_labels)
    df.insert(1, "datetime_utc", pd.to_datetime(df["timestamp"], unit="ns", utc=True))
    for col in column_labels.values():
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    return df

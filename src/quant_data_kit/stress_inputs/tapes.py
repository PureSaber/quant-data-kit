"""Rebuild the observation tape. Read only contemporaneous fields from the previous experiment."""

import hashlib
import json

import numpy as np
import pandas as pd


def check(manifest, p, expected=None):
    sha = hashlib.sha256(p.read_bytes()).hexdigest()
    if expected:
        assert sha == expected, p
    manifest[str(p)] = sha


def crypto(asset, CRYPTO, MONTH, HASHES, manifest, new=False):
    begin, end = ("2026-09-01", "2026-10-01") if new else ("2024-01-01", "2026-01-01")
    idx = pd.date_range(begin, end, freq="h", inclusive="left")

    def read(kind):
        spot = kind == "spot"
        if new:
            files = [MONTH / f"{asset}USDT-{kind}-2026-09.zip"]
        else:
            p = "spot" if spot else "futures_um"
            files = sorted(CRYPTO.glob(f"{p}_monthly_klines_{asset}USDT_*.zip"))
            assert len(files) == 24
        parts = []
        for file in files:
            check(
                manifest,
                file,
                json.loads(file.with_suffix(".source.json").read_text())["sha256"]
                if new
                else HASHES[file.name],
            )
            d = pd.read_csv(
                file, header=None, skiprows=int(not spot), usecols=[0, 1, 2, 3, 4, 7, 10]
            )
            d.columns = ["at", "open", "high", "low", "close", "vol", "buy"]
            unit = "us" if d.at[0, "at"] > 1e15 else "ms"
            d.index = pd.to_datetime(d.pop("at"), unit=unit)
            parts.append(d)
        b = pd.concat(parts)
        assert b.index.equals(idx) and np.isfinite(b).all().all()
        assert (
            b.high.ge(b[["open", "close"]].max(axis=1)).all()
            and b.low.le(b[["open", "close"]].min(axis=1)).all()
        )
        assert (b.buy >= 0).all() and (b.buy <= b.vol).all()
        return b

    h = read("spot")
    perp = read("perp")
    assert (h.vol > 0).all()
    assert list(perp.index[perp.vol == 0]) == ([] if new else [pd.Timestamp("2024-10-28 20:00")])
    h["basis"] = perp.close / h.close - 1
    h["deriv"] = perp.vol
    h["dbuy"] = perp.buy
    return h


def collapse(h, interval):
    d = h.resample(interval).agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        vol=("vol", "sum"),
        buy=("buy", "sum"),
        deriv=("deriv", "sum"),
        dbuy=("dbuy", "sum"),
        basis=("basis", "last"),
    )
    assert (d.deriv > 0).all()
    d["flow"] = d.buy / d.vol - 0.5
    d["pflow"] = d.dbuy / d.deriv - 0.5
    d["rel_perp"] = np.log(d.deriv / d.vol)
    d["activity"] = np.log(d.vol / d.vol.rolling(20).median().shift())
    return d


def tapes(BASE, ROOT, DATA, CACHE, manifest):
    CRYPTO = ROOT / "quant-crypto-research/data"
    MONTH = DATA / "raw/crypto"
    HASHES = json.loads((BASE / "sources.json").read_text())
    ref = BASE / "panel.parquet"
    check(manifest, ref)
    panel = pd.read_parquet(
        ref,
        columns=[
            "market",
            "asset",
            "date",
            "close",
            "contract",
            "inventory",
            "activity",
            "location",
            "basis",
            "flow",
        ],
    )
    parts = []
    for p in sorted(CACHE.glob("20*.parquet")):
        check(manifest, p)
        parts.append(
            pd.read_parquet(p, columns=["date", "contract", "prev", "open", "high", "low", "close"])
        )
    book = pd.concat(parts).set_index(["date", "contract"], verify_integrity=True)
    hours = {a: crypto(a, CRYPTO, MONTH, HASHES, manifest) for a in ["BTC", "ETH"]}
    for (m, a), g in panel.groupby(["market", "asset"]):
        g = g.set_index("date").sort_index()
        d = g[["close"]].copy()
        h = None
        if m.startswith("crypto"):
            h = hours[a]
            d = collapse(h, "4h" if m == "crypto4h" else "1D")
            assert g.index.equals(d.index)
            for k in ["close", "flow", "basis", "activity"]:
                np.testing.assert_allclose(d[k], g[k], atol=1e-12, equal_nan=True)
        elif m == "commodity":
            b = book.reindex(pd.MultiIndex.from_arrays([g.index, g.contract]))
            b.index = g.index
            np.testing.assert_allclose(
                b.close / b.prev, g.close / g.close.shift(), atol=1e-12, equal_nan=True
            )
            for k in ["open", "high", "low"]:
                d[k] = b[k] * g.close / b.close
            for k in ["activity", "inventory", "contract"]:
                d[k] = g[k]
            assert (b.iloc[1:][["open", "high", "low"]] > 0).all().all()
        assert d.index.is_unique and d.close.gt(0).all()
        yield m, a, d, h
    for a in hours:
        h = crypto(a, CRYPTO, MONTH, HASHES, manifest, True)
        yield "sep4h", a, collapse(h, "4h"), h

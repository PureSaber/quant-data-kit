import hashlib
import json
from importlib.util import module_from_spec, spec_from_file_location

import numpy as np
import pandas as pd

from .shfe import load


def panels(out, ROOT, DATA, CACHE):
    spec = spec_from_file_location("crypto_archive", ROOT / "quant-crypto-research/archive.py")
    archive = module_from_spec(spec)
    spec.loader.exec_module(archive)
    source = ROOT / "quant-timing/data/public/indices.csv"
    artifacts = {
        str(p): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in [
            source,
            ROOT / "quant-crypto-research/archive.py",
            ROOT / "quant-regime/src/quant_regime/state_rules.py",
            *sorted((DATA / "raw/shfe").glob("*.zip")),
        ]
    }
    prices = pd.read_csv(source, index_col="date", parse_dates=True)
    for a in ["hs300", "csi500", "csi1000"]:
        yield "equity", a, pd.DataFrame({"close": prices[a]})
    df = load(DATA, CACHE)
    cal = pd.DatetimeIndex(sorted(df.date.unique()), name="date")
    good = df.query("volume>0 and oi>0 and close>0")
    leaders = good.sort_values(["oi", "volume", "contract"]).drop_duplicates(
        ["asset", "date"], keep="last"
    )
    eligible = (
        leaders.loc[leaders.date.dt.year.eq(2023)]
        .groupby("asset")
        .agg(days=("date", "size"), median=("volume", "median"))
    )
    eligible.to_csv(out / "screen.csv")
    book = good.set_index(["date", "contract"]).sort_index()
    for a in eligible.query("days>=90 and median>=1000").index:
        sel = leaders[leaders.asset.eq(a)].set_index("date").sort_index()
        t = cal[cal >= sel.index[0]]
        assert sel.index.equals(t), a

        def align(frame, dt, code):
            return frame.reindex(pd.MultiIndex.from_arrays([dt, code])).reset_index(drop=True)

        now = align(book, t[1:], sel.contract.iloc[:-1])
        prev = sel.iloc[:-1].reset_index(drop=True)
        assert now.close.notna().all() and now.volume.gt(0).all(), a
        assert np.allclose(now.prev, prev.close), a
        f = pd.DataFrame(index=t)
        f["close"] = np.r_[100.0, 100 * (now.close / prev.close).cumprod()]
        f["contract"] = sel.contract.shift(1)
        f["volume"] = good[good.asset.eq(a)].groupby("date").volume.sum()
        f["inventory"] = df[df.asset.eq(a)].groupby("date").oi.sum().pct_change()
        f["location"] = np.r_[np.nan, ((now.close - now.low) / (now.high - now.low)).fillna(0.5)]
        assert f.location.dropna().between(0, 1).all()
        yield "commodity", a, f
    for a in ["BTC", "ETH"]:
        blocks = []
        for y in [2024, 2025]:
            spot, perp, funding, okx, _, files = archive.load(
                ROOT / "quant-crypto-research/data", a, y
            )
            for key, v in files.items():
                artifacts[key] = v["sha256"]
            blocks.append(spot.assign(basis=perp.close / spot.close - 1, funding=funding, okx=okx))
        h = pd.concat(blocks)
        assert (
            h.close.notna().all()
            and h.index.is_unique
            and list(h.index[h.basis.isna()]) == [pd.Timestamp("2024-10-28 20:00", tz="UTC")]
        )
        for interval, label in [("1D", "crypto"), ("4h", "crypto4h")]:
            f = h.resample(interval).agg(
                close=("close", "last"),
                volume=("turnover", "sum"),
                buy=("buy", "sum"),
                basis=("basis", "last"),
                funding=("funding", "sum"),
            )
            f["funding"] = h.funding.ffill().resample(interval).last()
            assert np.allclose(
                h.basis.iloc[
                    (24 if interval == "1D" else 4) - 1 :: (24 if interval == "1D" else 4)
                ],
                f.basis,
            )
            f["flow"] = f.buy / f.volume - 0.5
            if interval == "1D":
                f["okx"] = h.okx.dropna()
                assert f.okx.notna().all()
            f.index = f.index.tz_localize(None)
            f.index.name = "date"
            yield label, a, f
    (out / "sources.json").write_text(json.dumps(artifacts, indent=2), encoding="utf8")

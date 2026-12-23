"""Exercise the stress research inputs with synthetic archives only."""

import hashlib
import json
import zipfile

import numpy as np
import pandas as pd
import pytest

from quant_data_kit.stress_inputs import shfe, tapes


def receipt(path):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    path.with_suffix(".source.json").write_text(json.dumps({"sha256": digest}))
    return digest


def test_annual_cache_and_reference(tmp_path, monkeypatch):
    raw, cache = tmp_path / "raw/shfe", tmp_path / "cache"
    raw.mkdir(parents=True)
    for year in range(2023, 2027):
        archive = raw / f"{year}.zip"
        with zipfile.ZipFile(archive, "w") as out:
            for name in ("note.txt", "ine.xls", "__temp.xlsx", "market.xlsx"):
                out.writestr(name, str(year))
        receipt(archive)

    def rows(content):
        year = int(content)
        yield ["合约", "日期", *[""] * 5, "收盘价", *[""] * 5, "持仓量"]
        for code in ("AU2601", "AU2602"):
            for i, day in enumerate(pd.date_range(str(year), periods=255)):
                yield [code if not i else "", day.strftime("%Y%m%d"), *["100"] * 12]

    monkeypatch.setattr(shfe, "read_rows", rows)
    files = shfe.extract(tmp_path, cache)
    assert len(files) == 4
    files[0].write_bytes(b"corruption")
    files[1].with_suffix(".sha256").unlink()
    shfe.extract(tmp_path, cache)
    ref = pd.read_parquet(files[0]).rename(columns={"oi": "open_interest"}).assign(bar_ok=True)
    assert len(ref) == 510 and set(ref.contract) == {"au2601", "au2602"}
    (tmp_path / "tables").mkdir()
    (tmp_path / "receipts").mkdir()
    table = tmp_path / "tables/shfe.parquet"
    ref.to_parquet(table)
    (tmp_path / "receipts/shfe.json").write_text(json.dumps({"sha256": receipt(table)}))
    assert len(shfe.load(tmp_path, cache)) == 2040
    table.write_bytes(b"changed")
    with pytest.raises(AssertionError):
        shfe.load(tmp_path, cache)
    (raw / "2023.zip").write_bytes(b"changed")
    with pytest.raises(AssertionError):
        shfe.extract(tmp_path, cache)


def test_hourly_inputs_and_corruption(tmp_path):
    for kind, scale in (("spot", 1_000_000), ("perp", 1_000)):
        stamp = pd.Timestamp("2026-09-01").value // scale
        step = pd.Timedelta(hours=1).value // scale
        path = tmp_path / f"XUSDT-{kind}-2026-09.zip"
        rows = [[stamp + i * step, 10, 12, 9, 11, 0, 0, 8, 0, 0, 6] for i in range(720)]
        pd.DataFrame(rows).to_csv(path, header=kind == "perp", index=False)
        receipt(path)
    manifest = {}
    hourly = tapes.crypto("X", tmp_path, tmp_path, {}, manifest, new=True)
    daily = tapes.collapse(hourly, "1D")
    assert len(manifest) == 2 and len(daily) == 30
    assert daily.vol.eq(192).all() and daily.flow.eq(0.25).all()
    assert daily.basis.eq(0).all() and daily.activity.iloc[20] == 0
    path.write_bytes(b"tampered")
    with pytest.raises(AssertionError):
        tapes.crypto("X", tmp_path, tmp_path, {}, {}, new=True)
    with pytest.raises(AssertionError):
        tapes.crypto("X", tmp_path, tmp_path, {}, {})


def test_market_tapes_preserve_prices_and_causal_rolls(tmp_path, monkeypatch):
    dates = pd.date_range("2025-01-01", periods=2)
    hours = pd.DataFrame(
        {
            "open": 10,
            "high": 12,
            "low": 9,
            "close": 11,
            "vol": 10,
            "buy": 6,
            "deriv": 12,
            "dbuy": 5,
            "basis": 0.01,
        },
        index=pd.date_range(dates[0], periods=48, freq="h", name="date"),
    )
    monkeypatch.setattr(tapes, "crypto", lambda *args: hours)
    (tmp_path / "sources.json").write_text("{}")
    prices = pd.DataFrame(
        {
            "date": dates,
            "contract": ["a", "b"],
            "prev": [np.nan, 50],
            "open": [10, 51],
            "high": [11, 56],
            "low": [9, 49],
            "close": [10, 55],
        }
    )
    prices.to_parquet(tmp_path / "2025.parquet")
    cash = pd.DataFrame(
        {
            "date": dates,
            "close": [100.0, 110.0],
            "market": "commodity",
            "asset": "x",
            "contract": ["a", "b"],
            "location": 0.5,
            "inventory": 1,
            "activity": 2,
        }
    )
    coin = tapes.collapse(hours, "1D").reset_index().assign(asset="BTC", market="crypto")
    pd.concat([cash, cash.assign(market="equity"), coin]).to_parquet(tmp_path / "panel.parquet")
    manifest = {}
    result = {
        (m, a): d for m, a, d, h in tapes.tapes(tmp_path, tmp_path, tmp_path, tmp_path, manifest)
    }
    assert set(result) == {
        ("commodity", "x"),
        ("equity", "x"),
        ("crypto", "BTC"),
        ("sep4h", "BTC"),
        ("sep4h", "ETH"),
    }
    assert result["commodity", "x"].open.tolist() == [100, 102]
    assert result["equity", "x"].close.tolist() == [100, 110]
    assert result["crypto", "BTC"].flow.iloc[0] == pytest.approx(0.1)
    assert len(result["sep4h", "ETH"]) == 12 and len(manifest) == 2

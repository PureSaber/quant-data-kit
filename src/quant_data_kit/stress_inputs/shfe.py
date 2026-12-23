"""Extract daily SHFE outright contracts from verified local annual workbooks."""

import hashlib
import io
import json
import re
import zipfile

import pandas as pd

names = [
    "contract",
    "date",
    "prev",
    "prevsettle",
    "open",
    "high",
    "low",
    "close",
    "settle",
    "ch1",
    "ch2",
    "volume",
    "amount",
    "oi",
]


def read_rows(raw):
    if raw.startswith(b"PK"):
        with zipfile.ZipFile(io.BytesIO(raw)) as w:
            import xml.etree.ElementTree as ET

            strings = [
                "".join(si.itertext()) for si in ET.fromstring(w.read("xl/sharedStrings.xml"))
            ]
            rows = w.read("xl/worksheets/sheet1.xml").decode().split("</row>")
            for row in rows:
                fields = [""] * 14
                for col, attr, val in re.findall(r'<c r="([A-N])\d+"([^>]*)><v>(.*?)</v>', row):
                    fields[ord(col) - 65] = strings[int(val)] if 't="s"' in attr else val
                yield fields
    else:
        import xlrd

        sheet = xlrd.open_workbook(file_contents=raw).sheet_by_index(0)
        for i in range(sheet.nrows):
            yield sheet.row_values(i)[:14]


def extract(DATA, CACHE):
    files = []
    CACHE.mkdir(exist_ok=True)
    for y in range(2023, 2027):
        p = DATA / "raw/shfe" / f"{y}.zip"
        sha = hashlib.sha256(p.read_bytes()).hexdigest()
        assert sha == json.loads(p.with_suffix(".source.json").read_text())["sha256"]
        file = CACHE / f"{y}-{sha[:10]}.parquet"
        files.append(file)
        if (
            file.exists()
            and file.with_suffix(".sha256").exists()
            and hashlib.sha256(file.read_bytes()).hexdigest()
            == file.with_suffix(".sha256").read_text()
        ):
            continue
        parts = []
        z = zipfile.ZipFile(p)
        for n in z.namelist():
            if not n.endswith((".xls", ".xlsx")) or "ine" in n.lower():
                continue
            if n.startswith("__"):
                continue
            raw = pd.DataFrame(read_rows(z.read(n)), columns=names)
            assert "收盘价" in set(raw.close.iloc[:6]) and "持仓量" in set(raw.oi.iloc[:6]), (
                n,
                raw.head(),
            )
            raw.contract = raw.contract.str.strip().replace("", None).ffill().str.lower()
            sub = raw[
                raw.contract.str.fullmatch(r"[a-z]{1,3}\d{4}", na=False)
                & raw.date.astype(str).str.fullmatch(r"\d{8}")
            ].copy()
            sub.date = pd.to_datetime(sub.date.astype(str), format="%Y%m%d")
            sub["asset"] = sub.contract.str[:-4]
            for col in names[2:]:
                sub[col] = pd.to_numeric(sub[col], errors="coerce")
            assert len(sub) > 500 and (sub.date.dt.year == y).all(), (n, sub.shape)
            parts.append(sub)
        df = pd.concat(parts, ignore_index=True)
        print(y, len(parts), len(df), df.date.nunique(), sorted(df.asset.unique()), flush=True)
        assert not df.duplicated(["contract", "date"]).any()
        df.to_parquet(file, index=False)
        file.with_suffix(".sha256").write_text(hashlib.sha256(file.read_bytes()).hexdigest())
    return files


def load(DATA, CACHE):
    files = extract(DATA, CACHE)
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    p = DATA / "tables/shfe.parquet"
    assert (
        hashlib.sha256(p.read_bytes()).hexdigest()
        == json.loads((DATA / "receipts/shfe.json").read_text())["sha256"]
    )
    ref = pd.read_parquet(p).query("bar_ok").set_index(["date", "contract"])
    x = df.set_index(["date", "contract"]).reindex(ref.index)
    for key in ["close", "open", "high", "low", "volume", "oi"]:
        src = "open_interest" if key == "oi" else key
        assert x[key].eq(ref[src]).all(), (key, x[key].ne(ref[src]).sum())
    print("SHFE verified rows", len(ref), flush=True)
    return df

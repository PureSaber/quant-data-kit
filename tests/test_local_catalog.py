import hashlib
import json

import pandas as pd
import pytest

from quant_data_kit.catalog import DataCatalog


def test_local_catalog_blocks_changed_sources(tmp_path):
    c = DataCatalog(tmp_path / "catalog.yml")
    p = tmp_path / "a.parquet"
    df = pd.DataFrame({"symbol": ["000666"], "date": ["2023-09-12"], "tradestatus": [0]})
    df.to_parquet(p, index=False)
    meta = tmp_path / "a.json"
    meta.write_text(
        json.dumps(
            {
                "schema": "qdk.local-parquet/v1",
                "dataset_id": "a",
                "source": "fixture",
                "limitations": "sample",
                "sha256": hashlib.sha256(p.read_bytes()).hexdigest(),
            }
        )
    )
    c.register("a", p, meta)
    pd.testing.assert_frame_equal(c.read_verified("a"), df)
    p.write_bytes(b"changed")
    with pytest.raises(ValueError, match="SHA-256"):
        c.read_verified("a")


def test_catalog_requires_bound_receipt(tmp_path):
    c = DataCatalog(tmp_path / "catalog.yml")
    with pytest.raises(KeyError):
        c.read_verified("unknown")
    p = tmp_path / "sample.parquet"
    pd.DataFrame({"price": [1]}).to_parquet(p)
    c.register("sample", p)
    with pytest.raises(ValueError, match="receipt required"):
        c.read_verified("sample")
    meta = tmp_path / "meta.json"
    valid = {
        "schema": "qdk.local-parquet/v1",
        "dataset_id": "sample",
        "source": "synthetic",
        "limitations": "demo",
    }
    for key in valid:
        meta.write_text(json.dumps({**valid, key: ""}))
        c.register("sample", p, meta)
        with pytest.raises(ValueError, match="invalid local source"):
            c.read_verified("sample")
    pd.DataFrame({"other": [1]}).to_parquet(p)
    meta.write_text(json.dumps({**valid, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}))
    with pytest.raises(ValueError, match="shape mismatch"):
        c.read_verified("sample")

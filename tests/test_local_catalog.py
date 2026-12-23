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

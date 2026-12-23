import io
import zipfile

import pytest

from quant_data_kit.stress_inputs.shfe import read_rows
from quant_data_kit.stress_inputs.tapes import check


def test_sparse_shfe_workbook_and_digest(tmp_path):
    f = io.BytesIO()
    with zipfile.ZipFile(f, "w") as z:
        z.writestr("xl/sharedStrings.xml", "<sst><si><t>au2612</t></si></sst>")
        z.writestr(
            "xl/worksheets/sheet1.xml",
            '<row><c r="A1" t="s"><v>0</v></c><c r="H1"><v>102</v></c></row>',
        )
    row = next(read_rows(f.getvalue()))
    assert row[0] == "au2612" and row[1] == "" and row[7] == "102"
    p = tmp_path / "raw.xlsx"
    p.write_bytes(f.getvalue())
    manifest = {}
    check(manifest, p)
    digest = manifest[str(p)]
    p.write_bytes(b"revision")
    with pytest.raises(AssertionError):
        check(manifest, p, digest)

from quant_data_kit.capture_v2.storage import _atomic_immutable_write


def test_short_unique_staging_basename(tmp_path, monkeypatch):
    from pathlib import Path

    original = Path.open
    seen = []

    def observe(path, *args, **kwargs):
        if path.suffix == ".tmp":
            seen.append(path.name)
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", observe)
    target = tmp_path / ("audit-000000000001-sha256-" + "a" * 64 + ".json")
    _atomic_immutable_write(target, b"evidence", root=tmp_path)
    assert seen and max(map(len, seen)) < 45
    assert target.read_bytes() == b"evidence"
    assert not list(tmp_path.glob("*.tmp"))

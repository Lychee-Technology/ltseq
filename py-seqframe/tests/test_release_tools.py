"""The release workflow's helpers in tools/ (#328).

``quickstart_smoke.py --requirement`` reads the README's Installation line,
which the workflow installs before it runs the Quickstart; the Quickstart
needs pandas, so the line must carry the ``pandas`` extra.
``pending_uploads.py`` lets a publish job resume after a partial upload and
refuses an index whose files differ from the tested ones.
"""

import hashlib
import importlib.util
import re
import shutil
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]


def _tool(name: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / "tools" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


quickstart_smoke = _tool("quickstart_smoke")
pending_uploads = _tool("pending_uploads")


def test_readme_installation_installs_what_the_quickstart_needs():
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    assert quickstart_smoke.install_requirement(readme) == "seqframe[pandas]"
    assert "to_pandas()" in quickstart_smoke.quickstart_code(readme)


def test_readme_python_blocks(tmp_path, monkeypatch):
    """Each example must run as copied, with only the advertised input."""
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")
    blocks = re.findall(r"^```python\n(.*?)^```", readme, re.M | re.S)
    quickstart = quickstart_smoke.quickstart_code(readme)
    assert quickstart in blocks
    for index, code in enumerate(blocks, 1):
        directory = tmp_path / str(index)
        directory.mkdir()
        shutil.copy(REPO_ROOT / "examples" / "stock.csv", directory)
        monkeypatch.chdir(directory)
        namespace = {}
        exec(compile(code, f"README.md (block {index})", "exec"), namespace)
        if code == quickstart:
            df = namespace["df"]
            assert list(df.columns) == quickstart_smoke.COLUMNS
            assert df.date.astype(str).tolist() == [
                "2026-01-02", "2026-01-04", "2026-01-06", "2026-01-08"
            ]
            assert df.price_change.tolist() == [2, 3, 2, 3]
            assert df.ma_5.tolist() == pytest.approx([101, 101.75, 103.4, 105.4])


@pytest.mark.parametrize(
    "block",
    ["pip install seqframe pandas", "pip install seqframe\npip install pandas", "uv add seqframe", "pip install numpy"],
)
def test_installation_must_be_one_seqframe_requirement(block):
    readme = f"## Quick Start\n\n### Installation\n```bash\n{block}\n```\n\n## Next\n"
    with pytest.raises(SystemExit):
        quickstart_smoke.install_requirement(readme)


def _dist(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    dist = tmp_path / "dist"
    dist.mkdir()
    for name in ("seqframe-0.3.0.tar.gz", "seqframe-0.3.0-cp313-cp313-manylinux_2_28_x86_64.whl"):
        (dist / name).write_bytes(name.encode())
    return dist, {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in dist.iterdir()}


def test_release_version_is_the_one_every_file_names():
    assert pending_uploads.release_version(["seqframe-0.3.0.tar.gz", "seqframe-0.3.0-cp314-cp314-macosx_12_0_arm64.whl"]) == "0.3.0"
    with pytest.raises(SystemExit):
        pending_uploads.release_version(["seqframe-0.3.0.tar.gz", "seqframe-0.3.1.tar.gz"])


def test_prune_uploads_only_what_the_index_lacks(tmp_path, monkeypatch):
    dist, digests = _dist(tmp_path)
    sdist = "seqframe-0.3.0.tar.gz"
    monkeypatch.setattr(pending_uploads, "index_digests", lambda index, version: {sdist: digests[sdist]})
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    pending_uploads.prune("https://test.pypi.org", dist, tmp_path / "upload")

    assert [p.name for p in (tmp_path / "upload").iterdir()] == ["seqframe-0.3.0-cp313-cp313-manylinux_2_28_x86_64.whl"]
    assert sorted(p.name for p in dist.iterdir()) == sorted(digests)
    assert output.read_text() == "pending=true\n"


def test_prune_with_everything_uploaded_uploads_nothing(tmp_path, monkeypatch):
    dist, digests = _dist(tmp_path)
    monkeypatch.setattr(pending_uploads, "index_digests", lambda index, version: dict(digests))
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    pending_uploads.prune("https://pypi.org", dist, tmp_path / "upload")

    assert list((tmp_path / "upload").iterdir()) == []
    assert output.read_text() == "pending=false\n"


@pytest.mark.parametrize(
    "remote",
    [
        {"seqframe-0.3.0.tar.gz": "0" * 64},
        {"seqframe-0.3.0-cp314-cp314-manylinux_2_28_x86_64.whl": "0" * 64},
    ],
    ids=["same-name-other-contents", "file-not-tested"],
)
def test_prune_refuses_an_index_that_differs(tmp_path, monkeypatch, remote):
    dist, _ = _dist(tmp_path)
    monkeypatch.setattr(pending_uploads, "index_digests", lambda index, version: remote)
    monkeypatch.delenv("GITHUB_OUTPUT", raising=False)
    with pytest.raises(SystemExit, match="differs from the tested artifacts"):
        pending_uploads.prune("https://pypi.org", dist, tmp_path / "upload")
    assert not (tmp_path / "upload").exists()


def test_verify_fails_until_the_index_holds_every_file(tmp_path, monkeypatch):
    dist, digests = _dist(tmp_path)
    views = iter([{}, dict(digests)])
    monkeypatch.setattr(pending_uploads, "index_digests", lambda index, version: next(views))
    monkeypatch.setattr(pending_uploads, "VERIFY_DELAY_SECONDS", 0)
    assert pending_uploads.verify("https://pypi.org", dist) == 0

    monkeypatch.setattr(pending_uploads, "index_digests", lambda index, version: {})
    monkeypatch.setattr(pending_uploads, "VERIFY_ATTEMPTS", 2)
    with pytest.raises(SystemExit, match="still lacks"):
        pending_uploads.verify("https://pypi.org", dist)

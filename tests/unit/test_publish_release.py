import io
import tarfile
from email.message import Message
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError
from zipfile import ZipFile

import pytest

from scripts.publish_release import main


@pytest.mark.parametrize("existing", ["ice_keeper_spark_3_x-0.0.3-py3-none-any.whl", "ice_keeper_spark_3_x-0.0.3.tar.gz"])
def test_existing_version_skips_upload(tmp_path: Path, existing: str) -> None:
    run_release(tmp_path, f'<a href="{existing}">release</a>'.encode(), expected_upload=False)


def test_missing_version_uploads(tmp_path: Path) -> None:
    run_release(tmp_path, b'<a href="ice_keeper_spark_3_x-0.0.2.tar.gz">old</a>', expected_upload=True)


def test_missing_project_uploads(tmp_path: Path) -> None:
    run_release(tmp_path, HTTPError("https://example.org", 404, "missing", Message(), None), expected_upload=True)


def test_index_failure_stops_upload(tmp_path: Path) -> None:
    with pytest.raises(HTTPError):
        run_release(tmp_path, HTTPError("https://example.org", 403, "forbidden", Message(), None), expected_upload=False)


def run_release(
    tmp_path: Path,
    response: bytes | HTTPError,
    *,
    expected_upload: bool,
    metadata_name: str = "ice-keeper-spark-3.x",
    source_name: str | None = None,
) -> None:
    dist = tmp_path / "dist"
    dist.mkdir()
    metadata = f"Metadata-Version: 2.4\nName: {metadata_name}\nVersion: 0.0.3\n".encode()
    with ZipFile(dist / "ice_keeper_spark_3_x-0.0.3-py3-none-any.whl", "w") as archive:
        archive.writestr("ice_keeper_spark_3_x-0.0.3.dist-info/METADATA", metadata)
    with tarfile.open(dist / "ice_keeper_spark_3_x-0.0.3.tar.gz", "w:gz") as source:
        entry = tarfile.TarInfo("ice_keeper_spark_3_x-0.0.3/PKG-INFO")
        source_metadata = (
            metadata if source_name is None else f"Metadata-Version: 2.4\nName: {source_name}\nVersion: 0.0.3\n".encode()
        )
        entry.size = len(source_metadata)
        source.addfile(entry, io.BytesIO(source_metadata))
    config = tmp_path / "pypirc"
    config.write_text("[test]\nusername = user\npassword = test\n")
    argv = [
        "publish",
        "--dist",
        str(dist),
        "--config-file",
        str(config),
        "--repository",
        "test",
        "--index-url",
        "https://example.org/simple",
    ]
    connection = MagicMock()
    connection.__enter__.return_value.read.return_value = response
    with (
        patch("sys.argv", argv),
        patch("scripts.publish_release.urlopen", return_value=connection) as request,
        patch("scripts.publish_release.subprocess.run") as upload,
    ):
        if isinstance(response, HTTPError):
            request.side_effect = response
        try:
            main()
        finally:
            assert upload.called == expected_upload
        if expected_upload:
            assert "--non-interactive" in upload.call_args.args[0]
            assert "--skip-existing" not in upload.call_args.args[0]


@pytest.mark.parametrize("name", ["ice-keeper-spark-3-x", "ice_keeper_spark_3_x", "ice-keeper"])
def test_inexact_metadata_name_stops_publication(tmp_path: Path, name: str) -> None:
    with pytest.raises(RuntimeError, match=r"metadata Name must be exactly ice-keeper-spark-3\.x"):
        run_release(tmp_path, b"", expected_upload=False, metadata_name=name)


def test_inexact_source_metadata_name_stops_publication(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match=r"metadata Name must be exactly ice-keeper-spark-3\.x"):
        run_release(tmp_path, b"", expected_upload=False, source_name="ice-keeper-spark-3-x")

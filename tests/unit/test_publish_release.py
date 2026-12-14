"""Checks for release immutability without contacting the package feed."""

import io
import tempfile
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import MagicMock, patch
from urllib.error import HTTPError

from scripts import publish_release


class PublishReleaseTests(unittest.TestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        (self.root / "ice_keeper_spark_4_x-0.0.3-py3-none-any.whl").touch()
        (self.root / "ice_keeper_spark_4_x-0.0.3.tar.gz").touch()
        config = self.root / "pypirc"
        config.write_text("[feed]\nrepository = https://example.com/repository/pypi\nusername = user\npassword = token\n")
        self.argv = ["publish_release.py", str(self.root), "--config-file", str(config), "--repository", "feed"]

    def run_publisher(self, response: bytes | HTTPError) -> MagicMock:
        with patch("sys.argv", self.argv), patch.object(publish_release, "subprocess") as process:
            if isinstance(response, HTTPError):
                with patch.object(publish_release, "urlopen", side_effect=response):
                    publish_release.main()
            else:
                with patch.object(publish_release, "urlopen", return_value=io.BytesIO(response)):
                    publish_release.main()
            return process

    def test_existing_version_skips_all_files(self) -> None:
        process = self.run_publisher(b'<a href="ice_keeper_spark_4_x-0.0.3.tar.gz#sha256=abc">existing</a>')
        process.run.assert_not_called()

    def test_new_version_uploads(self) -> None:
        process = self.run_publisher(b'<a href="ice_keeper_spark_4_x-0.0.2.tar.gz">older</a>')
        process.run.assert_called_once()
        assert "upload" in process.run.call_args.args[0]

    def test_missing_project_uploads(self) -> None:
        process = self.run_publisher(HTTPError("https://example.com", 404, "missing", Message(), None))
        process.run.assert_called_once()

    def test_feed_errors_stop_upload(self) -> None:
        with patch.object(publish_release.subprocess, "run") as upload:
            with self.assertRaises(HTTPError):  # noqa: PT027
                self.run_publisher(HTTPError("https://example.com", 403, "forbidden", Message(), None))
            upload.assert_not_called()


if __name__ == "__main__":
    unittest.main()

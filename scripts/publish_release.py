"""Publish a new release to a Nexus PyPI feed without replacing a version."""

import argparse
import base64
import configparser
import subprocess
import sys
from html.parser import HTMLParser
from http import HTTPStatus
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

from packaging.utils import canonicalize_name, parse_sdist_filename, parse_wheel_filename
from packaging.version import Version

PROJECT_NAME = "ice-keeper-spark-4.x"


class DistributionLinks(HTMLParser):
    """Collect distribution filenames from a PyPI simple index."""

    def __init__(self) -> None:
        super().__init__()
        self.filenames: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            for key, value in attrs:
                if key == "href" and value:
                    self.filenames.append(unquote(urlsplit(value).path.rsplit("/", 1)[-1]))


def distribution(filename: str) -> tuple[str, Version]:
    """Read the project name and version encoded in a distribution filename."""
    if filename.endswith(".whl"):
        name, version, _, _ = parse_wheel_filename(filename)
    else:
        name, version = parse_sdist_filename(filename)
    return canonicalize_name(name), version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact_dir", type=Path)
    parser.add_argument("--config-file", required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--index-url", help="Override the Nexus repository's /simple index URL")
    args = parser.parse_args()
    files = sorted(args.artifact_dir.glob("*.whl")) + sorted(args.artifact_dir.glob("*.tar.gz"))
    if not files:
        parser.error("No release distributions found")
    releases = {distribution(file.name) for file in files}
    if len(releases) != 1:
        parser.error("Expected distributions for exactly one project version")
    name, version = releases.pop()
    if name != canonicalize_name(PROJECT_NAME):
        parser.error("Expected the Spark 4 distribution")

    config = configparser.ConfigParser(interpolation=None)
    config.read(args.config_file)
    repository = config[args.repository]
    index_url = args.index_url or repository["repository"].rstrip("/") + "/simple"
    if urlsplit(index_url).scheme != "https":
        parser.error("The feed index must use HTTPS")
    request = Request(f"{index_url.rstrip('/')}/{name}/", headers={"Accept": "text/html"})  # noqa: S310
    username = repository.get("username", "")
    password = repository.get("password", "")
    if username or password:
        credentials = base64.b64encode(f"{username}:{password}".encode()).decode()
        request.add_header("Authorization", f"Basic {credentials}")
    try:
        with urlopen(request, timeout=60) as response:  # noqa: S310
            links = DistributionLinks()
            links.feed(response.read().decode("utf-8"))
        for filename in links.filenames:
            if filename.endswith((".whl", ".tar.gz", ".zip")) and distribution(filename) == (name, version):
                print(f"Skipping {PROJECT_NAME} {version}: this version already exists in the feed.")  # noqa: T201
                return
    except HTTPError as error:
        if error.code != HTTPStatus.NOT_FOUND:
            raise
    # The feed must disallow redeployment to also protect concurrent publishers.
    subprocess.run(  # noqa: S603
        [
            sys.executable,
            "-m",
            "twine",
            "upload",
            "--repository",
            args.repository,
            "--config-file",
            args.config_file,
            *(str(file) for file in files),
        ],
        check=True,
    )


if __name__ == "__main__":
    main()

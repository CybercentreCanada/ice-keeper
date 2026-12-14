"""Publish a release only when its version is absent from the package index."""

import argparse
import base64
import configparser
import logging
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


class Links(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.filenames: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            for key, value in attrs:
                if key == "href" and value:
                    self.filenames.append(unquote(urlsplit(value).path.rsplit("/", 1)[-1]))


def identity(filename: str) -> tuple[str, Version]:
    if filename.endswith(".whl"):
        name, version, _, _ = parse_wheel_filename(filename)
    else:
        name, version = parse_sdist_filename(filename)
    return canonicalize_name(name), version


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--config-file", required=True)
    parser.add_argument("--repository", required=True)
    parser.add_argument("--index-url", required=True)
    args = parser.parse_args()
    files = sorted(args.dist.glob("*.whl")) + sorted(args.dist.glob("*.tar.gz"))
    if not files:
        message = "No distributions found"
        raise RuntimeError(message)
    identities = {identity(path.name) for path in files}
    if len(identities) != 1:
        message = "Distributions must contain exactly one project/version"
        raise RuntimeError(message)
    name, version = identities.pop()
    if name != "ice-keeper-spark-3-x":
        message = "Only the Spark 3 distribution may be published"
        raise RuntimeError(message)
    config = configparser.ConfigParser(interpolation=None)
    config.read(args.config_file)
    credentials = config[args.repository]
    if urlsplit(args.index_url).scheme != "https":
        message = "The package index must use HTTPS"
        raise RuntimeError(message)
    request = Request(f"{args.index_url.rstrip('/')}/{name}/")  # noqa: S310 - HTTPS enforced above
    auth = f"{credentials['username']}:{credentials['password']}".encode()
    request.add_header("Authorization", "Basic " + base64.b64encode(auth).decode())
    try:
        with urlopen(request, timeout=60) as response:  # noqa: S310 - HTTPS enforced above
            body = response.read().decode()
    except HTTPError as error:
        if error.code != HTTPStatus.NOT_FOUND:
            raise
        body = ""
    links = Links()
    links.feed(body)
    for filename in links.filenames:
        try:
            existing = identity(filename)
        except ValueError:
            continue
        if existing == (name, version):
            logging.getLogger(__name__).warning("%s %s already exists; skipping the entire release.", name, version)
            return
    # Do not skip upload errors: a concurrent publication must fail safely.
    subprocess.run(  # noqa: S603 - fixed executable and argument list
        [
            sys.executable,
            "-m",
            "twine",
            "upload",
            "--non-interactive",
            "--repository",
            args.repository,
            "--config-file",
            args.config_file,
            *map(str, files),
        ],
        check=True,
    )


if __name__ == "__main__":
    main()

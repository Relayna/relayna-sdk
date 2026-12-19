"""Install Relayna's pinned native Spooltail SDK from GitHub Releases."""

from argparse import ArgumentParser
from hashlib import file_digest
from pathlib import Path
from subprocess import CalledProcessError, run
from sys import executable
from tempfile import TemporaryDirectory

_REPOSITORY = "Relayna/relayna-spooltail"
_WHEELS = {
    "0.0.8": "6cf781c04615d52bf583a9d2beb4f4f1ee4d6019a2a4b7faecc676ffffadf9ab",
    "0.1.0": "605fd138fb455254ba5d86f721cf7c86342c4ab85673087c4a806e9c46b7f0fa",
}


def main() -> None:
    parser = ArgumentParser(description="Install the official Spooltail SDK into this Relayna environment.")
    parser.add_argument("--version", choices=_WHEELS, default="0.0.8", help="Match the broker version (default 0.0.8)")
    version = parser.parse_args().version
    filename = f"relayna_spooltail-{version}-py3-none-any.whl"
    try:
        with TemporaryDirectory(prefix="relayna-spooltail-") as directory:
            run(
                [
                    "gh",
                    "release",
                    "download",
                    f"v{version}",
                    "--repo",
                    _REPOSITORY,
                    "--pattern",
                    filename,
                    "--dir",
                    directory,
                ],
                check=True,
            )
            wheel = Path(directory) / filename
            with wheel.open("rb") as contents:
                if file_digest(contents, "sha256").hexdigest() != _WHEELS[version]:
                    raise SystemExit(f"SHA-256 mismatch for {filename}")

            run(
                [
                    "uv",
                    "pip",
                    "install",
                    "--python",
                    executable,
                    "--reinstall-package",
                    "relayna-spooltail",
                    str(wheel),
                ],
                check=True,
            )
    except CalledProcessError as error:
        raise SystemExit(error.returncode) from None
    except FileNotFoundError as error:
        raise SystemExit(f"Required command or file is missing: {error.filename}") from None

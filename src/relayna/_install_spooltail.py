"""Install Relayna's pinned native Spooltail SDK from GitHub Releases."""

from argparse import ArgumentParser
from hashlib import file_digest
from pathlib import Path
from shutil import copyfile
from subprocess import CalledProcessError, run
from sys import executable
from tempfile import TemporaryDirectory

_REPOSITORY = "Relayna/relayna-spooltail"
_WHEELS = {
    "0.0.8": "6cf781c04615d52bf583a9d2beb4f4f1ee4d6019a2a4b7faecc676ffffadf9ab",
    "0.1.0": "605fd138fb455254ba5d86f721cf7c86342c4ab85673087c4a806e9c46b7f0fa",
}


def _verified(wheel: Path, version: str) -> bool:
    with wheel.open("rb") as contents:
        return file_digest(contents, "sha256").hexdigest() == _WHEELS[version]


def _prepare_wheel(wheel: Path, version: str, cache_dir: Path | None) -> None:
    # Verify a private copy so a concurrent cache replacement cannot change
    # what uv installs after verification.
    if cache_dir is not None:
        try:
            copyfile(cache_dir / wheel.name, wheel)
        except FileNotFoundError:
            pass
        else:
            if _verified(wheel, version):
                return
            wheel.unlink()

    run(
        [
            "gh",
            "release",
            "download",
            f"v{version}",
            "--repo",
            _REPOSITORY,
            "--pattern",
            wheel.name,
            "--dir",
            str(wheel.parent),
        ],
        check=True,
    )
    if not _verified(wheel, version):
        raise SystemExit(f"SHA-256 mismatch for {wheel.name}")

    if cache_dir is not None:
        cache_dir.mkdir(parents=True, exist_ok=True)
        with TemporaryDirectory(dir=cache_dir) as staging:
            staged = Path(staging) / wheel.name
            copyfile(wheel, staged)
            staged.replace(cache_dir / wheel.name)


def main() -> None:
    parser = ArgumentParser(description="Install the official Spooltail SDK into this Relayna environment.")
    parser.add_argument("--version", choices=_WHEELS, default="0.0.8", help="Match the broker version (default 0.0.8)")
    parser.add_argument("--cache-dir", type=Path, help="Reuse verified Spooltail wheels in this directory")
    args = parser.parse_args()
    try:
        with TemporaryDirectory(prefix="relayna-spooltail-") as directory:
            wheel = Path(directory) / f"relayna_spooltail-{args.version}-py3-none-any.whl"
            _prepare_wheel(wheel, args.version, args.cache_dir)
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

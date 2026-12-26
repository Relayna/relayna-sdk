import sys
from hashlib import sha256
from pathlib import Path
from subprocess import CalledProcessError
from unittest.mock import Mock

import pytest

from relayna import _install_spooltail as _install


@pytest.mark.parametrize("version", ["0.0.8", "0.1.0"])
@pytest.mark.parametrize("expected_wheel", [True, False])
def test_installer_checks_the_release_wheel_before_installing(monkeypatch, expected_wheel, version) -> None:
    content = b"release wheel" if expected_wheel else b"unexpected wheel"
    args = [] if version == "0.0.8" else ["--version", version]
    monkeypatch.setattr(sys, "argv", ["relayna-install-spooltail", *args])
    filename = f"relayna_spooltail-{version}-py3-none-any.whl"
    monkeypatch.setitem(_install._WHEELS, version, sha256(b"release wheel").hexdigest())

    def run_command(command, *, check):
        assert check
        if command[0] == "gh":
            assert command[:-1] == [
                "gh",
                "release",
                "download",
                f"v{version}",
                "--repo",
                "Relayna/relayna-spooltail",
                "--pattern",
                filename,
                "--dir",
            ]
            (Path(command[-1]) / filename).write_bytes(content)
        else:
            assert command[:5] == ["uv", "pip", "install", "--python", sys.executable]
            assert Path(command[-1]).read_bytes() == content

    run = Mock(side_effect=run_command)
    monkeypatch.setattr(_install, "run", run)
    if expected_wheel:
        _install.main()
        assert run.call_count == 2
    else:
        with pytest.raises(SystemExit, match="SHA-256 mismatch"):
            _install.main()
        assert run.call_count == 1
    assert not Path(run.call_args_list[0].args[0][-1]).exists()


def test_installer_propagates_download_failure(monkeypatch) -> None:
    monkeypatch.setattr(sys, "argv", ["relayna-install-spooltail"])
    run = Mock(side_effect=CalledProcessError(4, "gh"))
    monkeypatch.setattr(_install, "run", run)

    with pytest.raises(SystemExit) as error:
        _install.main()

    assert error.value.code == 4
    run.assert_called_once()


def test_installer_reuses_only_verified_wheels(monkeypatch, tmp_path: Path) -> None:
    cache = tmp_path / "cache"
    versions = {"0.0.8": b"default", "0.1.0": b"jobs"}
    downloads = []
    installed = []

    def run_command(command, *, check):
        assert check
        if command[0] == "gh":
            version = command[3].removeprefix("v")
            downloads.append(version)
            (Path(command[-1]) / command[-3]).write_bytes(versions[version])
        else:
            wheel = Path(command[-1])
            assert wheel.parent != cache
            installed.append(wheel.read_bytes())

    monkeypatch.setattr(_install, "run", run_command)
    for version, content in versions.items():
        monkeypatch.setitem(_install._WHEELS, version, sha256(content).hexdigest())
        monkeypatch.setattr(sys, "argv", ["relayna-install-spooltail", "--cache-dir", str(cache), "--version", version])
        _install.main()
        _install.main()
        assert installed[-2:] == [content, content]

    assert downloads == ["0.0.8", "0.1.0"]
    wheel = cache / "relayna_spooltail-0.1.0-py3-none-any.whl"
    wheel.write_bytes(b"corrupt")
    _install.main()
    assert downloads == ["0.0.8", "0.1.0", "0.1.0"]
    assert installed[-1] == wheel.read_bytes() == versions["0.1.0"]


def test_legacy_installer_entry_point() -> None:
    from relayna.spooltail._install import main

    assert main is _install.main

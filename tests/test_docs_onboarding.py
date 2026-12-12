"""Check the first-task paths as rendered by MkDocs, without a browser or live brokers."""

import json
import re
import subprocess
import sys
from html import unescape
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def site(tmp_path_factory: pytest.TempPathFactory) -> Path:
    target = tmp_path_factory.mktemp("docs")
    subprocess.run(
        [sys.executable, "-m", "mkdocs", "build", "--strict", "--site-dir", str(target)],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
    )
    return target


def article(page: str) -> str:
    # Exclude the global navigation so its links cannot hide a broken page body.
    return page.partition("<article")[2].partition("</article>")[0]


def test_overview_offers_both_guides_before_expanding_comparison(site: Path) -> None:
    page = (site / "index.html").read_text()
    choices, details, rest = article(page).partition("<details")
    assert details
    assert 'href="quickstart-rabbitmq/"' in choices
    assert 'href="quickstart-spooltail/"' in choices
    comparison = rest.partition("</details>")[0]
    assert re.search(r"<summary>[^<]+</summary>", comparison)
    assert "RabbitMQ" in comparison and "Spooltail" in comparison
    assert 'href="getting-started/"' in rest
    assert 'href="spooltail/"' in rest


@pytest.mark.parametrize(
    ("backend", "reference"),
    [("rabbitmq", "getting-started/#worker-setup"), ("spooltail", "spooltail/#run-a-worker-and-submit-tasks")],
)
def test_quickstart_shows_a_command_and_completed_result(site: Path, backend: str, reference: str) -> None:
    body = article((site / f"quickstart-{backend}" / "index.html").read_text())
    assert 'href="../releases/#install-a-release"' in body
    assert 'id="install-a-release"' in article((site / "releases" / "index.html").read_text())
    assert f'href="../{reference}"' in body
    page, anchor = reference.split("/#")
    assert f'id="{anchor}"' in article((site / page / "index.html").read_text())
    command = f"uv run --no-sync python examples/quickstart_{backend}.py"
    assert command in body
    if backend == "spooltail":
        assert body.index("relayna-install-spooltail") < body.index(command)
    result = re.search(r'<code class="language-json">(.+?)</code>', body, re.DOTALL)
    assert result is not None
    sample = json.loads(unescape(result.group(1)))
    assert sample["task_id"]
    assert sample["status"] == "completed"
    assert sample["result"] == {"doubled": 42}

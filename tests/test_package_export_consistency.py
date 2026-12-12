from __future__ import annotations

import ast
import importlib
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "src" / "relayna"


def _iter_package_inits() -> list[Path]:
    return sorted(ROOT.glob("*/__init__.py"))


def test_package_all_names_exist_and_are_unique() -> None:
    for init_path in _iter_package_inits():
        package_name = f"relayna.{init_path.parent.name}"
        package = importlib.import_module(package_name)
        exported = getattr(package, "__all__", None)
        if exported is None:
            continue
        assert len(exported) == len(set(exported)), f"{package_name}.__all__ contains duplicates"
        for name in exported:
            assert hasattr(package, name), f"{package_name}.__all__ exports missing name {name!r}"


def test_spooltail_worker_keeps_web_and_rabbitmq_out_of_fresh_process() -> None:
    script = """
import sys

import relayna.spooltail as spooltail
from relayna.spooltail import SpooltailTaskConsumer, SpooltailTaskContext, wait_for_spooltail_task
from relayna.spooltail.worker import SpooltailTaskConsumer as Worker

assert SpooltailTaskConsumer is Worker
assert SpooltailTaskContext and wait_for_spooltail_task
assert not {'fastapi', 'starlette', 'aio_pika', 'aiormq', 'relayna.api', 'relayna.consumer',
            'relayna.rabbitmq', 'relayna_spooltail', 'grpc', 'websockets'} & sys.modules.keys()
assert set(spooltail.__all__) <= set(dir(spooltail))
from relayna.spooltail import create_spooltail_status_router, request_spooltail_cancellation
from relayna.spooltail.fastapi import create_spooltail_status_router as router
from relayna.spooltail._cancellation import request_spooltail_cancellation as cancel
assert create_spooltail_status_router is router
assert request_spooltail_cancellation is cancel
assert spooltail.create_spooltail_status_router is router
"""
    subprocess.run([sys.executable, "-c", script], check=True, timeout=10)


def test_retry_enabled_spooltail_worker_keeps_web_and_rabbitmq_out_of_fresh_process() -> None:
    script = """
import sys

import relayna.consumer as consumer
from relayna.consumer import RetryPolicy
from relayna.contracts import TaskEnvelope
from relayna.spooltail import SpooltailTaskConsumer, SpooltailTaskContext, spooltail_task_event

async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
    pass

policy = RetryPolicy(max_retries=2, delay_ms=1000)
worker = SpooltailTaskConsumer(client=object(), handler=handle, retry_policy=policy)
assert set(consumer.__all__) <= set(dir(consumer))
unexpected = {'fastapi', 'starlette', 'aio_pika', 'aiormq', 'relayna.rabbitmq',
              'relayna.consumer.task_consumer', 'relayna.consumer.workflow_consumer'} & sys.modules.keys()
assert not unexpected, unexpected

assert consumer.context.RetryPolicy is RetryPolicy
from relayna.consumer import TaskConsumer
from relayna.consumer.task_consumer import TaskConsumer as RabbitWorker
assert TaskConsumer is RabbitWorker
assert consumer.TaskConsumer is RabbitWorker
"""
    subprocess.run([sys.executable, "-c", script], check=True, timeout=10)


def test_consumer_lazy_exports_and_retry_policy_aliases() -> None:
    import relayna.consumer as consumer
    from relayna.consumer.context import RetryPolicy as ContextPolicy
    from relayna.consumer.task_consumer import RetryPolicy as TaskPolicy

    assert consumer.RetryPolicy is ContextPolicy is TaskPolicy
    assert set(consumer.__all__) <= set(dir(consumer))
    assert not hasattr(consumer, "unknown_export")


def test_spooltail_lazy_export_discovery() -> None:
    spooltail = importlib.import_module("relayna.spooltail")
    assert set(spooltail.__all__) <= set(dir(spooltail))
    assert not hasattr(spooltail, "unknown_export")


def test_init_reexports_match_module_all_when_present() -> None:
    for init_path in _iter_package_inits():
        package_dir = init_path.parent
        package_name = package_dir.name
        tree = ast.parse(init_path.read_text())
        # Lazy exports declare their imports inside TYPE_CHECKING blocks.
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom):
                continue
            if node.level != 1 or node.module is None:
                continue
            module_path = package_dir / f"{node.module}.py"
            if not module_path.exists():
                continue

            module = importlib.import_module(f"relayna.{package_name}.{node.module}")
            module_all = getattr(module, "__all__", None)
            if module_all is None:
                continue

            for alias in node.names:
                if alias.name == "*":
                    continue
                assert alias.name in module_all, (
                    f"relayna.{package_name} re-exports {alias.name!r} from {node.module!r}, "
                    f"but relayna.{package_name}.{node.module}.__all__ does not include it"
                )

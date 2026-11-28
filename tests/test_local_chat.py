"""Local chat under the engine's own supervisor, end to end, when ``GRAPEVINE_TEST_GARDEND`` and
``GRAPEVINE_TEST_TUWUNEL`` name an engine (r8g or newer: the
grapevine grant) and a Tuwunel binary.

It runs ``scripts/local_chat_run.py``: the ``matrix`` and ``grapevine`` services turned on the way
a person would, the owner's Matrix client finding the space and room, a mention answered in its
thread by the Agent's own user (the Operation's answer is a stand-in), the message as testimony
through the engine's door, a crash of each service restarted by the engine, and nothing left
running once the engine stops.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import tempfile
from pathlib import Path

import pytest

ENGINE = os.environ.get("GRAPEVINE_TEST_GARDEND", "")
TUWUNEL = os.environ.get("GRAPEVINE_TEST_TUWUNEL", "")
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "local_chat_run.py"

pytestmark = pytest.mark.skipif(
    not (ENGINE and Path(ENGINE).is_file() and TUWUNEL and Path(TUWUNEL).is_file()),
    reason="set GRAPEVINE_TEST_GARDEND and GRAPEVINE_TEST_TUWUNEL to run local chat end to end",
)


def load_script():
    spec = importlib.util.spec_from_file_location("local_chat_run", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_local_chat_under_the_engine_supervisor():
    script = load_script()
    # A short folder: the Grapevine socket lives in the home, and a Unix socket path is short.
    workdir = Path(tempfile.mkdtemp(prefix="gv-chat-", dir="/tmp"))
    lines: list[str] = []
    try:
        seen = script.run(Path(ENGINE), Path(TUWUNEL), workdir, say=lines.append)
    finally:
        print("\n".join(lines))
        shutil.rmtree(workdir, ignore_errors=True)
    assert seen["without_consent"]["state"] == "stopped"
    assert "--grant grapevine --graph grapevine" in seen["without_consent"]["said"]
    assert seen["grant"] == {"grant": "grapevine", "graphs": ["grapevine"]}
    assert "services/grapevine.env" not in seen["on_disk"], "no minted token in the home"
    agent = "@_grapevine_sophia:sophia.localhost"
    assert seen["reply"]["sender"] == agent
    relation = seen["reply"]["content"]["m.relates_to"]
    assert relation["rel_type"] == "m.thread" and relation["event_id"] == seen["asked"]
    assert seen["reply"]["content"]["body"] == script_standin_text()
    assert seen["testimony_rows"] >= 1
    assert "operation route answered" in (seen["engine_operation_answer"] or "")
    for victim in ("matrix", "grapevine"):
        after = seen[f"after_{victim}_crash"]
        assert after["new_pid"] != after["old_pid"] and after["restarts"] >= 1
    assert seen["engine_exit"] == 0
    assert seen["left_running"] == [] and seen["left_by_path"] == []
    assert "services/matrix/owner.json" in seen["on_disk"]


def script_standin_text() -> str:
    spec = importlib.util.spec_from_file_location(
        "operation_standin", SCRIPT.parent / "operation_standin.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.STANDIN_TEXT

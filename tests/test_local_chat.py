"""Local chat under the engine's own supervisor, end to end, when ``GRAPEVINE_TEST_GARDEND`` and
``GRAPEVINE_TEST_TUWUNEL`` name an engine (r8i or newer: the grapevine grant, Operation
publishing and `after`) and a Tuwunel binary; with ``GRAPEVINE_TEST_COMPUTE`` (a release archive's
``services/choreograph``) the Agent's reply is the published workflow's, through the engine's
real operation route.

Each runs ``scripts/local_chat_run.py``: the services turned on the way a person would, the
owner's set-up (``grapevine local-setup``), the owner's Matrix client finding the space and room,
a mention answered in its thread by the Agent's own user, the message as testimony through the
engine's door, a crash of each service restarted by the engine, and nothing left running once
the engine stops.
"""

from __future__ import annotations

import importlib.util
import os
import shutil
import tempfile
from pathlib import Path

import pytest

from grapevine.local_setup import REPLY_PREFIX

ENGINE = os.environ.get("GRAPEVINE_TEST_GARDEND", "")
TUWUNEL = os.environ.get("GRAPEVINE_TEST_TUWUNEL", "")
COMPUTE = os.environ.get("GRAPEVINE_TEST_COMPUTE", "")
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"

binaries = pytest.mark.skipif(
    not (ENGINE and Path(ENGINE).is_file() and TUWUNEL and Path(TUWUNEL).is_file()),
    reason="set GRAPEVINE_TEST_GARDEND and GRAPEVINE_TEST_TUWUNEL to run local chat end to end",
)
compute = pytest.mark.skipif(
    not (COMPUTE and (Path(COMPUTE) / "service.json").is_file()),
    reason="set GRAPEVINE_TEST_COMPUTE to a release archive's services/choreograph",
)


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SCRIPT = load("local_chat_run")


def run(**options):
    script = SCRIPT
    # A short folder: the Grapevine socket lives in the home, and a Unix socket path is short.
    workdir = Path(tempfile.mkdtemp(prefix="gv-chat-", dir="/tmp"))
    lines: list[str] = []
    try:
        return script.run(Path(ENGINE), Path(TUWUNEL), workdir, say=lines.append, **options)
    finally:
        print("\n".join(lines))
        shutil.rmtree(workdir, ignore_errors=True)


def check_common(seen, victims):
    agent = "@_grapevine_sophia:sophia.localhost"
    assert seen["reply"]["sender"] == agent
    relation = seen["reply"]["content"]["m.relates_to"]
    assert relation["rel_type"] == "m.thread" and relation["event_id"] == seen["asked"]
    assert seen["testimony_rows"] >= 1
    assert seen["setup_again"]["ingest"]["rdfInsert"] == 0, "the owner's set-up converges"
    assert seen["setup_again"]["ingest"]["rdfDelete"] == 0
    for victim in victims:
        after = seen[f"after_{victim}_crash"]
        assert after["new_pid"] != after["old_pid"] and after["restarts"] >= 1
    assert "grapevine starts after matrix, which is not healthy yet" in (
        seen["before_matrix"] or ""
    )
    assert seen["engine_exit"] == 0
    assert seen["left_running"] == [] and seen["left_by_path"] == []


@binaries
@compute
def test_local_chat_with_compute_answers_through_the_operation_on_the_grant():
    """The documented path: Grapevine holds only the owner-consented grapevine grant."""
    try:
        seen = run(compute=Path(COMPUTE))
    except SCRIPT.RunError as error:
        if error.refused and "workflow_role_insufficient" in error.refused:
            pytest.xfail(
                "engine: a grapevine-grant caller is minted the graph role viewer, and Compute "
                "lets a viewer start only workspace-chat-v1 (403 workflow_role_insufficient)"
            )
        raise
    check_common(seen, ("matrix", "grapevine", "choreograph"))
    assert seen["reply"]["content"]["body"].startswith(REPLY_PREFIX)
    assert seen["grant"] == {"grant": "grapevine", "graphs": ["grapevine"]}


@binaries
@compute
def test_local_chat_with_compute_answers_through_the_operation_on_a_test_override_token():
    """The same, with GRAPEVINE_ENGINE_TOKEN (a minted session-all token for the one graph, the
    documented test override) in place of the grant: the whole loop with the real Compute."""
    seen = run(compute=Path(COMPUTE), engine_token_override=True)
    check_common(seen, ("matrix", "grapevine", "choreograph"))
    assert seen["reply"]["content"]["body"].startswith(REPLY_PREFIX)
    assert seen["reply"]["content"]["body"].endswith(
        f"({seen['asked']}) and it is recorded in your graph."
    )
    assert seen["engine_operation_answer"] is None, "no stand-in answered"
    during = seen["during_compute_restart"]
    assert during["reply"].startswith(REPLY_PREFIX)
    assert "Sophia Compute is not ready" in (during["grapevine_said"] or "")


@binaries
def test_local_chat_with_a_standin_operation_where_no_compute_is_available():
    """Without Compute the engine's route answers 503 and the stand-in answers the turn."""
    seen = run()
    check_common(seen, ("matrix", "grapevine"))
    assert seen["without_consent"]["state"] == "stopped"
    assert "--grant grapevine --graph grapevine" in seen["without_consent"]["said"]
    assert seen["grant"] == {"grant": "grapevine", "graphs": ["grapevine"]}
    assert "services/grapevine.env" not in seen["on_disk"], "no minted token in the home"
    assert seen["reply"]["content"]["body"] == load("operation_standin").STANDIN_TEXT
    assert "operation route answered 503" in (seen["engine_operation_answer"] or "")

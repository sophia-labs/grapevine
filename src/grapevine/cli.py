from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from pathlib import Path

from jsonschema import Draft202012Validator

from .canonical import canonical_json
from .config import Config, keep_owner_only, local_consent_given
from .ledger import EventLedger
from .projector import AgentBinding, project
from .service import run_service


def parser() -> argparse.ArgumentParser:
    command = argparse.ArgumentParser(prog="grapevine")
    subcommands = command.add_subparsers(dest="command", required=True)
    subcommands.add_parser("serve", help="run the long-lived headless Zulip edge")
    subcommands.add_parser(
        "matrix-serve", help="run the local Matrix homeserver as the engine's matrix service"
    )
    subcommands.add_parser(
        "local-setup",
        help="the owner's set-up of a local Grapevine graph (graph, the respond Operation)",
        add_help=False,
    )
    projection = subcommands.add_parser("project", help="project a local ledger to JSON")
    projection.add_argument("--ledger", type=Path, required=True)
    projection.add_argument("--agent-bindings", type=Path)
    verify = subcommands.add_parser("verify-contracts", help="check JSON schemas and fixtures")
    verify.add_argument("--root", type=Path, default=Path.cwd())
    return command


def main() -> None:

    if sys.argv[1:2] == ["local-setup"]:
        from .local_setup import main as local_setup_main

        raise SystemExit(local_setup_main(sys.argv[2:]))
    args = parser().parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    if args.command == "serve":
        import os

        env = dict(os.environ)
        if env.get("GRAPEVINE_MODE") == "local":
            keep_owner_only(env)
            if not local_consent_given(env):
                raise SystemExit(0)
        if env.get("GRAPEVINE_MODE") == "local" and env.get("GRAPEVINE_BACKEND") == "matrix":
            from .matrix_service import wait_for_matrix

            if not asyncio.run(wait_for_matrix(env)):
                raise SystemExit("the matrix service did not come up; is it enabled?")
        asyncio.run(run_service(Config.from_env()))
    elif args.command == "matrix-serve":
        import os

        from .matrix_service import NeedsTheOwner, serve

        keep_owner_only(dict(os.environ))
        try:
            raise SystemExit(asyncio.run(serve(dict(os.environ))))
        except NeedsTheOwner as problem:
            # One plain line, and a clean exit: the engine restarts a crash, never a clean exit,
            # and this needs the owner, not a retry. (The engine has no "needs the owner" state.)
            print(f"matrix: {problem}", file=sys.stderr, flush=True)
            raise SystemExit(0) from None
    elif args.command == "project":
        bindings: tuple[AgentBinding, ...] = ()
        if args.agent_bindings:
            values = json.loads(args.agent_bindings.read_text(encoding="utf-8"))
            bindings = tuple(AgentBinding.parse(value) for value in values)
        ledger = EventLedger(args.ledger)
        try:
            packet = project(ledger.events(), agent_bindings=bindings)
        finally:
            ledger.close()
        print(canonical_json(packet.as_dict()).decode("utf-8"))
    elif args.command == "verify-contracts":
        _verify_contracts(args.root)


def _verify_contracts(root: Path) -> None:
    contract_root = root / "contracts" / "v1"
    source = json.loads((contract_root / "source-event.schema.json").read_text())
    projection = json.loads((contract_root / "projection.schema.json").read_text())
    agent_reply = json.loads((contract_root / "agent-reply.schema.json").read_text())
    Draft202012Validator.check_schema(source)
    Draft202012Validator.check_schema(projection)
    Draft202012Validator.check_schema(agent_reply)
    print("Grapevine v1 schemas are valid")


if __name__ == "__main__":
    main()

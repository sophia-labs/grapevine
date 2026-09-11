"""Retain actual synthetic DB/WAL -> capture -> reader -> native consumer evidence."""
from __future__ import annotations

import argparse
import contextlib
import io
import json
import subprocess
from contextlib import closing
from pathlib import Path

from conversation_fixture import scope
from test_conversation_capture import database, legacy_files

from grapevine.canonical import canonical_json, sha256_bytes
from grapevine.conversation_readers.capture import _write
from grapevine.conversation_readers.cli import main as capture_cli


def emit(output: Path, native: Path | None = None, native_sha256: str | None = None):
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    binding = scope()
    _write(output / "binding.json", binding.raw)

    def invoke(arguments):
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            status = capture_cli(list(map(str, arguments)))
        if status != 0:
            raise AssertionError(printed.getvalue())

    source = output / "synthetic-source.db"
    with closing(database(source)):
        # This writer is quiescent during these raw fixture copies. They are
        # separate from the online backup claim and contain synthetic data only.
        for suffix in ("", "-wal", "-shm"):
            _write(output / ("retained-original.db" + suffix),
                   source.with_name(source.name + suffix).read_bytes())
        invoke(["sqlite-snapshot", "--source", source,
                "--source-locator", "synthetic/source.db", "--output", output / "capture"])
    source.chmod(0o600)
    captured = json.loads((output / "capture/receipt.json").read_bytes())
    common = ["--binding", output / "binding.json",
              "--binding-locator", "synthetic/binding.json"]
    invoke(["sqlite-export", "--snapshot", output / "capture/snapshot.sqlite3",
            "--snapshot-sha256", captured["snapshot"]["sha256"], *common,
            "--artifact-locator", "synthetic/captured-sqlite.json", "--output", output / "sqlite"])
    selection = legacy_files(output / "synthetic-json")
    _write(output / "selection.json", selection)
    invoke(["legacy-json", "--source-root", output / "synthetic-json",
            "--selection", output / "selection.json", *common,
            "--artifact-locator", "synthetic/captured-json.json", "--output", output / "json"])
    invoke(["compare", "--left", output / "sqlite/archive.json", "--right",
            output / "json/archive.json", "--output", output / "overlap"])

    native_results = []
    if native:
        if sha256_bytes(native.read_bytes()) != native_sha256:
            raise AssertionError("native-binary-pin")
        for kind in ("sqlite", "json"):
            # Independent synthetic authority constants and actual capture inputs,
            # not a context copied from the output archive's declarations.
            proof = {"artifactSha256": sha256_bytes(binding.raw),
                     "artifactLocator": "synthetic/binding.json",
                     "recordSha256": sha256_bytes(binding.raw), "recordLocator": "binding"}
            context = {
                "owner": "user:alice", "graph": "synthetic-conversations",
                "namespace": "opencode", "instance": "fixture-cloud1-A",
                "audienceEvidence": proof, "artifactDigests": [sha256_bytes(binding.raw),
                    sha256_bytes((output / kind / "export.json").read_bytes())],
                "readers": ["user:alice"], "authorRefs": [],
                "parentSource": {"namespace": "opencode", "instance": "fixture-cloud1-A",
                                 "identityBasis": "native-id", "nativeId": "parent-41"},
            }
            context_path = output / kind / "native-context.json"
            _write(context_path, canonical_json(context))
            result = subprocess.run([str(native), str(output / kind / "archive.json"),
                                     str(context_path)], capture_output=True, timeout=15)
            response = json.loads(result.stdout)
            native_results.append({"kind": kind, "status": result.returncode,
                                   "response": response, "childCollected": True})
            if (result.returncode != 0 or not response["accepted"] or response["persisted"]
                    or response["runtimeStarted"] or response["messages"] != 2
                    or response["parts"] != 4):
                raise AssertionError("actual-captured-reader-native-refused")
        if sha256_bytes(native.read_bytes()) != native_sha256:
            raise AssertionError("native-binary-changed")
    files = {}
    for path in sorted(output.rglob("*")):
        if path.is_file():
            path.chmod(0o600)
            raw = path.read_bytes()
            files[path.relative_to(output).as_posix()] = {"sha256": sha256_bytes(raw),
                                                        "bytes": len(raw)}
    receipt = {"schema": "conversation-capture-synthetic-fixture.v1", "complete": True,
               "privateCorpusRead": False, "networkCalls": 0, "nativeImports": 0,
               "files": files, "nativeBinarySha256": native_sha256,
               "nativeResults": native_results}
    proof = _write(output / "receipt.json", canonical_json(receipt) + b"\n")
    print(json.dumps({"directory": str(output), "receipt": proof,
                      "nativeChecks": len(native_results), "privateCorpusRead": False}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--native", type=Path)
    parser.add_argument("--native-sha256")
    args = parser.parse_args()
    emit(args.output, args.native, args.native_sha256)

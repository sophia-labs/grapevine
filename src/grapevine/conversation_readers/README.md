# Conversation source readers — first local slice

The pure byte-input reader functions emit the Garden-owned
`sophia.conversation-archive.v1` contract. They do not access a database, filesystem,
network, provider, graph, or agent runtime. The existing Grapevine/Zulip fold is
unchanged. The September 8 correspondence candidate is a separate, unmerged
worktree; this branch does not claim to include it.

`read_sqlite_export` accepts `opencode.sqlite-export.v1`; `read_legacy_json_export`
accepts `opencode.json-export.v1`. Both take `raw: bytes`, an opaque relative
`artifact_locator`, and an independently supplied `ScopeBinding`. The envelope is:

```json
{"schema":"opencode.sqlite-export.v1","instance":"source-instance",
 "recordOrder":"retained-export-order","records":[
  {"table":"session","locator":"session/42.json","recordJson":"{\"id\":\"42\"}"}
 ]}
```

JSON exports use `kind` instead of `table`. Kinds are `session`, `message`, `part`,
`message-deletion`, and `custody`. Exactly one selected conversation is admitted;
all message and part joins must agree with it. Legacy messages can have nested
parts or separate part records, never both. SQLite message/part rows contain their
original JSON `data` string and explicit row IDs. Record order is the retained
export order, not inferred historical chronology. The separate capture module
below produces bounded private inputs; it does not turn a reader library into a
deployed service or assert live-corpus completeness.

Every `SourceRef.recordSha256` hashes the exact UTF-8 `recordJson` bytes from the
export; `artifactSha256` hashes the exact full export bytes. Nested-part refs point
to the original containing message bytes. These are not hashes of the normalized
part, nor claims about SQLite page bytes. Exact original exports and any original
database/file custody must be retained separately; the reader never overwrites
them. A `custody` record is referenced without projecting its content.

Stable IDs use source namespace + instance + entity kind + identity basis +
source key under the shared hash recipe. Message/part keys include their containing
conversation/message. Legacy parts without IDs use explicit containing JSON
positions; this does not assert cross-edit semantic identity after reordering.
An edit has stable source IDs but different revision refs/output digest. Both
versions can be retained; this reader performs no upsert or Garden annotation edit.

Only explicit owner-only binding is supported. Mapping bytes have schema
`sophia.conversation-source-binding.v1` and exact `source`, `ownerPrincipal`,
`graphId`, and `audience` fields. A binding is testimony, not authentication: the
native consumer must independently admit it and verify the current reader. Source
auth headers, roles, model names, titles and tool graph mentions establish neither
an owner nor an Emporium Agent. All authorRefs remain null in this slice.

Known text/reasoning becomes exact text/plain. One native tool record becomes one
inert source-neutral tool-activity record; unobserved output/error is null, never
an invented result. Source extras remain in extensions or exact source refs.
Attachments are references with `availability: not-captured`, never fetched bytes.
Unknown parts remain opaque source JSON. Missing times remain null. No foreign
format is flattened into executable Choreograph events.

Known credential containers and recognized bearer/key/credential-URL values are
excluded with explicit source-locator redactions. This is a deterministic
structural policy, not a general detector for secrets pasted into natural language;
bulk private publication requires its own source/account/audience review. Raw auth
belongs solely in restricted source custody, never runtime configuration.

`message-deletion` requires a source row with `entity: message`, exact `id` and
`sessionID`, `evidenceKind: explicit-source-message-delete`, and an observed integer
`deletedAt`. It suppresses projected body parts, retaining original body refs and
deletion evidence. This sidecar is an explicit capture adapter contract, not a
claim that current OpenCode SQLite has a deletion table. Absence, source access
loss and unavailable bodies never imply deletion: the latter two currently hold.
Whole-conversation deletion and old flat-RDF lineage also remain explicit holds.
Completeness is always unknown for this selected-export slice.

Synthetic qualification from this worktree:

```sh
PYTHONPATH=src:tests CONVERSATION_ARCHIVE_SCHEMA=/path/to/Garden/sophia-conversation-archive.schema.json uv run --offline --frozen --project /path/to/grapevine pytest -q tests/test_conversation_readers.py
PYTHONPATH=src:tests uv run --offline --frozen --project /path/to/grapevine python tests/conversation_fixture.py --output /fresh/fixture-directory
```

The emitted SQLite, legacy JSON and edited SQLite archives are the real readers'
outputs and are consumed by the native contract validator. No private corpus or
production state is used in these fixtures.

## Bounded second producer: Grapevine/Zulip

`read_grapevine_snapshot` consumes the exact JSONL produced from existing
Grapevine `SourceEvent` objects. Its `recordSha256` covers each exact normalized
event line **including the line ending**, not a raw Zulip HTTP response. Those
layers are separately retained in the synthetic fixture. A separate selection
artifact binds realm, configured conversation ID, owner principal, mapped Zulip
participant and exact ordered message IDs. Neither a mutable topic nor display
label is an identity. This is still testimony subject to native authorization.

The first adapter supports only unedited upserts in a private-to-self source
snapshot. Shared recipients, edits, delete events and access loss explicitly hold;
there is no network synchronization, send or mirror loop. Unknown source fields
remain in the source event. HTML/Markdown source content retains its declared MIME
as inert unknown content until a common formatted-text rendering contract is
qualified; it is not mislabeled as text/plain. Exact plain text uses `kind: text`.
Current native acceptance does not certify an HTML renderer. Run the synthetic
fixture emitter with `--zulip` to exercise the actual existing source normalizer
through this reader, with realm-collision and changed-observation variants.

## Private capture/operator slice

The packaged `grapevine-conversation` command (also
`python -m grapevine.conversation_readers.cli`) has only four finite modes:
`sqlite-snapshot`, `sqlite-export`, `legacy-json`, and `compare`. It has **no**
network, service, upload, native import, Agent synthesis or execution mode.
Outputs require a fresh directory (0700, files0600); failures retain owned partial
capture and typed failure evidence rather than overwrite/retry. Source code and
synthetic qualification are not an installed cloud-1 collector or live service.

`sqlite-snapshot` opens the explicitly supplied DB read-only, establishes a read
transaction and uses SQLite's online backup API, including committed WAL state.
A separate WAL writer's later commit is invisible to the pinned snapshot; an
uncommitted write is excluded. The new destination alone is converted to a
standalone journal mode and checked. Backup size, progress time and SQLite VM work
are bounded. See the primary [backup](https://sqlite.org/backup.html) and
[snapshot isolation](https://sqlite.org/isolation.html) contracts. Tests exercise
both a concurrent committed writer and an uncommitted writer, not just a copied
standalone DB. Source DB/WAL bytes are unchanged in the quiescent fixture; SQLite
shared-memory read-lock/index bookkeeping may occur, so zero filesystem metadata
writes are not claimed. The read transaction can delay WAL checkpoint truncation.

The resulting DB is a **derived consistent capture**, not an original DB/WAL file
copy, whole-volume backup or live writer/cutover fence. It retains unknown tables,
BLOB values and auth columns in restricted custody. It does not prove that files
already omitted from a supplied copy existed in that copy. No source is deleted,
checkpointed, migrated or used to start OpenCode. No current private DB has been
captured by this increment.

`sqlite-export` checks that captured DB's exact hash, then exports the selected
legacy `session`/`message`/`part` rows with explicit owner-only binding. It checks
selected row sizes before materializing them in Python. Row JSON is labelled
`derived-sql-values-json-v1`; original `data` TEXT values survive exactly. Export
order is table order then binary source-ID order, **not** claimed chronology.
The full database remains custody for unprojected columns/tables. The currently
observed deployed schema includes `session_message` and `session_share`; either
table holds this narrow exporter until its membership/sharing semantics are
qualified. An empty table name is not silently ignored as proof of privacy.

`legacy-json` takes an exact source-qualified selection of source-relative paths
and record kinds. It handles the observed `storage/{session,message,part}` and
older project-nested layout without running the old storage migrations. Every
selected first-read byte is retained separately and rehashed against a second
read before acceptance. Symlinks, escaping/duplicate paths, source drift and
owner/session mismatch refuse. Matching observations are not a writer fence,
global directory census or proof that unselected history/attachments never existed.

Raw DB, file and row-export custody can contain authentication. They must **not**
be exposed as ordinary archive attachments or copied to runtime configuration.
The sanitized archive only carries opaque SourceRefs; possession of a reference
does not authorize retrieval. The eventual native account API must independently
admit owner/audience/custody evidence, not trust archive claims or serve raw auth.

`compare` reports overlaps only for exact source realm/conversation/owner/graph.
It distinguishes equal visible projection from equal custody and changed
observations, preserving both inputs. A missing record is never a deletion;
title similarity never joins identity; no winner, merged conversation or Agent
is synthesized. Old flat-RDF lineage remains an explicit unsupported adapter.

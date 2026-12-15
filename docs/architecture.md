# adam architecture

Status: approved design; implementation is incremental.

`adam` provides host-neutral durable memory infrastructure with full Pi and Claude Code adapters. In Pi it runs alongside memory producers such as `pi-observational-memory`; it does not execute or import their runtime. Claude Code contributes lossless transcript streams and native file evidence through non-blocking lifecycle hooks and a durable reconciliation worker, while retrieval remains an explicit read-only MCP operation. The ingestion boundary is defined in [`claude-transcript-contract.md`](claude-transcript-contract.md).

## Authority and boundaries

Pi session JSONL and hook-located Claude transcript streams are authoritative for their respective host sources. Producer-owned native memory logs are a separate authority for external memories. The existing [`memory-protocol-contract.md`](memory-protocol-contract.md) defines one supported input format, not a requirement imposed on producers. adam reads these persisted logs but never modifies or overwrites an existing source file. Neo4j is an eventually consistent replica and a rebuildable derived index.

```text
Pi
├── session JSONL (authoritative)
├── pi-observational-memory
│   └── appends typed memory entries
└── adam
    ├── lossless session replica
    ├── memory-source adapters
    ├── repository/file projection
    └── explicit query surfaces
```

Persisted logs are the integration boundary. Pi producers embed native custom entries in authoritative session JSONL; a standalone Claude producer owns its own memory JSONL, listing and recall. **Adam must never rely on a memory producer knowing Adam exists.** Adam owns discovery, structural adaptation and reconciliation; producers need no Adam format/path, identity, inbox, export step, or worker command. This applies beyond avoiding imports. The native Claude memory reader/discovery adapter remains planned; existing protocol-v1 spool runtime is unchanged.

### Memory producers own

- deciding what should become memory;
- recording, consolidating, and dropping memory;
- compaction behavior;
- their persisted custom-entry schemas;
- deep recall by producer-specific memory ID.

### adam owns

- complete session, entry-tree, current-leaf, and fork-lineage replication;
- user and identity ownership plus canonical repository/file identity, worktree context, and revision provenance;
- deterministic file-tool evidence;
- discovery and read-only adapters that interpret producer-owned persisted memory formats;
- reconciliation scheduling, including any background polling/watch mechanism needed to observe late producer writes;
- Neo4j persistence and reconstruction reads;
- import, resume, status, and explicit file-context retrieval.

## Internal layers

```text
host-neutral core
  ├── identity, source/producer-scoped graph migrations, and Neo4j configuration
  ├── session replica and knowledge projection
  └── file-memory query and bounded tool adapter
       ├── Pi extension boundary
       │    ├── lifecycle, commands, and session scanner
       │    └── adam_file_context
       └── Claude Code plugin boundary
            ├── stdio MCP adam_file_context
            ├── bounded lifecycle hook enqueue
            └── serialized retrying reconciliation worker
```

The session replica and derived knowledge projection are separate failure domains. A projection or adapter failure must never invalidate a successfully mirrored session. Before either runs, transactionally atomic graph-native migrations first source-scope existing Pi session and entry identities, then producer-scope observation and reflection identities. Remote-only graph state is migrated in place rather than rebuilt from local files, and version markers advance only after their complete transactions succeed.

## ClojureScript boundary

Application behavior is implemented in ClojureScript and compiled ahead of time to ESM JavaScript. `extension.js`, `processor.js`, `mcp.js`, `hook.js`, and `worker.js` are minimal host boundaries. The five committed artifacts under `dist/` let Pi and Claude Code run without Java or a ClojureScript compiler.

Pi, MCP, and Node objects remain JavaScript values at their boundaries. Lifecycle handlers and tools return native promises for asynchronous work. Storage and domain logic expose narrow ClojureScript protocols rather than depend directly on a host API.

## Eventual consistency

Pi extensions run handlers in registration order, but adam must not depend on ordering relative to separately installed memory producers. A scan can occur before another extension appends memory entries for the same turn.

adam therefore:

- reconciles a persisted active session at startup;
- reconciles after persisted turns and relevant session mutations;
- resumes from idempotent checkpoints;
- catches entries missed by an earlier event on the next reconciliation;
- offers explicit historical import/rebuild;
- never promises visibility after every individual JSONL append.

### Non-blocking Pi reconciliation

Normal Pi hooks capture the session path, cwd and explicit selected leaf, enqueue catch-up and return `undefined` immediately. One process-local queue serializes work, coalescing unread automatic requests for the same file without crossing explicit-command barriers. Asynchronous, backpressured reads send complete raw record batches and byte ranges to one lazy processing thread. Its data-only calculation produces replica batches and an aggregate projection from explicit source, repository and retained-memory inputs; filesystem/Git/Neo4j access and writes remain in the coordinator. The thread inherits neither credentials/environment nor CLI/preload arguments. It starts only when needed, not at extension registration.

The initial implementation validates a full source snapshot, reusing it for replication and indexing. It does not claim incremental disk reads or a persistent cross-job processing cache. Record delivery waits for each acknowledgement, so pending raw batches cannot accumulate; only unread catch-up requests coalesce. Blank lines, large records, checkpoints, prefix integrity and concurrent-change checks remain supported. A single large physical record must still fit memory.

The writer advances durable checkpoints only after committed batches. Before replacing derived state, it locks the owning session and verifies the expected source hash/offset/leaf plus retained producer record counts/ordinals. Raw producer writes and retained repair share that session lock; a stale snapshot rolls back instead of deleting newer memory or saved derivation dependencies.

Ordinary hooks wake the existing detached durable-notification consumer when those spools have work; they do not run Claude scanners on Pi's event loop. Explicit repair/import remains awaitable. Session replacement/reload cancels queued automatic work immediately; active derivations finish cancellation/status cleanup before replica closure unless the cleanup deadline expires. Quit allows pending final work to drain within the same five-second cleanup budget, then cancels if needed; neither path waits indefinitely for a full rebuild. A later supported trigger reconstructs unfinished work from authoritative logs and committed checkpoints; selection comes from Pi's restored context, not a guessed final line. No new durable queue or daemon is introduced.

## Memory-source adapters

A memory adapter consumes validated stored entries and emits a provider-neutral projection. Conceptually:

```clojure
(defprotocol MemorySourceAdapter
  (extract-memories [adapter stored-entries]))
```

The first adapter supports persisted `pi-observational-memory` entries. It recognizes recorded observations, recorded reflections, and dropped-observation tombstones and emits:

- stable producer and memory IDs;
- content and memory kind;
- recording entry ID;
- source entry IDs;
- reflection-to-observation support IDs;
- dropped state;
- adapter schema/extractor version.

Unknown custom entries are ignored. Malformed or unsupported producer entries produce an isolated projection diagnostic; their raw session entries remain mirrored losslessly.

The first adapter is implemented structurally in `src/adam/sources/pi_observational_memory/` without importing the producer package. It preserves first-valid-record semantics, dropped-observation tombstones, source-entry provenance, and reflection support links. The resulting `AdamObservation` and `AdamReflection` nodes are rebuilt transactionally with the file-evidence projection; adapter diagnostics expose only producer, entry ID, and reason.

Adam 0.4's optional experimental protocol-v1 input defines producer/session sidecars with `observations.recorded`, `reflections.recorded`, `observations.dropped`, and content-free `source.covered` events. The contract fixes safe paths, lossless JSONL framing, RFC 8785 replay identity, stream-qualified citations, and source-coverage recovery. Adam now scans an explicitly located sidecar, preserves every complete physical record in checkpointed `AdamMemoryStream`/`AdamMemoryRecord` storage, defers partial tails, stops only on physical conflicts, and continues raw mirroring after immutable-event conflicts while semantic advancement remains blocked. Observation and reflection identities include canonical producer scope through a restart-safe graph migration. Aggregate projection now folds embedded Pi memory and every retained mirrored producer stream into one source-session snapshot; a distinct durable XDG-state spool currently drives protocol-v1 reconciliation from Pi lifecycle and the detached Claude worker. Explicit repair uses `/adam:reconcile` or `worker.js --once`. Requiring producers to write that spool is superseded by the revised [0.4 plan](plan-0.4.0.md): Adam-owned native discovery/adaptation must also work with no producer notifications. That reader path and the standalone reference producer remain staged.

## Repository and file evidence

Only explicit file tools provide evidence. Pi recognizes `read`, `edit`, and `write` calls with a non-empty `path`; the Claude adapter recognizes `Read`, `Edit`, and `Write` calls with a non-empty `input.file_path`. Matching results are linked structurally rather than inferred from output or prose.

Paths are canonicalized through the containing root reported by `git worktree list --porcelain -z`. Main-checkout and linked-worktree spellings of the same repository-relative path identify one file while evidence retains the actual worktree commit, branch, and dirty state.

For repositories with a normalizable Git origin, repository identity is the credential-free normalized origin and is independent of adam user, session, checkout, machine, and worktree. File identity is the canonical repository identity plus normalized repository-relative path. Users own sessions and memories, not these shared code-identity nodes. Queries preserve user isolation by traversing from the requested user through owned sessions and their memories before reaching a canonical file.

Originless repositories use a user-scoped local fallback derived from their resolved root. They cannot converge across machines or users and cannot be queried by origin.

Repository discovery considers the session cwd and every selected explicit file-tool locator, even after one repository resolves. Pi relative paths use the session cwd; Claude relative paths use each call record's cwd. Known containing checkout/worktree snapshots are reused, with nested Git boundaries checked before skipping discovery. One session-wide replacement clears evidence once and writes all discovered repositories and their files, preserving per-evidence revisions. Shell commands, prose, and path-looking memory text never establish file evidence. Path containment remains lexical: cross-repository symlink aliases are not supported for attribution and can retain the lexical checkout's scope; use actual checkout/worktree paths. Full realpath-aware attribution is deferred.

The projection follows parent links from the recorded current leaf. Abandoned branches remain in the lossless replica but do not contribute current code-memory associations.

The Pi file-evidence layer is implemented in `src/adam/knowledge/evidence.cljs`, `repository.cljs`, `index.cljs`, and `store.cljs`, with lifecycle composition in `src/adam/replica/register.cljs`. Claude scanning, source modeling, synchronization, locator persistence, reconciliation, and evidence adaptation live under `src/adam/sources/claude_code/`. Neo4j persists parent and subagent streams through `AdamTranscriptStream` checkpoints, keeps all entries owned by one source-scoped `AdamSession`, and records compact continuity with `LOGICAL_PARENT`. Both host adapters converge on the same repository/file projection, and each projection runs only after successful lossless mirroring. The aggregate memory layer reads all retained `AdamMemoryRecord` prefixes for the owned source session, folds producer-local definitions and tombstones deterministically, then replaces the complete session memory snapshot exactly once alongside file evidence. Stable retained observation/reflection nodes keep incoming derivation dependencies while producer-owned outgoing provenance and facts are rebuilt; genuinely omitted IDs are pruned, so dependent reads fail closed. Partial producer deltas are not accepted projection semantics. Missing or conflicted sidecars therefore retain their accepted prefix while healthy producers continue to contribute.

## Query architecture

One shared service owns repository discovery, path validation, bounded lookup, content compaction, provenance rendering, and typed errors.

- `/adam:context <path>` is the local-path human-facing command.
- `/adam:context --origin <git-origin> <repository-relative-path>` is its checkout-independent form.
- `adam_file_context({ path, origin? })` is the smaller model-facing adapter.

Both are explicit and read-only. Local mode retains Git/worktree discovery and repository-bounded path validation. Origin mode normalizes the supplied Git origin and queries canonical repository identity directly without requiring a local checkout; it rejects empty, absolute, or traversing paths before storage access. The shared service in `src/adam/knowledge/query.cljs` owns validation, Neo4j lookup, content compaction, provenance rendering, and typed errors. The host-neutral adapter in `src/adam/knowledge/tool.cljs` probes 11 rows for the tool's 10-result bound and applies independent 200-line and 12,000-byte output caps with explicit omission notices. Pi registration in `surfaces.cljs` and the Claude stdio server in `mcp.cljs` adapt that same result. The storage query returns active observations plus relevant reflections: observations whose producer dropped them remain projected with their provenance for audit, but the Neo4j query excludes them before ordering and limiting so they never consume a result slot, while a reflection is returned even when the observations supporting it were dropped. Backend failures remain invocation-local so a later call can retry. adam does not inject retrieved memory automatically and does not provide semantic or global search.

## Failure isolation

- Missing configuration disables Neo4j behavior without preventing Pi startup.
- Neo4j outages leave local Pi and Claude work unaffected and are retried later.
- Claude hooks persist only bounded locators, never wait for Neo4j, and acknowledge notifications only after successful reconciliation.
- One lease-owning Claude worker serializes graph writes; dead or incomplete leases are recovered safely.
- Malformed JSONL is reported and never repaired automatically.
- Immutable payload conflicts stop writes for the affected session only.
- Repository discovery or file-evidence indexing failures are reported separately and never mark successful lossless replication unhealthy.
- Memory-adapter and file-projection failures do not mark the session mirror invalid.
- Command and tool failures are bounded to their invocation.

## Public surface

Commands:

- `/adam:status`
- `/adam:configure` (Pi terminal UI only; private connection setup, restart to apply)
- `/adam:import`
- `/adam:resume`
- `/adam:context <path>`

Agent tool in Pi and Claude Code:

- `adam_file_context({ path, origin? })`

The Claude Code plugin launches the read-only stdio MCP server from `mcp.js` and bounded lifecycle hooks from `hook.js`. Hooks wake `worker.js`, which serializes transcript synchronization and file-evidence projection independently of Claude's interactive lifecycle. Retrieval shares query semantics and identity with Pi. Adam still generates no observations or reflections. The 0.4.0 infrastructure release supports optional experimental protocol-v1 sidecars through a durable memory spool, then transactionally rebuilds memory from retained graph source records and existing file evidence. The revised target adds Adam-owned native log discovery/readers: late commits are discovered on the next Adam reconciliation without producer exports, notifications or Adam worker invocation. Both host notification drains share the worker lease (released during retry backoff), while Pi session/evidence synchronization and imports remain lease-independent; the standalone reference producer and concrete native reader are separate follow-up work, not 0.4.0 release dependencies.

Environment:

- `ADAM_NEO4J_URI`
- `ADAM_NEO4J_USERNAME`
- `ADAM_NEO4J_PASSWORD`
- optional `ADAM_NEO4J_DATABASE`, default `neo4j`

Non-secret global state lives at `${XDG_CONFIG_HOME:-~/.config}/adam/config.yaml` as closed YAML 1.2 with standard Clojure kebab-case keys (`version`, `user-uuid`); it is created atomically with owner-only permissions on first use, and malformed or unreadable state fails visibly rather than regenerating the permanent principal. Connection settings may be persisted separately in owner-only `connection.yaml` in the same user-wide directory (0.5.4). The connection schema disallows duplicate keys and aliases. One host-neutral loader serves Pi, Claude MCP and detached workers. Routed connections require TLS, while direct unencrypted Bolt is restricted to loopback. Any explicit `ADAM_NEO4J_*` variable selects the environment as a complete connection without file fallback. Setup is a terminal-only Pi command; its masked password stays out of session messages and derivation inputs. Explicit testing uses a separate bounded read-only connection, never replica initialization. Cancellation settles the UI independently of pending queries/cleanup; session and driver shutdown are requested independently to close active sockets even when RESET stalls. Saving atomically replaces a flushed private file and syncs the complete physical ancestor chain through the filesystem root on every save before reporting success, including fresh-process retries of retained directories. Post-rename sync failures report publication with unconfirmed durability, not an unchanged file. Saving requires restart to apply; secret-manager commands and hot reconnect are not included.

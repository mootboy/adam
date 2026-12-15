# Issue tracker

This directory is adam's repository-local issue tracker. Use one Markdown file per issue so plans, decisions, and completion evidence remain versioned with the code.

## Issues

- [`001`](001-long-working-pause-after-turns.md) — Long “Working” pause after turns (`done`, bug)
- [`002`](002-characterize-claude-transcripts.md) — Characterize Claude Code transcripts for ingestion (`done`)
- [`003`](003-migrate-source-scoped-session-identities.md) — Migrate session identities to source-scoped URNs (`done`)
- [`004`](004-scan-claude-transcripts.md) — Scan Claude transcripts and derive native file evidence (`done`)
- [`005`](005-reconcile-claude-transcripts.md) — Reconcile Claude transcripts without blocking Claude (`done`)
- [`006`](006-release-and-cut-over-0.3.0.md) — Release and cut over Adam 0.3.0 (`done`)
- [`007`](007-load-plugin-mcp-server-from-released-checkout.md) — Load the plugin MCP server from a released checkout (`done`, bug)
- [`008`](008-worker-stalls-on-missing-transcripts.md) — Worker stalls on missing transcripts (`done`, bug)
- [`009`](009-characterize-claude-memory-producer.md) — Characterize the reference Claude memory producer (`done`)
- [`010`](010-freeze-memory-protocol-v1.md) — Freeze memory protocol v1 (`done`)
- [`011`](011-ingest-memory-sidecar-streams.md) — Ingest producer memory sidecar streams losslessly (`done`)
- [`012`](012-migrate-producer-scoped-memory-identities.md) — Migrate memories to producer-scoped identities (`done`)
- [`013`](013-project-aggregate-multi-producer-memory.md) — Project aggregate multi-producer memory (`done`)
- [`014`](014-reconcile-memory-notifications.md) — Reconcile durable producer memory notifications (`done`)
- [`015`](015-bound-never-mirrored-source-retries.md) — Bound retries for never-mirrored memory sources (`done`, bug)
- [`016`](016-recover-expired-memory-notifications.md) — Recover expired memory notifications after late source mirroring (`done`, bug)
- [`017`](017-distinguish-parked-rejections-from-retry-failures.md) — Distinguish parked archive rejections from retryable repair failures (`proposed`, enhancement)
- [`018`](018-show-parked-count-in-ordinary-status.md) — Show parked archive count in ordinary status (`proposed`, enhancement)
- [`019`](019-isolate-live-test-identities-and-cleanup.md) — Isolate live-test identities and restrict cleanup to test-created sessions (`done`, critical bug)

- [`020`](020-release-0.4.0-memory-infrastructure.md) — Release 0.4.0 memory infrastructure (`in-progress`, release; user approved deferred operational smoke)

- [`021`](021-repeated-invalid-boundary-entries-drafts-error.md) — Repeated Pi extension boundary error: `drafts is not iterable` (`done`, bug; lifecycle callbacks no longer leak boundary results)

- [`022`](022-configurable-memory-derivations.md) — Configurable model-generated memory derivations ([0.5.0 plan](../plan-0.5.0.md); `done`, enhancement; released in 0.5.0)
- [`023`](023-derivation-contracts-and-core.md) — Freeze derivation contracts and implement the deterministic core (`done`, enhancement; 0.5.0 stage 1)

- [`024`](024-derivation-graph-storage-and-authorization.md) — Persist derivations with authorization and fenced refreshes (`done`, enhancement; 0.5.0 stage 2)

- [`036`](036-non-blocking-pi-session-reconciliation.md) — Keep Pi responsive while long sessions reconcile in the background (`done`, bug; non-blocking record processing, isolated acceptance and review corrections)

- [`037`](037-persistent-connection-settings-and-pi-setup.md) — Remember connection settings and configure them inside Pi (`done`, enhancement; shipped 0.5.4; tagging still user-controlled)

- [`038`](038-use-yaml-for-core-identity-configuration.md) — Use YAML for core identity configuration (`in-progress`, enhancement; separate follow-up to 0.5.4)

- [`039`](039-redact-secrets-before-cross-user-memory-sharing.md) — Keep secrets and unapproved conversations out of shared memories (`proposed`, security enhancement; 0.6.0 candidate, pre-1.0 sharing gate)

## Naming

Use `<number>-<short-kebab-case-title>.md`, for example:

```text
001-prove-side-by-side-reconciliation.md
```

Numbers are assigned sequentially and are never reused.

## Workflow

Each issue has one status:

- `proposed` — needs clarification or approval
- `ready` — sufficiently specified to implement
- `in-progress` — actively being implemented
- `blocked` — waiting on a stated dependency
- `done` — acceptance criteria are met and evidence is recorded

Copy [`template.md`](template.md) when creating an issue. Keep the issue focused on one independently verifiable outcome. Link commits, tests, and operational evidence before marking it done.

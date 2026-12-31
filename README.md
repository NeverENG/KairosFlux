# KairosFlux

[简体中文](README.zh-CN.md) · [English documentation](docs/en/README.md)

**An AI-native database for evolving data and high-frequency experimentation.**

KairosFlux gives AI agents a versioned workspace for structured records and unstructured text. Data can change continuously while each experiment runs against a fixed snapshot. Agents can fork a branch, change the schema or rules, and see exactly which conclusions change and why.

| Native capability | What it enables |
| --- | --- |
| **Dynamic schemas** | Infer candidate features from text, nested JSON and arrays. Discover relationships across sources as their structure evolves. |
| **Branching and revision** | Fork competing experiments from one snapshot. Revise each branch independently, compare results record by record, and preview merge conflicts before publishing. |
| **Continuous verification** | Seek counterexamples, test claims on held-out data, and replay earlier hypotheses as new evidence arrives. Trace each revision back to its source records. |

The Go engine keeps the original evidence and the history of each interpretation. Agents can explore freely without changing the baseline.

[Go integration test](workplace/auto_explore_test.go) · [Branch guide (中文)](docs/branch-exploration.zh-CN.md) · [Merge review (中文)](docs/branch-audit.zh-CN.md) · [Replay studies (中文)](docs/reports/2026-12-29-context.md)

## What can a README change disprove?

We replayed 200 non-merge commits from [KairosFlux at 7cf30a2](https://github.com/NeverENG/KairosFlux/tree/7cf30a2). Given commit titles and file changes joined by commit ID, the database selected a hypothesis to test.

> Every commit with 证据 (“evidence”) in its title changes a Go file.

| Replay stage | Evidence |
| --- | --- |
| First 160 commits | All 10 matching discovery cases supported the claim. One more matching case in the held-out set supported it too. |
| Next 40 commits | One new counterexample. [09eb5b3](https://github.com/NeverENG/KairosFlux/commit/09eb5b33b81435f1d5aed1d96152de5dfc42bbc8) mentioned 证据 but changed only three README files. |

That single commit disproves “every.” The features may still be associated. A missing file list would have counted as unknown, leaving the claim unresolved for that record.

## Try it on local Git history

With Go 1.26.1+ and Git, run this from the repository root. The test reads local history and replays it in batches in a temporary database.

```sh
KF_AUTO_REPO="$PWD" KF_AUTO_LIMIT=200 go test -count=1 -v ./workplace -run '^TestAutoExploreGit$'
```

Set `KF_AUTO_REPO` to another local repository to change the input. Look for discovery and validation counts under `verification`, then inspect the commit IDs after `new exceptions`. Results depend on the checkout. Sparse histories may yield no competing pair.

## What can an agent ask?

| Question | Embedded Go API |
| --- | --- |
| Which changes warrant another look? | [ObserveCatalog](workplace/observe.go) streams catalog updates. The [dependency graph](dependency/graph.go) tracks fields that rules actually read. |
| What relationships have we missed? | [ContextSchema](semantic/context_schema.go) describes text and JSON features. [InspectDiscovery](semantic/auto_explore.go) screens candidates within the configured scope, keeping held-out cases separate. |
| Where do two explanations disagree? | [StartExploration](semantic/auto_explore.go) forks competing hypotheses on the same evidence. [PreviewExperimentMerge](semantic/experiment_audit.go) exposes conflicts before a merge. |
| What changed our conclusion? | [FollowExploration](semantic/study_checkpoint.go) rechecks claims on snapshots in caller-supplied order. [RefreshPageHistory](semantic/experiment_refresh.go) traces requests for evidence across revisions of the same hypotheses. |

The application supplies sources, alignment and exploration budgets. The database verifies candidates and returns evidence requests. The application decides which conclusions to adopt and which tasks to run. Associations do not establish causality. The exploration APIs above are available in embedded Go. Kair and Python expose a subset of the underlying operations.

## Storage and access

The standalone engine uses a WAL and an LSM tree with restart recovery, compaction and range scans. Raft and sharding are optional. A business `SCAN` returns up to 10,000 entries from the local shard.

- `PUT_VERSIONED` appends immutable versions. `GET_AS_OF` reads by write time. Ordinary `PUT` overwrites a key.
- `LIST_VERSIONS`, `LIST_WRITES` and `REPLAY_FINGERPRINT` support auditing and replay checks.
- The [Super Profile demo](examples/superprofile/) joins Git history with simulated CI to open and withdraw follow-up tasks. The [A2A adapter](docs/zh-CN/a2a.md) serves read-only queries.

### Start the server and verify versioned writes

In one terminal, start the server from its command directory. The checked-in `config/config.json` uses relative data paths: **working directory affects where WAL and SSTable files land**. Resolve those paths before production use.

```sh
cd cmd/kairosflux-server
go run .
```

In another terminal, run these commands from the repository root.

```sh
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned research:demo '{"idea":"v1"}' researcher
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 put-versioned research:demo '{"idea":"v2"}' researcher
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 list-versions research:demo
go run ./cmd/kairosflux-cli -addr 127.0.0.1:8080 fingerprint research:
```

`list-versions` prints `write_nanos` for each version. Supply one of those nanosecond timestamps to `get-as-of research:demo <as_of_nanos>` to check the version visible at that point. `research:demo` is an illustrative key, **not** a published research-process schema. To try the Go API without a network listener:

```sh
go run ./cmd/kairosflux-sample-embedded -data-dir /tmp/kairosflux-demo
```

## Documentation, historical RFCs, and verification

- [Bilingual documentation index](docs/en/README.md) and [module map](docs/en/modules.md): [purpose](docs/en/overview.md), [architecture](docs/en/architecture.md), [data model](docs/en/data-model.md), [operations](docs/en/operations.md), [protocol entry point](docs/en/protocol.md).
- [Historical RFC index](docs/rfc/README.md): Kair v2, bannet restructuring, temporal M0, and key-space partitioning. **Past proposals are not current implementation claims.**
- `contracts/` contains machine-readable data contracts; `docs/kair/vectors*.json` holds Go/Python protocol test vectors, not prose documentation.

```sh
go test ./...
python3 -m unittest discover -s client/python -p 'test_*.py'
```

See [operations, backup, and verification](docs/en/operations.md) for details.

<details>
<summary>Kernel design and benchmarks (中文)</summary>

[Single-reader latency and concurrent writes (Chinese)](docs/reports/2026-12-28-mixed-execution.md) · Six paired trials with 10 million terms, including query latency during compaction.

[Shared investigations (Chinese)](docs/proposals/023-shared-investigation.md) · Reuse verified evidence within a pinned authority set while evaluating each question independently. [A2A and batch measurements](docs/reports/2026-12-28-shared-investigation.md) · [Adaptive execution measurements](docs/reports/2026-12-28-adaptive-execution.md)

[Semantic buffer pool and adaptive reads (Chinese)](docs/proposals/022-semantic-buffer-pool.md) · Share verified pages within a Workplace and probe a batch at one generation. [Concurrent measurements](docs/reports/2026-12-28-semantic-buffer.md)

[Persistent reachability and lazy statistics (Chinese)](docs/proposals/021-persistent-reachability.md) · Recover reference counts from checked WAL-backed pages and query one term without opening the entire survey. [Cold-start measurements](docs/reports/2026-12-28-lazy-recovery.md)

[Incremental semantic storage (Chinese)](docs/proposals/020-incremental-semantic-storage.md) · Revise one histogram path and transfer live references across catalog generations. [Ten-million-term measurements](docs/reports/2026-12-28-incremental-storage.md)

[Semantic compaction (Chinese)](docs/proposals/019-semantic-compaction.md) · Share high-cardinality statistics across generations and retain catalog history for active branches and snapshots.

[Persistent semantic catalog (Chinese)](docs/proposals/018-persistent-semantic-catalog.md) · Browse published entities, recover rule dependencies and update cross-source matches after restart.

[Workplace semantic indexing (Chinese)](docs/proposals/017-workplace-index.md) · Partition a shared LSM, discover new record families and refresh dependent rules.

[Workplace (Chinese)](docs/proposals/016-workplace.md) · Keep version streams, evidence, branches and agent subscriptions separate within one embedded engine.

[General-purpose kernel proposal (Chinese)](docs/proposals/003-evidence-and-profiles.md) · Events, relations, evidence and reproducible profiles over a versioned LSM.

[Evidence and snapshot revisions (Chinese)](docs/proposals/004-evidence-snapshots.md) · Cross-source cuts, offline replay, proof invalidation and summary reuse.

[Persistent summaries (Chinese)](docs/proposals/005-persistent-summary.md) · Ordered transitions, verified compaction results and restart recovery.

[Incremental dependencies (Chinese)](docs/proposals/006-dependency.md) · Track actual reads, propagate field changes and restore rule graphs.

[Branches and changesets (Chinese)](docs/proposals/007-branch-changeset.md) · Fork knowledge on a fixed snapshot and preview merge conflicts, changed premises and combined outcomes.

[Hypotheses and verification (Chinese)](docs/proposals/008-belief.md) · Discover cross-source conditions, challenge them with held-out cases and follow evidence revisions.

[Entity and relation discovery (Chinese)](docs/proposals/009-semantic-discovery.md) · Discover cross-source references, compare competing explanations and recheck affected evidence.

[Concept, identity and inquiry (Chinese)](docs/proposals/010-concept-identity-inquiry.md) · Infer roles from shared references and corroborate identities through A2A evidence requests.

[Ontology and investigation (Chinese)](docs/proposals/011-ontology-investigation.md) · Discover agent capabilities, investigate business roles and revisit conclusions when evidence changes.

[Semantic index (Chinese)](docs/proposals/012-semantic-index.md) · Project row signatures into SSTable bit columns, verify visible versions and reuse immutable table prefixes.

</details>

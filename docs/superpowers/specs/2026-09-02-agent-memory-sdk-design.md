# Agent Memory SDK Design

## 1. Purpose

Build a framework-neutral Java 17 SDK for managing conversational memory for
single-agent and multi-agent applications. The SDK distinguishes working,
short-term, and long-term memory; derives auditable customer profiles; handles
later statements that negate or refine earlier statements; and provides
production-ready defaults while allowing infrastructure and intelligence
components to be replaced through stable SPIs.

The first release is an embedded Java SDK. It does not require a standalone
memory service. Optional Spring AI and LangChain4j adapters sit outside the
core.

## 2. Product Boundaries

### In scope

- Single-agent and multi-agent memory management.
- Hierarchical isolation by tenant, user, agent, agent group, and session.
- Working, short-term, and long-term memory lifecycles.
- Explicit memory writes and automatic extraction from conversations.
- Immutable memory history with correction, negation, withdrawal, and temporal
  validity.
- Structured customer profiles with evidence and incremental recalculation.
- Hybrid retrieval using filters, keywords, vectors, recency, importance,
  confidence, scope, and pluggable reranking.
- Blocking session compaction at an adaptive context-window threshold.
- TTL, deletion, export, audit, and profile recalculation.
- In-memory and JDBC reference implementations.
- Customer-defined storage and intelligence plugins.
- Compatibility, concurrency, fault-injection, and performance test kits.

### Out of scope for the first release

- A standalone networked memory server.
- A management console or user interface.
- Mandatory dependency on a particular LLM, vector database, agent framework,
  ORM, or queue product.
- Cross-tenant memory sharing.
- Training or fine-tuning memory extraction models.

## 3. Quality Goals

The standard production profile targets, excluding external LLM and remote
vector-service latency:

- Read latency: P95 at or below 20 ms.
- Write latency: P95 at or below 30 ms.
- Throughput: at least 2,000 operations per second per SDK instance.

These are benchmark targets under a published data model, workload, warm-up,
hardware, database, and connection-pool configuration. They are not
unconditional guarantees for customer plugins.

Other quality requirements:

- An acknowledged raw message is never silently lost.
- A retracted or superseded memory is absent from default recall.
- Every profile value is traceable to active evidence.
- Cross-tenant retrieval is impossible through the public API and reference
  stores.
- Reprocessing an event is idempotent.
- Compaction preserves the current goal, active constraints, unfinished work,
  effective corrections, and source ranges.

## 4. Architecture

Use a modular kernel with ports and adapters. Memory history uses immutable
events and materialized current views, but consumers and storage plugins are
not forced to implement a general-purpose event-sourcing platform.

Recommended Maven modules:

```text
agent-memory-parent
├── agent-memory-api
├── agent-memory-core
├── agent-memory-spi
├── agent-memory-store-memory
├── agent-memory-store-jdbc
├── agent-memory-retrieval
├── agent-memory-profile
├── agent-memory-compression
├── agent-memory-governance
├── agent-memory-adapter-spring-ai
├── agent-memory-adapter-langchain4j
└── agent-memory-testkit
```

Responsibilities:

- `api`: stable consumer types such as `MemoryManager`, `MemoryContext`,
  `MemoryQuery`, and `SessionMemory`.
- `core`: orchestration of durable writes, extraction, consolidation, conflict
  resolution, recall, and compaction.
- `spi`: narrow replaceable ports for storage, queues, extraction, conflict
  resolution, compression, token counting, vector search, and reranking.
- `store-memory`: deterministic local and test implementation.
- `store-jdbc`: production reference implementation for PostgreSQL and MySQL,
  without requiring an ORM.
- `retrieval`: hybrid candidate generation, filtering, scoring, deduplication,
  reranking, and token-budget packing.
- `profile`: evidence-based customer profile projection.
- `compression`: adaptive thresholds, per-session leases, snapshots, and
  integrity validation.
- `governance`: retention, deletion, export, audit, and dependent projection
  recalculation.
- `adapter-*`: optional framework-specific integration that does not affect the
  core API.
- `testkit`: reusable SPI contracts and benchmarks.

Dependencies point toward `api` and `spi`; adapters and infrastructure never
become dependencies of the core domain.

## 5. Domain Model

### 5.1 Namespace and scope

`MemoryNamespace` contains:

- `tenantId` (required)
- `userId` (required for user-facing memory)
- `agentId` (required for agent execution)
- `agentGroupId` (optional)
- `sessionId` (optional outside session operations)

Scopes, narrowest to broadest:

```text
SESSION -> AGENT -> AGENT_GROUP -> USER -> TENANT
```

Defaults:

- Working and short-term conversational memory uses `SESSION`.
- Agent habits and private operational knowledge use `AGENT`.
- Explicitly shared collaboration state uses `AGENT_GROUP`.
- Long-lived preferences and customer profiles use `USER`.
- Organization-wide rules explicitly authored by the tenant use `TENANT`.

Automatic extraction cannot silently promote a memory to tenant scope.

### 5.2 Memory record

`MemoryRecord` is immutable and contains:

- identity and namespace
- content and content type
- memory type and lifecycle tier
- scope and projected status
- importance and confidence
- `occurredAt`, `observedAt`, `validFrom`, and `validUntil`
- relations to other memories
- evidence references
- extensible metadata
- schema and record versions

Memory types:

- `EPISODIC`: events and interactions.
- `SEMANTIC`: facts, preferences, and conclusions.
- `PROCEDURAL`: rules, habits, and working methods.
- `SESSION_SUMMARY`: validated compaction snapshots.
- `PROFILE_EVIDENCE`: structured evidence for customer profiles.
- `TASK_STATE`: goals, constraints, decisions, and unfinished work.

Lifecycle tiers are independent of semantic type:

- `WORKING`: currently assembled model context.
- `SHORT_TERM`: session-local or recent consolidation candidate.
- `LONG_TERM`: durable consolidated memory.

### 5.3 Relations and corrections

Supported relations:

- `SUPPORTS`
- `UPDATES`
- `SUPERSEDES`
- `CONTRADICTS`
- `RETRACTS`
- `SCOPE_REFINES`
- `DERIVED_FROM`
- `SUMMARIZES`

A later correction appends a new record and relation; it never overwrites the
old record. Current status is materialized from the relation graph. Unresolved
conflicts remain `DISPUTED`, receive a retrieval penalty, and retain both sides
until more evidence or human confirmation resolves them.

Conflict detection is rule-first. Explicit structured updates, negations,
withdrawals, and temporal changes are resolved deterministically. Ambiguous
semantic cases may be delegated to a pluggable LLM-based resolver. High
confidence results update the effective view, medium confidence results remain
pending, and low confidence results do not change the active memory.

## 6. Processing Flows

### 6.1 Durable message ingestion

1. Validate the namespace and access policy.
2. Persist the raw message synchronously and idempotently.
3. Update the session token estimate.
4. If the adaptive compaction threshold is not reached, publish an asynchronous
   processing task.
5. If the threshold is reached, enter the blocking compaction barrier.

The API cannot acknowledge success before raw-message persistence succeeds.

### 6.2 Asynchronous consolidation

1. Extract normalized memory candidates.
2. Retrieve exact and semantic conflict candidates.
3. Apply deterministic conflict rules.
4. Use a semantic resolver only when required and configured.
5. Append relation events.
6. Score importance, repetition, confidence, freshness, and policy fitness.
7. retain the candidate as short-term memory or consolidate it to long-term
   memory.
8. Incrementally update affected profile fields.

Tasks carry idempotency keys. Events within one ordered namespace are processed
in order. Failures retry with bounded backoff and eventually enter a dead-letter
facility with an observable error state.

### 6.3 Blocking compaction

The default trigger is 70 percent of the configured model context window.
`ContextWindowPolicy` defines the maximum window, output reserve, recent-message
reserve, and trigger ratio. `TokenCounter` is replaceable.

At the threshold:

1. Acquire a per-session lease.
2. Freeze the source-message high-water mark.
3. Wait for memory tasks through that watermark.
4. Load effective memory, active task state, and recent raw messages.
5. Generate a candidate snapshot.
6. Validate goals, constraints, pending work, corrections, conflicts, temporal
   facts, and source ranges.
7. Atomically store the snapshot and advance the session context cursor.
8. Release the lease and unblock waiting requests.

Raw messages are retained according to governance policy and are never replaced
by the summary. If compaction fails, the prior valid context remains active and
the caller receives a retryable error.

### 6.4 Hybrid recall

Recall performs:

1. namespace authorization
2. active-status and temporal filtering
3. structured field filtering
4. keyword candidate retrieval
5. optional vector candidate retrieval
6. merge and deduplication
7. scoring by relevance, recency, importance, confidence, scope, and lifecycle
8. optional pluggable reranking
9. token-budget packing

The result includes evidence, score components, and relation explanations.
Superseded and retracted records are available only through explicit audit
queries.

## 7. Customer Profiles

`CustomerProfile` is a versioned projection keyed by tenant and user. Each
`ProfileField` contains:

- a typed value
- confidence
- positive and negative evidence IDs
- validity interval
- merge policy
- sensitivity classification
- update timestamp and version

Built-in merge policies:

- `LATEST_VALID`
- `HIGHEST_CONFIDENCE`
- `WEIGHTED_SET`
- `ACCUMULATE`
- `MANUAL`

When evidence is superseded, retracted, expired, or deleted, the evidence index
identifies affected fields and incrementally recalculates them. Full projection
rebuild remains available for repair and verification.

## 8. Multi-Agent Access

The default access policy permits:

- a session to read and write its session memory
- an agent to read its sessions and agent memory
- an agent group to read memories explicitly shared with that group
- agents serving the same user to read user memories allowed by policy
- no cross-user access unless a specific tenant policy grants a narrowly
  defined shared resource
- no cross-tenant access under any public operation

Sharing and promotion are explicit commands that append auditable events.
Revoking a share also appends an event and removes the memory from future shared
recall.

## 9. Standard API and Defaults

The standard path must work without customer SPI implementations:

```java
MemoryManager memory = AgentMemory.builder()
    .jdbc(dataSource)
    .build();
```

Standard operations include:

- `appendMessage`
- `remember`
- `recall`
- `getProfile`
- `compactSession`
- `share` and `revokeShare`
- `promote`
- `forget`
- `export`
- `await`

Built-in implementations include in-memory and JDBC stores, a local durable
task-queue option for the embedded deployment model, deterministic extraction,
rule-first conflict resolution, consolidation policy, hybrid retrieval,
reranking, context compression, lifecycle governance, auditing, and JDBC lease
management.

Without an LLM or vector store, the SDK remains functionally complete using
structured extraction, rules, keywords, and deterministic summaries. Optional
LLM and vector integrations enhance semantic extraction, implicit-conflict
detection, ranking, and summarization.

## 10. SPI Contracts

Narrow required ports:

- `MemoryStore`
- `MessageStore`
- `SnapshotStore`
- `ProfileStore`
- `AuditStore`
- `TaskQueue`

Optional capabilities:

- batch write
- transactions
- vector search
- hard deletion
- export
- distributed lease
- change feed
- server-side filtering and sorting

`MemoryStoreProvider` declares plugin identity, versions, capabilities,
consistency, maximum batch size, cursor contract, partitioning requirements,
and governance support. Missing required capabilities cause explicit startup or
operation errors; the core never silently weakens deletion, isolation,
transaction, or compaction guarantees.

All asynchronous store APIs use `CompletionStage`. Blocking JDBC work runs on a
bounded SDK-owned executor. Queries use cursors rather than large offset scans.
Tenant and namespace keys are mandatory partition inputs.

## 11. Consistency and Errors

Read modes:

- `EVENTUAL`: raw writes return before derived memories and profiles finish.
- `READ_YOUR_WRITES`: recall merges persisted messages and pending candidates
  for the current session.
- `STRONG_PROJECTION`: the operation waits for a processing watermark, used for
  confirmation, export, and compliance workflows.

Writes return a `ProcessingReceipt` containing event identity, namespace,
persistence time, processing watermark, and status. `await` waits for a receipt
with a caller-provided timeout.

Public error categories distinguish validation, authorization, unsupported
capability, optimistic locking, unresolved conflicts, compression, storage,
extraction, processing timeout, and compliance failures. Errors report retry
semantics, whether raw input was persisted, the current watermark, and any
explicit degradation.

## 12. Governance and Security

The SDK supports:

- TTL and expiry
- soft and hard deletion
- deletion by memory, session, agent, user, or tenant scope
- user data export
- immutable audit events with configurable retention
- profile recalculation after evidence removal
- sensitive-field classification and redaction hooks

Storage queries always include `tenantId`; authorization is also checked by the
core. Logs and metrics exclude memory content by default and use opaque IDs and
trace identifiers.

## 13. Observability

The core exposes vendor-neutral instrumentation and an optional Micrometer
adapter. Metrics include:

- write, recall, projection, and compaction latency
- processing backlog and watermark lag
- extraction, consolidation, conflict, supersession, and retraction counts
- profile projection lag
- compaction frequency, compression ratio, and failures
- store throughput and errors
- token usage and external-model calls

Tracing spans connect raw ingestion, asynchronous processing, profile updates,
recall, and compaction without recording sensitive content.

## 14. Verification Strategy

- Unit tests for types, relations, status projection, and bitemporal validity.
- Contract tests for every SPI implementation.
- Property tests that generate event graphs and verify recall and profile
  invariants.
- Concurrency tests for ordering, idempotency, leases, waiting requests, and
  multi-agent isolation.
- Fault-injection tests for store, queue, vector, LLM, and compaction failures.
- Security tests for cross-tenant and cross-user boundaries.
- PostgreSQL and MySQL integration tests.
- JMH microbenchmarks and database workload benchmarks.
- A correction corpus covering explicit negation, implicit correction,
  withdrawal, temporal change, scope refinement, and conflicting evidence.

The test kit publishes a standard workload and report format so official and
customer stores can be compared consistently.

## 15. Delivery Sequence

The implementation should be decomposed into independently releasable stages:

1. Domain model, namespace policy, API, and in-memory deterministic store.
2. Immutable relations, effective-memory projection, and rule-first conflicts.
3. JDBC stores, migrations, transactions, leases, and audit.
4. Asynchronous consolidation, receipts, watermarks, retry, and dead letters.
5. Structured customer profile projection and evidence recalculation.
6. Hybrid retrieval and optional vector/reranker integration.
7. Adaptive blocking compaction and integrity validation.
8. Governance operations and export.
9. Framework adapters, test kit, benchmarks, and production hardening.

Each stage preserves the stable public contracts introduced before it and adds
compatibility tests before accepting third-party implementations.

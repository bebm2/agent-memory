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
- Versioned, read-only export packages for audit and customer migration
  hand-off. Importing external memory packages is not supported.

### Out of scope for the first release

- A standalone networked memory server.
- A management console or user interface.
- Mandatory dependency on a particular LLM, vector database, agent framework,
  ORM, or queue product.
- Cross-tenant memory sharing.
- Training or fine-tuning memory extraction models.
- Deleting data from offline backups or replaying deletion ledgers after a
  customer restores an infrastructure backup. The SDK guarantees deletion only
  across online authoritative stores, registered derivatives, caches, indexes,
  and plugins.
- Importing or merging external memory packages. External memory is never
  trusted or accepted through an SDK import API.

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

## 15. Advanced Edge-Case Semantics

### 15.1 Identity aliases, merging, and provisional subjects

Memory belongs to an immutable internal `subjectId`, not directly to a mutable
login, device, channel account, or external customer identifier. `IdentityAlias`
records map external identities to subjects. Merge, split, claim, and migration
operations append reversible, auditable relationship events and cause affected
memory views and profiles to be recalculated. Cross-tenant aliasing is forbidden.

When the current speaker is not reliably identified, the SDK creates a
`provisionalSubjectId`. Provisional subjects may hold session and restricted
short-term memory but cannot update a formal customer profile. An authenticated
`ClaimSubject` operation rechecks consent, provenance, sensitivity, conflicts,
and scope before eligible evidence is attached to the confirmed subject. Claims
can be reversed.

### 15.2 Evidence precedence and hard constraints

Conflicts use policy-based evidence ordering rather than last-write-wins. The
resolver considers:

- legal and consent constraints
- explicitness of the user's statement
- source trust
- scope specificity
- event time and its reliability
- confidence and validity interval

Legal restrictions, privacy choices, consent, and other non-negotiable controls
live in `PolicyConstraintStore`, separate from ordinary memory. Every recall and
action evaluates hard constraints first. A preference or high-confidence profile
can never override a hard constraint.

### 15.3 Content/instruction isolation and sensitive inference

User messages, retrieved documents, tool output, and external content are
untrusted data. They may create facts, events, and preference candidates but may
not create system instructions, permissions, or privileged procedural memory.
`PROCEDURAL` memory requires an approved source, an allowed rule type, and
explicit policy authorization.

`SensitiveDataRegistry` defines versioned sensitive categories. Behavioral or
LLM inference of sensitive attributes is denied by default. Even explicitly
provided sensitive information requires a lawful purpose, consent where
applicable, a narrow scope, retention rules, and stronger access controls.
Sensitive fields cannot bypass the registry through free-form metadata.

### 15.4 Epistemic and operation state

The SDK distinguishes what is known from what is merely considered:

```text
HYPOTHESIS -> OBSERVED -> CONFIRMED
     |             |
     +---------> REFUTED

PLANNED -> IN_PROGRESS -> COMPLETED
   |            |
   +-------> CANCELLED / FAILED
```

Agent speculation is `HYPOTHESIS`. A tool result may establish `OBSERVED` only
with provenance. User confirmation or a trusted system can establish
`CONFIRMED`. Default fact recall never presents hypotheses, plans, cancelled
work, or failed attempts as completed facts.

Tool calls use an `operationId` and idempotency key. A timeout without a
verifiable external result produces `OUTCOME_UNKNOWN`, not success or failure.
The SDK reconciles through the external operation ID before retrying. Automatic
retry of a high-risk action is allowed only when the external system honors the
idempotency key.

### 15.5 Bitemporal ordering and clock trust

Temporal evidence contains claimed event time, server observation time, source
clock identity, clock trust, estimated skew, uncertainty interval, and original
timezone. Internal timestamps use UTC.

Late events are inserted into business time and trigger recalculation only for
the affected interval. Client times outside an allowed skew become uncertain
intervals. Overlapping uncertain intervals are not given an invented order, and
low-trust timestamps cannot override higher-trust explicit evidence merely by
claiming to be newer.

### 15.6 Evidence lineage and self-reinforcement prevention

Every derived record includes its root evidence set. Summaries, profiles, agent
restatements, rankings, and other SDK-produced artifacts cannot become new
independent evidence when re-ingested. Repeated paths to the same root evidence
count once in confidence calculations. A lineage cycle blocks confidence
promotion and emits a diagnostic event.

User corrections append high-priority `CORRECTION` evidence, supersede the old
view, and start a configurable protection period. Ordinary behavioral inference
cannot immediately reverse a correction. Stronger contrary evidence creates a
review candidate or requires confirmation. Corrections themselves can be
withdrawn through another event.

### 15.7 Processor and profile schema evolution

Derived memory records capture extractor, rule set, prompt, provider, model,
policy, and schema versions. Upgrades affect new events by default. Historical
data changes only through an explicit `MemoryMigrationJob` that supports scope
selection, dry-run diffs, approval, versioned outputs, and rollback of the
effective view.

Profile fields use stable field IDs and a versioned schema containing type,
sensitivity, merge policy, and compatibility rules. Schema migration builds a
new projection alongside the old one, validates it, supports tenant-level
rollout, and switches the active read version only after verification. Customer
fields use a separate namespace.

### 15.8 Multilingual and non-text evidence

Original language content is authoritative. A derived normalized semantic layer
captures subject, predicate, object, negation, time, conditions, and scope.
Translations record their engine version and confidence. Cross-language matching
may use normalized structures and multilingual vectors, but conflict decisions
remain traceable to the original text.

`ContentEnvelope` supports inline data and `BlobStore` references. Large or
binary content is represented by a content hash, media type, size, source,
source version, access policy, and derived artifacts. External evidence uses one
of these declared reproducibility levels:

- `FULL_SNAPSHOT`
- `EXCERPT_SNAPSHOT`
- `HASH_VERIFIED`
- `REFERENCE_ONLY`

Different bytes at the same URL are different evidence versions. Retention level
depends on data classification, authorization, copyright policy, and cost.

### 15.9 Explicit degradation and backpressure

`RecallResult` reports `COMPLETE`, `DEGRADED`, or `STALE`, missing capabilities,
data freshness, processing watermark, policy epoch, memory-view epoch, and
warnings. Safe deterministic fallback is permitted for optional semantic
services. Authorization, hard constraints, deletion state, and authoritative
status cannot degrade.

Work scheduling uses bounded queues, tenant-fair dispatch, hierarchical quotas,
and per-session serialization. Different sessions run concurrently. Queue
exhaustion returns `BackpressureException` with retry guidance rather than
growing JVM memory without bound. Duplicate compaction requests for the same
source range are coalesced.

### 15.10 Reliable processing and distributed fencing

Raw messages, Outbox events, and session watermarks commit in one transaction.
The publisher delivers at least once; consumers use event IDs and a processed
event ledger to make outputs idempotent. Reconciliation detects stuck Outbox
records, watermark gaps, and incomplete projections.

Multiple embedded SDK instances may share one database. Long operations use a
lease with a monotonically increasing fencing token plus optimistic record
versions. Stores reject writes carrying an expired token or stale version. A
compaction commit revalidates its source watermark, policy epoch, memory-view
epoch, lease, and fencing token.

### 15.11 Recall-time and action-time safety

Vector stores, keyword indexes, caches, and rerankers only generate candidates.
Every candidate is reloaded or validated against the authoritative store for
tenant, scope, permission, status, validity, deletion, and current versions
before it can enter a result.

`policyEpoch` changes on access or sharing-policy updates. Recall captures and
rechecks it before returning. `memoryViewEpoch` changes when effective facts,
rules, TTL state, or profile projections change. Recall results carry both
epochs and key evidence versions. High-risk external actions revalidate their
supporting policy and memory immediately before execution.

Multi-agent collaboration uses a minimal `AgentHandoff` rather than raw context
sharing. It specifies purpose, sender, receiver, goals, constraints, confirmed
decisions, permitted memory and evidence references, both epochs, expiry, and an
integrity value. The receiver sees only data necessary for the declared purpose.

### 15.12 Tamper evidence

Authoritative records use a canonical representation and record-level content
hash. Event records link to prior hashes. Verification failures quarantine the
affected data and prevent recall or projection. Tenant-configurable signatures
are optional for higher-risk deployments and include a signature version so
keys can rotate without rewriting history.

### 15.13 Tool invocation integrity

Tool execution history is authoritative operational data and is never replaced
by a lossy conversation summary. `ToolInvocation` records:

- invocation, operation, parent, and idempotency identifiers
- tool, tool version, request schema, and response schema versions
- agent, subject, namespace, and session
- canonical argument hash and a reference to retained arguments
- approval reference and policy epoch
- start and completion times
- status, result reference and hash, error, and retry relationship
- record integrity hash

Statuses include `REQUESTED`, `APPROVED`, `RUNNING`, `SUCCEEDED`, `FAILED`,
`CANCELLED`, and `OUTCOME_UNKNOWN`. Timeout without an externally verifiable
outcome becomes `OUTCOME_UNKNOWN`; compaction cannot reinterpret it as success
or failure.

Tool parameters and results use versioned schemas. Secrets, tokens, passwords,
and registered sensitive fields are redacted before persistence. Small safe
values may be stored inline; large or binary results use `BlobStore` and retain
a content hash and stable reference.

Conversation snapshots contain only a structured `ToolOutcomeSummary` with the
invocation ID, purpose, effective status, important findings, artifact
references, unresolved outcome, and required follow-up. The summary is a
rebuildable projection. The invocation ledger is authoritative.

### 15.14 Tool artifacts and schema evolution

Large tool results are exposed through `ToolArtifact`, which records artifact
and invocation IDs, schema and version, hash, media type, item counts,
statistics, key findings, chunk index, blob reference, access policy, retention,
and creation time. `ArtifactReader` retrieves authorized rows, fields, pages, or
chunks on demand. It rechecks integrity, policy epoch, memory-view epoch, and
retention before returning content.

Historical calls are always decoded with their historical tool and schema
versions. Retry or replay against a newer tool requires a `ToolRequestMigrator`.
Migration creates a new invocation linked by `MIGRATED_FROM`; it never mutates
or silently reinterprets the original call. High-risk migrated requests require
fresh policy evaluation and approval.

`ApprovalReceipt` is bound to the exact tool and version, canonical argument
hash, authorized scope, invocation count, expiry, actor, and policy epoch. Any
material request, schema, recipient, scope, version, epoch, or expiry change
invalidates the receipt. A natural-language summary of approval is never an
authorization credential.

## 16. Compaction Integrity Extensions

`SessionSnapshot` has an authoritative structured layer containing active goals,
hard constraints, unresolved tasks, confirmed decisions, effective and disputed
memory references, temporal conditions, identity and scope, source-message
ranges, epochs, and validation status. Narrative summary text is supplementary
and cannot override structured state.

Snapshots are evidence-anchored and incremental, not recursively summarized.
A new snapshot uses the previous structured state, new messages, and affected
original evidence. Critical fields always point to authoritative messages or
memories. Periodic or milestone-driven rebuilds compare fresh state with the
incremental snapshot to detect drift.

## 17. Deletion and Compliance Extensions

A deletion dependency graph covers raw messages, memory and relations, customer
profiles, vectors, search indexes, snapshots, caches, blobs, and registered
plugin copies. Each node returns a verifiable result. `DeletionReceipt` reports
`COMPLETE`, `PARTIAL`, or `FAILED`, unfinished and retryable nodes, retained legal
evidence, completion time, and verification method.

After deletion, the SDK may retain only a de-identified compliance credential:
an irreversible tenant-domain subject digest, operation type and scope, times,
result, actor category, and tamper-evident integrity value. It does not retain
content, direct external IDs, reversible identifiers, or identifying attribute
combinations.

Offline infrastructure backups remain the customer's responsibility and are
explicitly outside the SDK deletion guarantee.

## 18. Export and Portability Boundary

The SDK may produce a versioned, integrity-checked export package containing
events, effective views, relations, profile projections, tool ledger metadata,
artifact manifests, schemas, policy versions, and deletion records. Export is
read-only and intended for audit, backup coordination, or customer migration
hand-off.

There is deliberately no public import, restore, merge, or external-memory
ingestion API. A customer changing storage must replay trusted application
events through its own controlled migration process or use an SDK-provided
future migration tool that is not part of this release. External files cannot
create identities, permissions, system instructions, tenant-scope memories,
profile facts, or tool approvals.

## 19. Additional Verification Requirements

The test suite adds:

- reversible alias merge, split, provisional identity claim, and claim reversal
- concurrent evidence precedence independent of processing completion order
- hard-constraint precedence over preferences and profiles
- persistent prompt-injection and procedural-memory source tests
- sensitive-inference denial and metadata bypass attempts
- hypothesis, observation, task, cancellation, and unknown tool outcome tests
- late, skewed, uncertain, and cross-timezone event ordering
- evidence lineage cycles and duplicate-root confidence tests
- user-correction protection and correction withdrawal
- processor migration dry runs, rollback, profile-schema dual reads, and cutover
- multilingual negation and scope refinement with original-evidence tracing
- binary/blob evidence, changed URLs, and reproducibility-level behavior
- explicit degradation matrices and mandatory no-degrade safety paths
- tenant fairness, bounded queues, hotspot sessions, and compaction coalescing
- transactional Outbox crash points, redelivery, and reconciliation
- lease expiry, stale fencing tokens, JVM pauses, and optimistic conflicts
- permission and memory-view epoch changes during recall and before action
- vector/index tombstones with authoritative post-filtering
- least-privilege multi-agent handoff expiry and revocation
- repeated compaction drift and structured-state preservation
- record tampering, broken hash chains, quarantine, and signature rotation
- online deletion graph completeness and de-identified receipt validation
- read-only export completeness and prohibition of import/restore/merge APIs
- tool ledger preservation across compaction and snapshot rebuild
- exact preservation of failed, cancelled, running, and unknown tool outcomes
- pre-persistence redaction of registered argument and result fields
- large tool artifact chunking, hashing, authorization, and retention expiry
- historical tool/request/response schema decoding and explicit request migration
- rejection of approval reuse after argument, tool, scope, expiry, or epoch changes

## 20. Delivery Sequence

The implementation should be decomposed into independently releasable stages:

1. Domain model, namespace policy, API, and in-memory deterministic store.
2. Immutable relations, effective-memory projection, and rule-first conflicts.
3. JDBC stores, migrations, transactions, leases, and audit.
4. Asynchronous consolidation, receipts, watermarks, retry, and dead letters.
5. Structured customer profile projection and evidence recalculation.
6. Hybrid retrieval and optional vector/reranker integration.
7. Tool invocation ledger, artifact catalog, schema migration, and scoped
   approval receipts.
8. Adaptive blocking compaction and integrity validation.
9. Governance operations and export.
10. Framework adapters, test kit, benchmarks, and production hardening.

Each stage preserves the stable public contracts introduced before it and adds
compatibility tests before accepting third-party implementations.

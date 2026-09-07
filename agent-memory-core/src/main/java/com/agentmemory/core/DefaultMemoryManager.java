package com.agentmemory.core;

import com.agentmemory.api.AccessDecision;
import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryInput;
import com.agentmemory.api.MemoryManager;
import com.agentmemory.api.MemoryQuery;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.MemoryScope;
import com.agentmemory.api.MemoryStatus;
import com.agentmemory.api.Namespace;
import com.agentmemory.api.RecallResult;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;

import java.time.Clock;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Default asynchronous orchestration for explicit records over a {@link MemoryStore}. */
public final class DefaultMemoryManager implements MemoryManager {
    private static final int STORE_PAGE_SIZE = 256;
    private static final int MAX_SNAPSHOT_ATTEMPTS = 3;

    private final MemoryStore store;
    private final DefaultMemoryAccessPolicy accessPolicy;
    private final MemoryViewProjector projector;
    private final Clock clock;

    public DefaultMemoryManager(MemoryStore store, DefaultMemoryAccessPolicy accessPolicy, MemoryViewProjector projector) {
        this(store, accessPolicy, projector, Clock.systemUTC());
    }

    public DefaultMemoryManager(
            MemoryStore store,
            DefaultMemoryAccessPolicy accessPolicy,
            MemoryViewProjector projector,
            Clock clock) {
        this.store = Objects.requireNonNull(store, "store must not be null");
        this.accessPolicy = Objects.requireNonNull(accessPolicy, "accessPolicy must not be null");
        this.projector = Objects.requireNonNull(projector, "projector must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public CompletionStage<MemoryRecord> remember(Namespace namespace, MemoryInput input) {
        try {
            Namespace actor = Objects.requireNonNull(namespace, "namespace must not be null");
            MemoryInput request = Objects.requireNonNull(input, "input must not be null");
            requireWrite(actor, new DefaultMemoryAccessPolicy.Target(actor, request.scope(), request.scope() == MemoryScope.AGENT_GROUP));
            MemoryRecord record = new MemoryRecord(request.id(), actor, request.type(), request.scope(), request.lifecycleTier(),
                    MemoryStatus.ACTIVE, request.content(), request.confidence(), request.importance(), request.occurredAt(),
                    clock.instant(), request.validFrom(), request.validUntil(), request.sourceEvidenceIds(),
                    request.rootEvidenceIds(), request.version());
            return store.append(record);
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<RecallResult> recall(Namespace namespace, MemoryQuery query) {
        try {
            Namespace actor = Objects.requireNonNull(namespace, "namespace must not be null");
            MemoryQuery request = Objects.requireNonNull(query, "query must not be null");
            requireAnyReadableScope(actor, request);
            return recallStableSnapshot(actor, request, MAX_SNAPSHOT_ATTEMPTS);
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Void> relate(Namespace namespace, MemoryRelation relation) {
        try {
            Namespace actor = Objects.requireNonNull(namespace, "namespace must not be null");
            MemoryRelation request = Objects.requireNonNull(relation, "relation must not be null");
            requireWrite(actor, new DefaultMemoryAccessPolicy.Target(actor, MemoryScope.SESSION, false));
            return store.get(request.fromId(), actor)
                    .thenCombine(store.get(request.toId(), actor), EndpointPair::new)
                    .thenCompose(pair -> appendAuthorizedRelation(actor, request, pair));
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    private CompletionStage<List<MemoryRecord>> loadAll(
            Namespace namespace, String cursor, List<MemoryRecord> accumulated) {
        return store.query(new MemoryStoreQuery(namespace, STORE_PAGE_SIZE, cursor))
                .thenCompose(page -> appendPage(namespace, page, accumulated));
    }

    private CompletionStage<RecallResult> recallStableSnapshot(
            Namespace actor, MemoryQuery query, int attemptsRemaining) {
        Namespace target = query.namespace();
        return store.watermark(target)
                .thenCompose(startWatermark -> loadAll(target, null, new ArrayList<>())
                        .thenCompose(records -> store.relations(target)
                                .thenCompose(relations -> store.watermark(target)
                                        .thenCompose(endWatermark -> completedSnapshotOrRetry(
                                                actor, query, records, relations, startWatermark,
                                                endWatermark, attemptsRemaining)))));
    }

    private CompletionStage<RecallResult> completedSnapshotOrRetry(
            Namespace actor,
            MemoryQuery query,
            List<MemoryRecord> records,
            List<MemoryRelation> relations,
            long startWatermark,
            long endWatermark,
            int attemptsRemaining) {
        if (startWatermark != endWatermark) {
            if (attemptsRemaining > 1) {
                return recallStableSnapshot(actor, query, attemptsRemaining - 1);
            }
            return failedFuture(new IncompleteRecallException(query.namespace(), startWatermark, endWatermark));
        }
        try {
            return CompletableFuture.completedFuture(resultFor(actor, query, records, relations, endWatermark));
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    private CompletionStage<List<MemoryRecord>> appendPage(
            Namespace namespace, MemoryPage page, List<MemoryRecord> accumulated) {
        accumulated.addAll(page.records());
        return page.hasMore()
                ? loadAll(namespace, page.nextCursor(), accumulated)
                : CompletableFuture.completedFuture(List.copyOf(accumulated));
    }

    private CompletionStage<Void> appendAuthorizedRelation(
            Namespace actor, MemoryRelation relation, EndpointPair endpoints) {
        MemoryRecord from = endpoints.from().orElseThrow(() -> new IllegalArgumentException("relation source does not exist in namespace"));
        MemoryRecord to = endpoints.to().orElseThrow(() -> new IllegalArgumentException("relation target does not exist in namespace"));
        requireWrite(actor, targetFor(from));
        requireWrite(actor, targetFor(to));
        return store.appendRelations(actor, List.of(relation));
    }

    private RecallResult resultFor(
            Namespace actor,
            MemoryQuery query,
            List<MemoryRecord> rawRecords,
            List<MemoryRelation> relations,
            long watermark) {
        List<MemoryRecord> visible = projector.project(rawRecords, relations).stream()
                .filter(record -> query.scopes().contains(record.scope()))
                .filter(record -> canRead(actor, record) == AccessDecision.ALLOW)
                .limit(query.limit())
                .toList();
        Set<MemoryId> evidence = new LinkedHashSet<>();
        for (MemoryRecord record : visible) {
            evidence.addAll(record.sourceEvidenceIds());
            evidence.addAll(record.rootEvidenceIds());
        }
        return new RecallResult(visible, RecallResult.Status.COMPLETE, watermark, evidence);
    }

    private void requireAnyReadableScope(Namespace actor, MemoryQuery query) {
        if (!actor.tenantId().equals(query.namespace().tenantId())) {
            throw new SecurityException("memory access denied: " + AccessDecision.DENY_CROSS_TENANT);
        }
        boolean allowed = query.scopes().stream()
                .anyMatch(scope -> readDecision(actor, query.namespace(), scope) == AccessDecision.ALLOW);
        if (!allowed) {
            throw new SecurityException("memory access denied: " + AccessDecision.DENY_SCOPE);
        }
    }

    private AccessDecision canRead(Namespace actor, MemoryRecord record) {
        return readDecision(actor, record.namespace(), record.scope());
    }

    private AccessDecision readDecision(Namespace actor, Namespace target, MemoryScope scope) {
        try {
            return accessPolicy.canRead(actor, new DefaultMemoryAccessPolicy.Target(
                    target, scope, scope == MemoryScope.AGENT_GROUP));
        } catch (IllegalArgumentException ignored) {
            return AccessDecision.DENY_SCOPE;
        }
    }

    private DefaultMemoryAccessPolicy.Target targetFor(MemoryRecord record) {
        return new DefaultMemoryAccessPolicy.Target(record.namespace(), record.scope(),
                record.scope() == MemoryScope.AGENT_GROUP);
    }

    private void requireWrite(Namespace actor, DefaultMemoryAccessPolicy.Target target) {
        AccessDecision decision = accessPolicy.canWrite(actor, target);
        if (decision != AccessDecision.ALLOW) {
            throw new SecurityException("memory access denied: " + decision);
        }
    }

    private static <T> CompletionStage<T> failedFuture(Throwable exception) {
        return CompletableFuture.failedFuture(exception);
    }

    /** Indicates that concurrent mutations prevented the manager from obtaining a complete snapshot. */
    public static final class IncompleteRecallException extends RuntimeException {
        public IncompleteRecallException(Namespace namespace, long startWatermark, long endWatermark) {
            super("memory snapshot did not stabilize for namespace " + namespace.tenantId()
                    + " (" + startWatermark + " -> " + endWatermark + ")");
        }
    }

    private record EndpointPair(Optional<MemoryRecord> from, Optional<MemoryRecord> to) {
    }
}

package com.agentmemory.store.memory;

import com.agentmemory.api.MemoryId;
import com.agentmemory.api.MemoryRecord;
import com.agentmemory.api.MemoryRelation;
import com.agentmemory.api.Namespace;
import com.agentmemory.spi.MemoryPage;
import com.agentmemory.spi.MemoryStore;
import com.agentmemory.spi.MemoryStoreQuery;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

/** Deterministic, thread-safe in-memory implementation of {@link MemoryStore}. */
public final class InMemoryMemoryStore implements MemoryStore {
    private final ConcurrentMap<String, TenantMemories> tenants = new ConcurrentHashMap<>();
    private final Map<Namespace, Long> watermarks = new HashMap<>();
    private final InMemoryRelationStore relationStore = new InMemoryRelationStore();
    private final Object indexMonitor = new Object();
    private final Consumer<MemoryRecord> afterSequenceReserved;

    public InMemoryMemoryStore() {
        this(record -> { });
    }

    /** Package-private test seam for proving publication cannot leave sequence holes. */
    InMemoryMemoryStore(Consumer<MemoryRecord> afterSequenceReserved) {
        this.afterSequenceReserved = Objects.requireNonNull(afterSequenceReserved, "afterSequenceReserved must not be null");
    }

    @Override
    public CompletionStage<MemoryRecord> append(MemoryRecord memory) {
        try {
            MemoryRecord record = Objects.requireNonNull(memory, "memory must not be null");
            synchronized (indexMonitor) {
                TenantMemories tenant = tenants.computeIfAbsent(record.namespace().tenantId(), ignored -> new TenantMemories());
                AppendResult result = tenant.namespace(record.namespace()).append(record, afterSequenceReserved);
                if (result.conflicts()) {
                    return failedFuture(new DuplicateMemoryException(record.id()));
                }
                if (result.inserted()) {
                    advanceWatermark(record.namespace(), 1);
                }
                return CompletableFuture.completedFuture(result.record());
            }
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Optional<MemoryRecord>> get(MemoryId id, Namespace namespace) {
        try {
            Objects.requireNonNull(id, "id must not be null");
            Objects.requireNonNull(namespace, "namespace must not be null");
            TenantMemories tenant = tenants.get(namespace.tenantId());
            return CompletableFuture.completedFuture(tenant == null
                    ? Optional.empty()
                    : tenant.namespaceIfPresent(namespace).flatMap(memories -> memories.get(id)));
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<MemoryPage> query(MemoryStoreQuery query) {
        try {
            MemoryStoreQuery request = Objects.requireNonNull(query, "query must not be null");
            TenantMemories tenant = tenants.get(request.namespace().tenantId());
            NamespaceMemories memories = tenant == null ? null : tenant.namespaceIfPresent(request.namespace()).orElse(null);
            if (memories == null) {
                if (request.cursor() != null) {
                    return failedFuture(new IllegalArgumentException("invalid memory cursor"));
                }
                return CompletableFuture.completedFuture(new MemoryPage(List.of(), null, false));
            }
            return CompletableFuture.completedFuture(memories.pageAfter(request.cursor(), request.limit()));
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Void> appendRelations(Namespace namespace, List<MemoryRelation> relations) {
        try {
            Namespace request = Objects.requireNonNull(namespace, "namespace must not be null");
            List<MemoryRelation> snapshot = List.copyOf(Objects.requireNonNull(relations, "relations must not be null"));
            synchronized (indexMonitor) {
                for (MemoryRelation relation : snapshot) {
                    MemoryRelation checkedRelation = Objects.requireNonNull(relation, "relations must not contain null");
                    requireRelationEndpoint(request, checkedRelation.fromId(), "source");
                    requireRelationEndpoint(request, checkedRelation.toId(), "target");
                }
                int appended = relationStore.append(request, snapshot);
                if (appended > 0) {
                    advanceWatermark(request, appended);
                }
            }
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<List<MemoryRelation>> relations(Namespace namespace) {
        try {
            return CompletableFuture.completedFuture(relationStore.relations(namespace));
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    @Override
    public CompletionStage<Long> watermark(Namespace namespace) {
        try {
            Namespace request = Objects.requireNonNull(namespace, "namespace must not be null");
            synchronized (indexMonitor) {
                return CompletableFuture.completedFuture(watermarks.getOrDefault(request, 0L));
            }
        } catch (RuntimeException exception) {
            return failedFuture(exception);
        }
    }

    private void advanceWatermark(Namespace namespace, int amount) {
        watermarks.merge(namespace, (long) amount, Math::addExact);
    }

    private void requireRelationEndpoint(Namespace namespace, MemoryId id, String endpoint) {
        TenantMemories tenant = tenants.get(namespace.tenantId());
        boolean exists = tenant != null && tenant.namespaceIfPresent(namespace)
                .flatMap(memories -> memories.get(id))
                .isPresent();
        if (!exists) {
            throw new InvalidRelationException("relation " + endpoint + " endpoint must be appended in the requested namespace");
        }
    }

    private static <T> CompletionStage<T> failedFuture(Throwable exception) {
        return CompletableFuture.failedFuture(exception);
    }

    private static final class TenantMemories {
        private final ConcurrentMap<Namespace, NamespaceMemories> namespaces = new ConcurrentHashMap<>();

        private NamespaceMemories namespace(Namespace namespace) {
            return namespaces.computeIfAbsent(namespace, ignored -> new NamespaceMemories());
        }

        private Optional<NamespaceMemories> namespaceIfPresent(Namespace namespace) {
            return Optional.ofNullable(namespaces.get(namespace));
        }
    }

    private static final class NamespaceMemories {
        private final Map<MemoryId, MemoryRecord> byId = new HashMap<>();
        private final Map<Long, MemoryRecord> appendOrder = new java.util.TreeMap<>();
        private final Map<String, Long> issuedCursors = new HashMap<>();
        private long nextSequence;

        private synchronized AppendResult append(MemoryRecord record, Consumer<MemoryRecord> afterSequenceReserved) {
            MemoryRecord existing = byId.get(record.id());
            if (existing != null) {
                return existing.equals(record)
                        ? AppendResult.existing(existing)
                        : AppendResult.conflict();
            }
            long sequence = ++nextSequence;
            afterSequenceReserved.accept(record);
            byId.put(record.id(), record);
            appendOrder.put(sequence, record);
            return AppendResult.inserted(record);
        }

        private synchronized Optional<MemoryRecord> get(MemoryId id) {
            return Optional.ofNullable(byId.get(id));
        }

        private synchronized MemoryPage pageAfter(String cursor, int limit) {
            long afterSequence = cursor == null ? 0L : cursorSequence(cursor);
            Iterator<Map.Entry<Long, MemoryRecord>> entries = appendOrder.entrySet().stream()
                    .filter(entry -> entry.getKey() > afterSequence)
                    .iterator();
            List<MemoryRecord> records = new ArrayList<>(limit);
            long lastSequence = afterSequence;
            while (entries.hasNext() && records.size() < limit) {
                Map.Entry<Long, MemoryRecord> entry = entries.next();
                records.add(entry.getValue());
                lastSequence = entry.getKey();
            }
            boolean hasMore = entries.hasNext();
            return new MemoryPage(records, hasMore ? issueCursor(lastSequence) : null, hasMore);
        }

        private long cursorSequence(String cursor) {
            Long sequence = issuedCursors.get(cursor);
            if (sequence == null || sequence < 1 || sequence > nextSequence) {
                throw new IllegalArgumentException("invalid memory cursor");
            }
            return sequence;
        }

        private String issueCursor(long sequence) {
            String cursor;
            do {
                cursor = UUID.randomUUID().toString();
            } while (issuedCursors.containsKey(cursor));
            issuedCursors.put(cursor, sequence);
            return cursor;
        }
    }

    private record AppendResult(MemoryRecord record, boolean inserted, boolean conflicts) {
        private static AppendResult inserted(MemoryRecord record) {
            return new AppendResult(record, true, false);
        }

        private static AppendResult existing(MemoryRecord record) {
            return new AppendResult(record, false, false);
        }

        private static AppendResult conflict() {
            return new AppendResult(null, false, true);
        }
    }
}

# Agent Memory 接入操作手册

本文说明当前 Agent Memory 框架的职责边界、快速接入方式和自定义接入方式。

当前版本：`0.1.0-SNAPSHOT`

## 1. 框架定位

Agent Memory 是一个面向 Agent 的结构化记忆基础层，负责：

- 按租户、用户、Agent、Agent Group、Session 隔离记忆
- 写入和召回结构化记忆
- 管理记忆之间的支持、替代、撤回、矛盾和派生关系
- 根据关系生成有效记忆视图
- 提供内存存储和 JDBC 持久化存储
- 通过 Transactional Outbox 保证记忆变更和事件落库的一致性
- 通过 processed-event ledger 防止消费端重复执行副作用

它不是向量数据库，也不负责 LLM 推理、Embedding、消息 Broker、连接池或后台调度器。

## 2. 模块说明

```text
业务 Agent
    |
    v
MemoryManager
    |
    +-- DefaultMemoryManager
    |       +-- DefaultMemoryAccessPolicy
    |       +-- MemoryViewProjector
    |
    v
MemoryStore
    +-- InMemoryMemoryStore
    +-- JdbcMemoryStore
```

| 模块 | 职责 |
| --- | --- |
| `agent-memory-api` | 领域对象和业务入口，例如 `MemoryManager`、`MemoryInput`、`MemoryQuery`、`Namespace` |
| `agent-memory-core` | 默认权限策略、召回编排、关系投影 |
| `agent-memory-spi` | `MemoryStore`、Repository、事务和事件发布接口 |
| `agent-memory-store-memory` | 线程安全的内存实现，适合开发和测试 |
| `agent-memory-store-jdbc` | JDBC 存储、Schema Migration、Outbox、Processed Event |
| `agent-memory-testkit` | 共享存储契约测试 |

业务代码通常只依赖 `MemoryManager`。只有需要替换存储、发布事件或实现数据库适配器时，才直接使用 SPI。

## 3. 核心概念

### 3.1 Namespace

`Namespace` 是所有记忆访问的边界：

```java
Namespace namespace = new Namespace(
        "tenant-a",       // tenantId，必填
        "user-100",       // subjectId，必填
        "agent-1",        // agentId，可选
        "support-group",  // agentGroupId，可选
        "session-001"     // sessionId，可选；存在时必须有 agentId
);
```

建议把一次 Agent 运行的租户、用户、Agent 和 Session 信息固定封装成一个 Namespace，后续所有 remember、recall、relate 都使用同一边界。

### 3.2 MemoryInput 与 MemoryRecord

- `MemoryInput` 是业务侧提交的事实
- `MemoryRecord` 是框架补充 `observedAt`、`status` 后保存的记录

记忆是追加式的：

- 同一个 Namespace 中，同一个 `MemoryId` 和相同内容重复写入：幂等返回原记录
- 同一个 Namespace 中，同一个 `MemoryId` 但内容不同：抛出 `DuplicateMemoryException`

### 3.3 Scope

可用范围：

```text
SESSION < AGENT < AGENT_GROUP < USER < TENANT
```

当前默认权限策略比较保守：

- 写入要求目标记忆属于当前 Session
- 读取必须通过同租户和 Scope 检查
- 跨租户访问直接拒绝

接入初期建议使用 `MemoryScope.SESSION`，确认权限模型后再开放更大范围。

### 3.4 Relation

关系是追加式的，常用关系包括：

| 类型 | 含义 |
| --- | --- |
| `SUPERSEDES` | 新记忆替代旧记忆 |
| `RETRACTS` | 撤回旧记忆 |
| `CONTRADICTS` | 两条记忆互相矛盾 |
| `SUPPORTS` | 一条记忆支持另一条记忆 |
| `DERIVED_FROM` | 一条记忆由另一条记忆派生 |
| `SUMMARIZES` | 一条记忆总结其他记忆 |

`MemoryViewProjector` 会在召回时应用关系：被替代或撤回的记录会从有效视图中排除；未解决的矛盾会标记为 `DISPUTED`。

## 4. 快速接入：内存模式

内存模式适合：

- 单元测试
- 本地调试
- Demo
- 暂时不需要重启后保留数据的 Agent

### 4.1 Maven 依赖

如果项目和本仓库一起构建，可以依赖：

```xml
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-api</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-core</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-store-memory</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

当前工程尚未发布到 Maven Central；外部项目需要先执行 `mvn install`，或者把这些模块纳入同一个 Maven Reactor。

### 4.2 创建 MemoryManager

```java
MemoryManager memoryManager = AgentMemory.builder()
        .inMemory()
        .build();
```

### 4.3 写入记忆

```java
Namespace namespace = new Namespace(
        "tenant-a", "user-100", "agent-1", null, "session-001");

MemoryInput input = new MemoryInput(
        new MemoryId("memory-001"),
        MemoryType.SEMANTIC,
        MemoryScope.SESSION,
        MemoryRecord.LifecycleTier.WORKING,
        new MemoryContent("用户偏好使用中文回答", "text/plain"),
        0.98,                    // confidence
        0.80,                    // importance
        Instant.now(),           // occurredAt
        null,                    // validFrom
        null,                    // validUntil
        Set.of(),                // sourceEvidenceIds
        Set.of(),                // rootEvidenceIds
        0                        // version
);

MemoryRecord saved = memoryManager
        .remember(namespace, input)
        .toCompletableFuture()
        .join();
```

### 4.4 召回记忆

```java
MemoryQuery query = new MemoryQuery(
        namespace,
        Set.of(MemoryScope.SESSION, MemoryScope.AGENT),
        20
);

RecallResult result = memoryManager
        .recall(namespace, query)
        .toCompletableFuture()
        .join();

for (MemoryRecord memory : result.records()) {
    System.out.println(memory.content().value());
}
```

所有公开方法返回 `CompletionStage`。当前内存实现和 JDBC 实现都可以使用 `join()` 做同步调用；在 Web 或异步 Agent 框架中建议继续使用 `thenCompose`、`thenApply` 等异步链。

## 5. 快速接入：JDBC 持久化模式

JDBC 模式适合需要重启后保留数据、事务一致性和 Outbox 事件的场景。

### 5.1 依赖

```xml
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-api</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-core</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-store-memory</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
    <groupId>com.agentmemory</groupId>
    <artifactId>agent-memory-store-jdbc</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

此外，接入方需要自行提供 JDBC Driver 和 `DataSource`。仓库中的 H2 只作为测试依赖，不是 JDBC 模块的生产运行时依赖。

### 5.2 使用 H2 示例

```java
JdbcDataSource dataSource = new JdbcDataSource();
dataSource.setURL("jdbc:h2:file:./data/agent-memory;AUTO_SERVER=TRUE");

JdbcDialect dialect = new H2Dialect();

// 应用启动时执行；迁移具备幂等性
SchemaMigrator.migrate(dataSource, dialect);

MemoryStore store = new JdbcMemoryStore(dataSource, dialect);

MemoryManager memoryManager = AgentMemory.builder()
        .store(store)
        .build();
```

也可以直接构造 `DefaultMemoryManager`：

```java
MemoryManager memoryManager = new DefaultMemoryManager(
        store,
        new DefaultMemoryAccessPolicy(),
        new MemoryViewProjector()
);
```

生产环境建议传入应用统一管理的连接池 `DataSource`。框架本身不会创建连接池、全局连接或后台线程。

### 5.3 启动顺序

```text
创建 DataSource
    -> SchemaMigrator.migrate(dataSource, dialect)
    -> 创建 JdbcMemoryStore
    -> 创建 MemoryManager
    -> 启动业务流量
```

不要在每次请求中执行 Schema Migration，也不要为每次操作创建新的连接池。

## 6. Outbox 接入

`JdbcMemoryStore` 在新增记忆或关系时，会自动生成 `MemoryEvent`，并与原始变更写入同一个 JDBC 事务。

```text
MemoryRecord / MemoryRelation
        |
        +-- memory_record 或 memory_relation
        |
        +-- outbox_event
        |
        +-- 同一个事务提交
```

### 6.1 提供 EventPublisher

框架不绑定 Kafka、RabbitMQ 或其他 Broker。接入方实现 `EventPublisher`：

```java
EventPublisher publisher = message -> {
    MemoryEvent event = message.event();

    // 在这里调用你的消息系统
    // broker.send(event.eventType(), event.payload());

    return CompletableFuture.completedFuture(
            new EventPublisher.PublicationResult(
                    EventPublisher.PublicationResult.Outcome.CONFIRMED));
};
```

只有确认消息已经被 Broker 接受时，才返回 `CONFIRMED`。无法判断是否成功时返回 `UNKNOWN`，不要伪造成功结果。

### 6.2 创建投递服务

```java
JdbcOutboxRepository outbox =
        new JdbcOutboxRepository(dataSource, dialect);

RetryPolicy retryPolicy = new RetryPolicy(
        5,                       // maximumAttempts
        Duration.ofSeconds(1),   // initialDelay
        Duration.ofMinutes(5)     // maximumDelay
);

OutboxDeliveryService delivery = new OutboxDeliveryService(
        dataSource,
        outbox,
        publisher,
        retryPolicy,
        Duration.ofSeconds(30),
        Clock.systemUTC()
);
```

### 6.3 Claim 和投递

```java
List<OutboxMessage> messages = delivery
        .claim("memory-worker-1", 100, Instant.now())
        .toCompletableFuture()
        .join();

for (OutboxMessage message : messages) {
    delivery.deliver(message);
}
```

`claim()` 和 `deliver()` 需要由接入方的调度器、任务系统或 Worker 调用。框架不会自动创建 Scheduler 或线程池。

投递状态说明：

- `PENDING`：等待投递
- `CLAIMED`：已被某个 Worker 租约占用
- `PUBLISHED`：Broker 已确认接收
- `DEAD_LETTER`：达到最大重试次数

过期 claim 会被其他 Worker 重新获取；旧的 claim token 不能确认或修改新租约。

## 7. 消费端幂等

消费方可以使用 `JdbcProcessedEventRepository` 记录 `(consumerId, eventId)`：

```java
JdbcProcessedEventRepository processedEvents =
        new JdbcProcessedEventRepository(dataSource, dialect);
```

消费流程：

```text
收到 OutboxMessage
    -> begin(consumerId, eventId)
        -> true：第一次处理
        -> false：重复消息，跳过业务副作用
    -> 执行业务副作用
    -> markProcessed(...)
```

`begin()`、业务副作用和 `markProcessed()` 应尽量放在同一个业务事务中，保证副作用和处理记录的一致性。

## 8. 自定义接入方式

自定义接入有三种常见级别。

### 8.1 自定义 MemoryStore

如果已有 Redis、文档数据库或其他存储，可以实现 SPI 的 `MemoryStore`：

```java
public interface MemoryStore {
    CompletionStage<MemoryRecord> append(MemoryRecord memory);

    CompletionStage<Optional<MemoryRecord>> get(
            MemoryId id, Namespace namespace);

    CompletionStage<MemoryPage> query(MemoryStoreQuery query);

    CompletionStage<Void> appendRelations(
            Namespace namespace, List<MemoryRelation> relations);

    CompletionStage<List<MemoryRelation>> relations(Namespace namespace);

    CompletionStage<Long> watermark(Namespace namespace);
}
```

实现时必须保持以下语义：

1. 所有读写都必须按完整 Namespace 隔离。
2. 跨租户关系必须拒绝。
3. 相同 ID 和相同规范化内容重复写入必须幂等。
4. 相同 ID 和不同内容必须返回 `MemoryStore.DuplicateMemoryException`。
5. 关系端点不存在时必须拒绝。
6. `query()` 必须支持稳定分页游标。
7. `watermark()` 必须单调递增，用于召回一致性检查。

接入后直接注入默认管理器：

```java
MemoryManager manager = AgentMemory.builder()
        .store(customStore)
        .build();
```

### 8.2 自定义 JDBC 方言

如果要支持 PostgreSQL、MySQL 等数据库，实现 `JdbcDialect` 并提供对应迁移 SQL：

```java
public interface JdbcDialect {
    String placeholder();

    List<String> createSchemaStatements();

    int latestSchemaVersion();

    List<String> migrationStatements(int version);
}
```

需要重点适配：

- 参数占位符
- `CREATE TABLE` 和时间类型
- 迁移版本管理
- 唯一键冲突判断
- 行锁和序列分配语法
- Outbox claim 所需的锁语义

不能只替换 SQL 字符串而改变幂等、租约、事务和租户隔离语义。

### 8.3 自定义 Repository / Transaction

需要精细控制事务时，可使用 SPI 的：

- `MemoryRepository`
- `RelationRepository`
- `OutboxRepository`
- `ProcessedEventRepository`
- `MemoryTransaction`

Repository 方法都显式接收 `MemoryTransaction`。不要在 Repository 内部偷偷开启独立事务，否则记忆、关系、水位和 Outbox 可能无法原子提交。

## 9. 错误处理建议

常见错误及处理方式：

| 错误 | 建议 |
| --- | --- |
| `DuplicateMemoryException` | 检查业务 ID 生成逻辑；不要覆盖旧记忆 |
| `InvalidRelationException` | 确认两个端点存在且属于同一 Namespace |
| `SecurityException` | 检查租户、Agent、Session 和 Scope |
| `JdbcMemoryStoreException` | 查看 cause 中的 SQL 异常和数据库日志 |
| `OutboxException` | 根据状态判断是租约过期、重试、死信还是发布失败 |
| `IncompleteRecallException` | 召回期间有并发写入，重试或降低快照竞争 |

业务层不要把数据库异常直接暴露给 API 客户端；应转换成业务错误码并保留原始 cause 供日志排查。

## 10. 生产接入检查清单

### 基础接入

- [ ] 统一生成并传递 `Namespace`
- [ ] 明确每类记忆的 `MemoryScope`
- [ ] 为每条记忆生成稳定的 `MemoryId`
- [ ] 为证据引用设置 `sourceEvidenceIds` 或 `rootEvidenceIds`
- [ ] 对 `CompletionStage` 进行异常处理

### JDBC

- [ ] 应用启动时完成 Schema Migration
- [ ] 使用连接池管理 `DataSource`
- [ ] 配置数据库备份和恢复
- [ ] 验证租户和 Namespace 查询条件
- [ ] 监控事务失败、冲突写入和分页异常

### Outbox

- [ ] 由应用提供 Broker 客户端和 Worker
- [ ] `CONFIRMED` 只表示 Broker 已确认接收
- [ ] 不确定结果返回 `UNKNOWN`
- [ ] 配置最大重试次数和退避时间
- [ ] 监控 `DEAD_LETTER` 数量
- [ ] 消费端使用 `(consumerId, eventId)` 去重

## 11. 当前版本边界

当前仓库版本内置的是 `H2Dialect`。如果要直接接入 PostgreSQL、MySQL 或生产级数据库，需要补充对应方言、迁移 SQL 和集成测试。

框架当前不包含：

- 向量检索和 Embedding
- LLM 调用
- Kafka/RabbitMQ 客户端
- 连接池
- 调度器和后台 Worker
- Profile 专用存储
- 审计历史和归档系统
- 自动记忆合并或压缩

推荐接入路径：

```text
本地开发：InMemoryMemoryStore
        -> 集成测试：H2 + JdbcMemoryStore
        -> 生产环境：生产 DataSource + 自定义 JdbcDialect + Outbox Worker
```

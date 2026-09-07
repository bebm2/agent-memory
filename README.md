# Agent Memory

Agent Memory 是一个面向 Agent 的结构化记忆基础框架，提供记忆写入、召回、关系投影、访问控制、JDBC 持久化和 Transactional Outbox 能力。

当前版本：`0.1.0-SNAPSHOT`

## 项目解决什么问题

Agent 在运行过程中会产生用户偏好、任务状态、事实、流程、Session 总结等信息。Agent Memory 将这些信息抽象为可隔离、可追溯、可纠正的结构化记忆：

- 按租户、用户、Agent、Agent Group、Session 隔离
- 支持 Session、Agent、Agent Group、User、Tenant 五种记忆范围
- 采用追加式写入，同内容重放幂等，不同内容冲突
- 通过 `SUPERSEDES`、`RETRACTS`、`CONTRADICTS` 等关系生成有效记忆视图
- 支持内存存储和 JDBC 存储
- JDBC 记忆变更与 Outbox 事件在同一个事务中提交
- 提供 claim lease、重试、死信和消费端事件去重

框架不包含 LLM 调用、Embedding、向量检索、消息 Broker 客户端、连接池或后台调度器。

## 模块结构

```text
agent-memory-api
        |
        v
agent-memory-core
        |
        v
agent-memory-spi
        |
        +-- agent-memory-store-memory
        |       +-- InMemoryMemoryStore
        |
        +-- agent-memory-store-jdbc
                +-- JdbcMemoryStore
                +-- Transactional Outbox
                +-- Processed Event Ledger
```

| 模块 | 说明 |
| --- | --- |
| `agent-memory-api` | 对外领域模型和 `MemoryManager` 接口 |
| `agent-memory-core` | 默认权限策略、召回编排和有效视图投影 |
| `agent-memory-spi` | 存储、事务、Repository 和事件发布扩展接口 |
| `agent-memory-store-memory` | 内存实现，适合测试和本地开发 |
| `agent-memory-store-jdbc` | JDBC 存储、迁移、Outbox 和消费去重 |
| `agent-memory-testkit` | 共享存储契约测试 |

## 快速开始

### 1. 构建项目

项目当前是 Maven 多模块工程，使用 Java 17：

```bash
mvn clean test
```

当前版本尚未发布到 Maven Central。外部项目接入前，可以先安装到本地 Maven 仓库：

```bash
mvn install
```

### 2. 内存模式

适合单元测试、Demo 和本地调试。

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

创建管理器：

```java
MemoryManager memoryManager = AgentMemory.builder()
        .inMemory()
        .build();
```

写入和召回：

```java
Namespace namespace = new Namespace(
        "tenant-a", "user-100", "agent-1", null, "session-001");

MemoryInput input = new MemoryInput(
        new MemoryId("memory-001"),
        MemoryType.SEMANTIC,
        MemoryScope.SESSION,
        MemoryRecord.LifecycleTier.WORKING,
        new MemoryContent("用户偏好使用中文回答", "text/plain"),
        0.98,
        0.80,
        Instant.now(),
        null,
        null,
        Set.of(),
        Set.of(),
        0
);

memoryManager.remember(namespace, input)
        .toCompletableFuture()
        .join();

RecallResult result = memoryManager.recall(
                namespace,
                new MemoryQuery(namespace, Set.of(MemoryScope.SESSION), 20))
        .toCompletableFuture()
        .join();
```

### 3. JDBC 模式

JDBC 模式适合需要持久化、事务一致性和 Outbox 事件的场景。接入方提供 `DataSource` 和 JDBC Driver；当前仓库内置的是 `H2Dialect`。

```xml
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
<!-- 示例使用 H2；生产环境替换为实际数据库 Driver -->
<dependency>
    <groupId>com.h2database</groupId>
    <artifactId>h2</artifactId>
    <version>2.2.224</version>
</dependency>
```

启动时执行迁移并创建管理器：

```java
JdbcDataSource dataSource = new JdbcDataSource();
dataSource.setURL("jdbc:h2:file:./data/agent-memory;AUTO_SERVER=TRUE");

JdbcDialect dialect = new H2Dialect();
SchemaMigrator.migrate(dataSource, dialect);

MemoryStore store = new JdbcMemoryStore(dataSource, dialect);
MemoryManager memoryManager = AgentMemory.builder()
        .store(store)
        .build();
```

应用启动顺序是：

```text
DataSource
    -> SchemaMigrator.migrate(...)
    -> JdbcMemoryStore
    -> MemoryManager
    -> Agent 业务流量
```

生产环境应使用应用统一管理的连接池 `DataSource`。框架不会自动创建连接池、线程池或后台 Worker。

## 核心使用原则

### Namespace 是隔离边界

所有记忆读取、关系写入和水位查询都绑定 `Namespace`。跨租户访问会被拒绝，关系端点也不能跨租户或跨 Namespace。

### 记忆是追加式的

相同 `MemoryId` 和相同规范化内容重复写入是幂等操作；相同 ID 写入不同内容会抛出 `DuplicateMemoryException`。需要纠正历史记忆时，使用 `MemoryRelation` 表达 `SUPERSEDES` 或 `RETRACTS`。

### 所有公开调用都是异步接口

`MemoryManager` 和 `MemoryStore` 返回 `CompletionStage`。同步程序可以使用 `toCompletableFuture().join()`，Web 或 Agent 编排程序建议使用异步链处理结果和异常。

### Outbox 由接入方驱动

JDBC Store 会自动写入 Outbox，但不会绑定具体消息系统。接入方需要提供 `EventPublisher`，并主动调用 `OutboxDeliveryService.claim()` 和 `deliver()`。

## 自定义接入

### 自定义存储

已有 Redis、文档数据库或其他存储时，实现 `agent-memory-spi` 中的 `MemoryStore`，然后注入：

```java
MemoryManager memoryManager = AgentMemory.builder()
        .store(customStore)
        .build();
```

自定义实现必须保持租户隔离、Namespace 隔离、幂等写入、冲突检测、稳定分页游标和单调 watermark 语义。

### 自定义数据库方言

需要支持 PostgreSQL、MySQL 等数据库时，实现 `JdbcDialect`，提供占位符、迁移版本和对应 SQL。当前版本直接可用的方言是 `H2Dialect`。

### 自定义事件发布

实现 `EventPublisher` 对接 Kafka、RabbitMQ、HTTP 或内部消息系统。只有 Broker 明确确认接收时才返回 `CONFIRMED`；无法判断结果时返回 `UNKNOWN`。

## 交互图与使用说明

项目提供了一份基于当前源码生成的可交互时序图，展示三条关键链路：

1. **写入记忆**：`DefaultMemoryManager` 进行权限检查，`MemoryStore` 在一个事务中写入记忆、watermark 和 Outbox 事件。
2. **召回快照**：管理器读取前后 watermark、分页记录和关系，确认快照稳定后通过 `MemoryViewProjector` 生成有效视图。
3. **事件投递**：接入方 Worker claim Outbox，`EventPublisher` 发布事件；消费者使用 `ProcessedEventRepository` 防止重复副作用。

打开交互图：

[查看 Agent Memory 交互图](docs/diagrams/agent-memory-interaction.sequence.html)

交互图支持在浏览器中进行缩放、拖拽、搜索、关系追踪和主题切换。图的 Archify 原始规格也保存在这里，便于后续维护或重新生成：

[交互图规格](docs/diagrams/agent-memory-interaction.sequence.json)

推荐按下面的顺序理解和接入：

```text
1. 先用 InMemoryMemoryStore 验证 MemoryManager 调用
2. 再用 H2 + JdbcMemoryStore 验证事务和持久化
3. 生产环境提供 DataSource 和数据库方言
4. 实现 EventPublisher，启动自己的 Outbox Worker
5. 消费端接入 ProcessedEventRepository 做幂等控制
```

## 详细手册

完整的接入、Outbox、消费去重、自定义 Repository、错误处理和生产检查清单，请阅读：

[`docs/agent-memory-integration-guide.md`](docs/agent-memory-integration-guide.md)

## 当前版本边界

- 当前 JDBC 方言为 H2，其他数据库需要补充方言和迁移 SQL
- 尚未发布正式 Maven 坐标
- 不包含向量检索、Embedding 和 LLM 调用
- 不包含消息 Broker 客户端、连接池、调度器和后台 Worker
- 不包含自动记忆合并、Profile 专用存储和归档系统

## 推荐接入路径

```text
本地开发：InMemoryMemoryStore
    -> 集成测试：H2 + JdbcMemoryStore
    -> 生产环境：生产 DataSource + JdbcDialect + Outbox Worker
```

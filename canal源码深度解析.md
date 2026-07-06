# Canal 源码深度解析

> 基于 canal 1.1.9-SNAPSHOT 源码版本（alibaba/canal master 分支）
>
> 本文档深入 canal 源码，剖析其整体架构、模块划分、底层实现原理与关键技术细节。所有架构图、流程图、时序图均以 Mermaid 呈现。

---

## 目录

- [一、Canal 概述](#一canal-概述)
- [二、整体架构](#二整体架构)
- [三、模块依赖与分层](#三模块依赖与分层)
- [四、核心模块详解](#四核心模块详解)
  - [4.1 deployer — 部署与启动](#41-deployer--部署与启动)
  - [4.2 common — 公共基础](#42-common--公共基础)
  - [4.3 instance — 实例容器](#43-instance--实例容器)
  - [4.4 driver — MySQL 协议底层](#44-driver--mysql-协议底层)
  - [4.5 parse — Binlog 解析核心](#45-parse--binlog-解析核心)
  - [4.6 meta — 元数据管理](#46-meta--元数据管理)
  - [4.7 dbsync — 同步基础库](#47-dbsync--同步基础库)
  - [4.8 filter — 过滤器](#48-filter--过滤器)
  - [4.9 sink — 数据下沉](#49-sink--数据下沉)
  - [4.10 store — 环形缓冲区存储](#410-store--环形缓冲区存储)
  - [4.11 protocol — Protobuf 协议](#411-protocol--protobuf-协议)
  - [4.12 server — 服务端](#412-server--服务端)
  - [4.13 client — 客户端](#413-client--客户端)
  - [4.14 connector — MQ 连接器](#414-connector--mq-连接器)
  - [4.15 client-adapter — 客户端适配器](#415-client-adapter--客户端适配器)
  - [4.16 admin — 管理后台](#416-admin--管理后台)
  - [4.17 prometheus — 监控](#417-prometheus--监控)
- [五、核心流程时序](#五核心流程时序)
- [六、关键技术深度剖析](#六关键技术深度剖析)
- [七、部署模式与典型场景](#七部署模式与典型场景)

---

## 一、Canal 概述

**canal [kə'næl]**，译意为水道 / 管道 / 沟渠，是阿里巴巴开源的 **基于 MySQL 数据库增量日志解析，提供增量数据订阅和消费** 的中间件。

### 1.1 背景

早期阿里巴巴因杭州和美国双机房部署存在跨机房同步需求，最初基于业务 trigger 获取增量变更。2010 年起逐步尝试基于数据库日志解析获取增量变更，由此衍生大量增量订阅与消费业务。

### 1.2 工作原理

canal 模拟 MySQL 主从复制协议，伪装成 MySQL slave 向 master 发送 dump 协议，接收并解析 binary log。

```mermaid
graph LR
    subgraph MySQL主备复制
        A[MySQL Master<br/>写入 binary log] -->|推送 binlog events| B[MySQL Slave<br/>拷贝到 relay log]
        B --> C[MySQL Slave<br/>重放 relay log]
    end
```

```mermaid
graph LR
    subgraph Canal工作原理
        M[MySQL Master] -->|1.伪装slave,发送dump| C[Canal]
        C -->|2.接收binlog推送| C
        C -->|3.解析binary log| C
        C -->|4.投递增量数据| Client[业务消费端]
    end
```

### 1.3 典型应用场景

- 数据库镜像、实时备份
- 索引构建和实时维护（拆分异构索引、倒排索引等）
- 业务 cache 刷新
- 带业务逻辑的增量数据处理
- 跨机房数据同步（配合 Otter）
- 多语言客户端消费（Java / Go / C# / Python / PHP / Rust / Node.js）
- 通过 MQ（Kafka / RocketMQ / RabbitMQ / Pulsar）投递异构系统

---

## 二、整体架构

### 2.1 顶层架构图

```mermaid
graph TB
    subgraph 数据源
        MySQL[(MySQL Master<br/>binlog)]
        LocalBinlog[(本地 binlog 文件<br/>离线解析)]
        RDS[(阿里云 RDS<br/>OSS binlog)]
    end

    subgraph Canal Server
        direction TB
        Parser[parse 模块<br/>解析 binlog]
        Sink[sink 模块<br/>事务下沉]
        Store[store 模块<br/>环形缓冲区]
        Meta[meta 模块<br/>位点与订阅管理]
        Driver[driver 模块<br/>MySQL 协议]
        Filter[filter 模块<br/>表/字段过滤]
        DBSync[dbsync 模块<br/>事件模型]
        Protocol[protocol 模块<br/>Protobuf 协议]
        Instance[instance 模块<br/>实例组装]
        Deployer[deployer 模块<br/>启动与生命周期]
        ServerModule[server 模块<br/>Netty/嵌入式服务]
    end

    subgraph 消费端
        Client[client<br/>Java SDK]
        Connector[connector<br/>Kafka/RocketMQ/RabbitMQ/Pulsar]
        Adapter[client-adapter<br/>ES/RDB/HBase/Kudu]
    end

    subgraph 管理与监控
        Admin[admin<br/>WebUI 后台]
        Prom[prometheus<br/>指标暴露]
        ZK[(ZooKeeper<br/>HA 协调)]
    end

    MySQL --> Driver
    LocalBinlog --> Driver
    RDS --> Driver
    Driver --> Parser
    Filter -.过滤.-> Parser
    DBSync -.事件转换.-> Parser
    Parser -->|Entry| Sink
    Sink -->|Event| Store
    Meta -.位点.-> Parser
    Meta -.消费位点.-> Store
    Store --> ServerModule
    Protocol -.编解码.-> ServerModule

    ServerModule --> Client
    ServerModule --> Connector
    Connector --> Adapter
    Client --> Adapter

    Admin -.配置下发.-> Deployer
    Admin -.状态上报.-> Deployer
    Deployer --> Instance
    Instance --> Parser
    Instance --> Sink
    Instance --> Store
    Instance --> Meta

    Prom -.采集.-> Store
    Prom -.采集.-> Parser
    Prom -.采集.-> Sink
    ZK -.主备选举.-> Instance
```

### 2.2 数据流核心链路

```mermaid
graph LR
    A[MySQL binlog] --> B[driver 建立 TCP<br/>+认证+注册slave]
    B --> C[parse 发送 BINLOG_DUMP<br/>接收事件流]
    C --> D[parse 解码 LogEvent<br/>转 Canal Entry]
    D --> E[filter 应用过滤规则]
    E --> F[sink 事务聚合+反压]
    F --> G[store 写入环形缓冲区<br/>更新 putSequence]
    G --> H[server 接收 get 请求]
    H --> I[store 批量返回 Events<br/>更新 getSequence]
    I --> J[client 处理后发送 ACK]
    J --> K[store 更新 ackSequence<br/>清理已确认数据]
    K --> L[meta 持久化消费位点]
```

---

## 三、模块依赖与分层

canal 由 **18 个 Maven 子模块** 组成（`pom.xml` 中声明）：

`common`、`meta`、`dbsync`、`filter`、`driver`、`parse`、`sink`、`store`、`protocol`、`instance`、`server`、`client`、`deployer`、`example`、`prometheus`、`admin`、`client-adapter`、`connector`

### 3.1 模块依赖关系图

```mermaid
graph BT
    Common[common]
    Protocol[protocol]
    Filter[filter]
    Driver[driver]
    DBSync[dbsync]
    Meta[meta]

    Parse[parse]
    Sink[sink]
    Store[store]
    Instance[instance]
    Server[server]
    Client[client]
    Connector[connector]
    Adapter[client-adapter]
    Deployer[deployer]
    Admin[admin]
    Prom[prometheus]
    Example[example]

    Common --> Protocol
    Common --> Filter
    Common --> Driver
    Common --> Meta

    Driver --> DBSync
    DBSync --> Parse
    Filter --> Parse
    Meta --> Parse
    Common --> Parse

    Parse --> Sink
    Store --> Sink
    Protocol --> Store

    Common --> Instance
    Parse --> Instance
    Sink --> Instance
    Store --> Instance
    Meta --> Instance
    Filter --> Instance

    Instance --> Server
    Common --> Server

    Protocol --> Client
    Common --> Client

    Client --> Connector
    Protocol --> Connector

    Client --> Adapter
    Connector --> Adapter

    Server --> Deployer
    Instance --> Deployer
    Client --> Deployer
    Connector --> Deployer

    Admin --> Deployer
    Prom --> Instance
    Prom --> Server

    Client --> Example
```

### 3.2 分层职责

| 层级 | 模块 | 职责 |
|------|------|------|
| **协议层** | `protocol` | protobuf 协议定义、Entry/Header/RowData 数据结构 |
| **通信层** | `driver` | MySQL 客户端协议封装、握手、dump 命令、数据包编解码 |
| **基础层** | `common`、`filter`、`dbsync`、`meta` | 生命周期、异常、过滤、事件模型、位点/表元数据 |
| **核心层** | `parse`、`sink`、`store` | binlog 解析、事务下沉、环形缓冲区存储 |
| **组装层** | `instance` | 将 parser/sink/store/meta 组合为运行实例 |
| **服务层** | `server` | 嵌入式 / Netty 服务端、客户端会话与订阅 |
| **消费层** | `client`、`connector`、`client-adapter` | Java SDK、MQ 投递、异构目标适配器 |
| **运维层** | `deployer`、`admin`、`prometheus` | 启动器、WebUI 后台、Prometheus 监控 |

---

## 四、核心模块详解

### 4.1 deployer — 部署与启动

`deployer` 模块是 canal server 的**启动入口与运行时容器**，负责加载配置、初始化 Spring 容器、管理 CanalInstance 生命周期、与 admin 后台通信。

#### 4.1.1 核心类

| 类 | 职责 |
|----|------|
| `CanalLauncher` | `main()` 入口，加载 `canal.properties`，触发 `CanalStarter` |
| `CanalStarter` | 启动器，初始化 MQ 模式、创建 `CanalController`、添加关闭钩子 |
| `CanalController` | 总控制器，管理所有 CanalInstance 的启动/停止/HA/配置监控 |
| `CanalConstants` | 常量定义（canal.admin.* / canal.auto.scan.* 等） |
| `InstanceConfig` | 实例配置（mode：SPRING / MANAGER） |
| `monitor/InstanceAction` | 实例操作动作（start/stop/reload） |
| `monitor/InstanceConfigMonitor` | 配置监控接口，扫描变更触发 InstanceAction |
| `monitor/ManagerInstanceConfigMonitor` | 从 admin 后台拉取配置（HTTP） |
| `monitor/SpringInstanceConfigMonitor` | 监控本地 `instance.properties` 文件变化 |
| `admin/CanalAdminController` | 实现 `CanalAdmin` 接口，提供 REST 风格管理 API |

#### 4.1.2 启动流程

`CanalLauncher.main()` 的核心逻辑（已对照源码 `CanalLauncher.java:34-120`）：

1. 设置全局未捕获异常处理器
2. 加载 `canal.properties`（支持 `classpath:` 前缀或文件路径）
3. 创建 `CanalStarter`
4. 若配置了 `canal.admin.manager`：
   - 创建 `PlainCanalConfigClient` 连接 admin 后台
   - 调用 `findServer(null)` 拉取服务端配置
   - 合并本地 properties
   - 启动定时任务（默认 5 秒）扫描配置变化（MD5 比对）
   - 配置变更时 `canalStater.stop()` → `setProperties()` → `start()` 重新加载
5. 调用 `canalStater.start()` 进入主流程
6. `runningLatch.await()` 阻塞主线程，JVM 关闭钩子触发 `stop()`

#### 4.1.3 CanalController 启动序列

```mermaid
sequenceDiagram
    participant L as CanalLauncher
    participant S as CanalStarter
    participant C as CanalController
    participant IC as InstanceController
    participant ZK as ZooKeeper
    participant ES as EmbeddedServer
    participant NS as NettyServer
    participant Mon as ConfigMonitor

    L->>S: start(properties)
    S->>C: new CanalController(properties)
    C->>ZK: init zk client
    C->>IC: loadInstanceConfig()
    IC->>IC: 读取 instance 配置<br/>(spring/manager 模式)
    C->>ES: CanalServerWithEmbedded.start()
    C->>NS: CanalServerWithNetty.start()<br/>(可选)
    C->>Mon: InstanceConfigMonitor.start()
    Mon-->>C: 配置变更回调
    C->>C: 启动 HA Controller
    C->>C: 启动 CanalAdminController<br/>(admin 端口 11110)
```

### 4.2 common — 公共基础

提供全局共享的生命周期接口、异常体系、ZK 工具、配置与各类 Utils。

#### 4.2.1 核心组件

- **`CanalLifeCycle`**：生命周期接口，定义 `start()` / `stop()` / `isStart()`
- **`AbstractCanalLifeCycle`**：抽象实现，含 `running` 标志位与线程安全
- **`CanalException` 体系**：`CanalException`、`CanalServerException`、`CanalSinkException`、`CanalStoreException`、`CanalParseException`、`CanalFilterException`、`CanalAlarmException`
- **ZK 工具**：`ZkClientx`（扩展自 zkclient）、`ServerRunningMonitor`（基于临时节点的主备竞争）、`ServerRunningListener`（节点监听回调）
- **Utils**：`AddressUtils`、`FileUtils`、`JsonUtils`、`NamedThreadFactory`、`PropertiesUtils`、`MqUtils` 等

#### 4.2.2 ServerRunningMonitor — HA 基础

`ServerRunningMonitor` 是 canal HA 机制的基石，基于 ZK 临时节点实现单点 master 选举：

```mermaid
stateDiagram-v2
    [*] --> STOPPED
    STOPPED --> STARTING: start()
    STARTING --> MASTER: 创建临时节点成功
    STARTING --> STANDBY: 节点已存在<br/>注册Watcher
    MASTER --> RELEASE: 节点丢失/会话过期
    STANDBY --> MASTER: 收到节点删除事件<br/>重新竞争
    MASTER --> STOPPED: stop()
    STANDBY --> STOPPED: stop()
    RELEASE --> STARTING: 重新竞争
```

回调接口 `ServerRunningListener`：
- `start()`：成为 master 后触发，启动 CanalInstance
- `release()`：失去 master 触发，停止 CanalInstance
- `processActiveEnter()` / `processActiveExit()`：状态变更前后钩子

### 4.3 instance — 实例容器

`instance` 模块负责将 `parser`、`sink`、`store`、`metaManager`、`alarmHandler`、`mqHandler` 等组件组装成一个**完整可运行的 Canal 实例**，对应一个 destination（如 `example`）。

#### 4.3.1 核心接口

```java
public interface CanalInstance extends CanalLifeCycle {
    String getDestination();
    CanalEventParser getEventParser();
    CanalEventSink getEventSink();
    CanalEventStore getEventStore();
    CanalMetaManager getMetaManager();
    CanalAlarmHandler getAlarmHandler();
    CanalMQHandler getMqHandler();
}
```

#### 4.3.2 类层次

```mermaid
classDiagram
    class CanalInstance {
        <<interface>>
        +getDestination()
        +getEventParser()
        +getEventSink()
        +getEventStore()
        +getMetaManager()
        +getAlarmHandler()
        +getMqHandler()
    }
    class AbstractCanalInstance {
        #String destination
        #CanalEventParser parser
        #CanalEventSink sink
        #CanalEventStore store
        #CanalMetaManager metaManager
        #CanalAlarmHandler alarmHandler
        #CanalMQHandler mqHandler
        +start()
        +stop()
    }
    class CanalInstanceWithSpring
    class CanalInstanceWithManager
    class CanalInstanceWithManagerBG

    CanalInstance <|.. AbstractCanalInstance
    AbstractCanalInstance <|-- CanalInstanceWithSpring
    AbstractCanalInstance <|-- CanalInstanceWithManager
    AbstractCanalInstance <|-- CanalInstanceWithManagerBG
```

#### 4.3.3 配置模式

| 模式 | 配置来源 | 实现 | 适用场景 |
|------|---------|------|---------|
| **SPRING** | 本地 `instance.properties` | `CanalInstanceWithSpring` + `SpringInstanceConfigMonitor` | 单机/简单部署 |
| **MANAGER** | admin 后台 | `CanalInstanceWithManager` + `ManagerInstanceConfigMonitor` | 集群/动态管理 |

#### 4.3.4 实例启动顺序

`AbstractCanalInstance.start()` 按依赖顺序启动各组件：

```mermaid
graph TD
    A[metaManager.start<br/>位点管理] --> B[alarmHandler.start<br/>告警]
    B --> C[store.start<br/>环形缓冲区]
    C --> D[sink.start<br/>下沉器]
    D --> E[parser.start<br/>binlog解析]
    E --> F{是否MQ模式}
    F -->|是| G[mqHandler.start<br/>MQ投递]
    F -->|否| H[完成]
    G --> H
```

### 4.4 driver — MySQL 协议底层

`driver` 模块是 MySQL 客户端协议的纯 Java 实现，是 `parse` 模块的基础。

#### 4.4.1 核心类

- **`MysqlConnector`**：管理 TCP 连接、握手认证、SSL、查询执行
- **`PacketManager`**：数据包读写工具
- **命令包**（client → server）：
  - `BinlogDumpCommandPacket`（`COM_BINLOG_DUMP`）
  - `BinlogDumpGTIDCommandPacket`（`COM_BINLOG_DUMP_GTID`）
  - `RegisterSlaveCommandPacket`（`COM_REGISTER_SLAVE`）
  - `QueryCommandPacket`（`COM_QUERY`）
  - `SemiAckCommandPacket`（半同步 ACK）
- **响应包**（server → client）：
  - `HandshakeInitializationPacket`（握手初始化）
  - `OKPacket` / `ErrorPacket`
  - `ResultSetPacket` / `FieldPacket` / `RowDataPacket`

#### 4.4.2 协议交互

```mermaid
sequenceDiagram
    participant C as Canal/MysqlConnector
    participant M as MySQL Master

    C->>M: TCP 连接
    M->>C: HandshakeInitializationPacket<br/>(salt + server capabilities)
    C->>C: 用 salt 加密密码
    C->>M: ClientAuthenticationPacket
    M->>C: OKPacket / ErrorPacket
    C->>M: COM_REGISTER_SLAVE<br/>(server_id, host, port)
    M->>C: OKPacket
    C->>M: COM_BINLOG_DUMP<br/>(binlogfilename, position, server_id)
    Note over C,M: 进入主循环
    M-->>C: binlog event 1 (TABLE_MAP)
    M-->>C: binlog event 2 (WRITE_ROWS)
    M-->>C: binlog event N ...
    Note over C: 解码后传递给 parser
```

### 4.5 parse — Binlog 解析核心

`parse` 模块是 canal 的**心脏**，负责连接 MySQL、接收 binlog 流、解码事件、转换为 Canal Entry 协议对象、写入 sink。

#### 4.5.1 核心类层次

```mermaid
classDiagram
    class CanalEventParser {
        <<interface>>
    }
    class AbstractEventParser {
        #CanalLogPositionManager logPositionManager
        #CanalEventSink sink
        #CanalEventFilter filter
        #AlarmHandler alarmHandler
        -BlockingQueue buffer
        -parseThread
        -heartbeatThread
        +start()
        +stop()
        #beforeStartEvent()
        #afterStopEvent()
    }
    class MysqlEventParser {
        -MysqlConnection connection
        -BinlogParser binlogParser
        -TableMetaTSDB tableMetaTSDB
        #parseEvent()
        #buildParser()
    }
    class LocalBinLogEventParser
    class GroupEventParser

    CanalEventParser <|.. AbstractEventParser
    AbstractEventParser <|-- MysqlEventParser
    AbstractEventParser <|-- LocalBinLogEventParser
    AbstractEventParser <|-- GroupEventParser
```

#### 4.5.2 关键子包

| 子包 | 职责 |
|------|------|
| `inbound/` | 入站连接：`MysqlConnection`、`MysqlBinLogConnection`、`NetworkTimeoutHandler` |
| `ha/` | HA 控制器：`CanalHAController`、基于 ZK 的组 HA 切换 |
| `index/` | 位点索引：`binlog` 文件日志位点、`memory` 位点、`zk` 位点、`meta` 位点 |
| `support/` | 辅助：`BinlogFileQueue`、`MysqlBinLogDump` 代理 |

#### 4.5.3 MysqlConnection 的工作流程

`MysqlConnection.dump()` 的关键步骤：

```java
public void dump(String binlogfilename, Long binlogPosition, SinkFunction func) {
    updateSettings();           // 设置会话参数
    loadBinlogChecksum();        // 读取 binlog_checksum
    loadVersionComment();        // 读取 server version
    sendRegisterSlave();         // 发送 COM_REGISTER_SLAVE
    sendBinlogDump(binlogfilename, binlogPosition); // COM_BINLOG_DUMP
    DirectLogFetcher fetcher = new DirectLogFetcher(connector.getReceiveBufferSize());
    fetcher.start(connector.getChannel());
    LogDecoder decoder = new LogDecoder(LogEvent.UNKNOWN_EVENT, LogEvent.ENUM_END_EVENT);
    while (running) {
        LogEvent event = decoder.decode(fetcher, context);
        if (!func.sink(event)) break;
    }
}
```

#### 4.5.4 完整解析流程

```mermaid
flowchart TD
    A[AbstractEventParser.start] --> B[启动前钩子 beforeStartEvent]
    B --> C[从 logPositionManager 获取<br/>上次位点]
    C --> D{位点存在?}
    D -->|否| E[执行 SHOW MASTER STATUS<br/>获取当前位点]
    D -->|是| F[使用记录位点]
    E --> G[建立 MysqlConnection<br/>认证握手]
    F --> G
    G --> H[发送 COM_REGISTER_SLAVE]
    H --> I{是否启用 GTID?}
    I -->|是| J[发送 COM_BINLOG_DUMP_GTID]
    I -->|否| K[发送 COM_BINLOG_DUMP]
    J --> L[启动消费线程]
    K --> L
    L --> M{收到 LogEvent?}
    M -->|是| N[LogDecoder 解码原始事件]
    N --> O[通过 TableMetaTSDB<br/>处理 DDL/查询表结构]
    O --> P[转换为 Canal Entry]
    P --> Q[应用 CanalEventFilter 过滤]
    Q --> R[EventSink.sink 投递至 sink]
    R --> S[更新 logPositionManager 位点]
    S --> M
    M -->|连接断开| T[触发 reconnect]
    T --> C
    M -->|stop| U[afterStopEvent 收尾]
```

#### 4.5.5 关键特性

- **断点续传**：通过 `CanalLogPositionManager` 持久化位点，重启后从断点继续
- **GTID 支持**：`COM_BINLOG_DUMP_GTID`，适合主备切换场景
- **DDL 与 TSDB**：识别 `QUERY_EVENT` 中的 DDL，通过 `TableMetaTSDB` 版本化表结构
- **心跳机制**：定时线程发送 `COM_PING`，防止连接空闲被断开
- **异常重连**：捕获 IO 异常后自动重连，恢复位点
- **多源支持**：`MysqlEventParser`（在线）、`LocalBinLogEventParser`（离线 binlog 文件）、`GroupEventParser`（多库归并）、阿里云 RDS、MariaDB

#### 4.5.6 HA 切换的一致性保证

```mermaid
sequenceDiagram
    participant A as Canal Instance A
    participant B as Canal Instance B
    participant ZK as ZooKeeper
    participant M as MySQL Master

    A->>ZK: 创建临时节点<br/>/otter/canal/dest/example/running
    ZK-->>A: 成功
    B->>ZK: 创建临时节点
    ZK-->>B: 失败(已存在)
    B->>ZK: 注册 Watcher 监听节点

    A->>M: 发送 BINLOG_DUMP<br/>从位点 P1 开始
    A->>ZK: 周期续约

    Note over A: A 宕机，会话超时
    ZK-->>B: 节点删除通知
    B->>ZK: 再次创建临时节点
    ZK-->>B: 成功(成为新 master)
    B->>ZK: 读取位点 P1
    B->>M: 发送 BINLOG_DUMP<br/>从 P1 续传
```

关键点：位点保存在 ZK 中，主备共享；新 master 从最后确认位点续传，**不丢不重**。

### 4.6 meta — 元数据管理

`meta` 模块负责两类元数据：**消费位点 / 订阅信息** 和 **表结构（TSDB）**。

#### 4.6.1 CanalMetaManager 接口

```java
public interface CanalMetaManager extends CanalLifeCycle {
    void subscribe(ClientIdentity clientIdentity);
    void unsubscribe(ClientIdentity clientIdentity);
    Position getCursor(ClientIdentity clientIdentity);
    void updateCursor(ClientIdentity clientIdentity, Position position);
    ClientIdentity findClientIdentity(String destination, String clientName);
    List<ClientIdentity> listAllClientIdentities(String destination);
    // 批量位点相关
}
```

#### 4.6.2 多种实现

| 实现类 | 持久化介质 | 适用场景 |
|--------|----------|---------|
| `MemoryMetaManager` | 内存 | 仅测试 |
| `FileMixedMetaManager` | 本地文件 | 单机持久化 |
| `ZooKeeperMetaManager` | ZooKeeper | 集群 HA |
| `MixedMetaManager` | 内存 + 文件/ZK 双写 | 兼顾性能与可靠性 |

#### 4.6.3 TableMetaTSDB

`TableMetaTSDB` 是 canal 解决"DDL 后 binlog 仍可正确解析"的关键：

```mermaid
flowchart LR
    A[收到 QUERY_EVENT] --> B{是 DDL?}
    B -->|是| C[Druid SQL Parser<br/>解析 DDL]
    C --> D[更新表结构历史<br/>meta_history 表]
    D --> E[更新当前快照<br/>meta_snapshot 表]
    B -->|否| F[跳过]
    E --> G[后续 ROWS_EVENT]
    G --> H[根据事件 executeTime<br/>查询对应版本表结构]
    H --> I[正确解码行数据]
```

数据库表：`meta_snapshot`（当前表结构）、`meta_history`（历史 DDL 记录），通过 H2 / MySQL 持久化。

### 4.7 dbsync — 同步基础库

提供 binlog 事件的原生模型与底层解码能力，是 `parse` 模块的工具基础。

#### 4.7.1 核心组件

- **`LogFetcher`**：事件获取器
  - `DirectLogFetcher`：从网络流读取（在线同步）
  - `FileLogFetcher`：从本地 binlog 文件读取（离线解析）
- **`LogDecoder`**：解码器，支持所有 MySQL binlog 事件类型，处理 checksum，兼容 MariaDB
- **`LogEvent`**：原生事件抽象
  - 事务事件：`XidEvent`、`GtidEvent`
  - 行事件：`WriteRowsEvent`、`UpdateRowsEvent`、`DeleteRowsEvent`、`RowsEvent`
  - DDL 事件：`QueryEvent`
  - 元数据事件：`TableMapEvent`、`FormatDescriptionEvent`
- **`LogContext`**：解码上下文，维护 `TableMap` 等

#### 4.7.2 事件转换

`dbsync` 将原始 MySQL 事件转为 canal 内部格式：
- 行数据解析、列值提取（含 JSON/BLOB/枚举等类型）
- 表结构关联（依赖 `TableMapEvent`）
- 事务完整性保证（BEGIN / XID 包络）

### 4.8 filter — 过滤器

`filter` 模块提供基于表达式的过滤能力，主要基于阿里开源的 **Aviator** 表达式引擎。

#### 4.8.1 接口与实现

```java
public interface CanalEventFilter<T> {
    boolean filter(T event) throws CanalFilterException;
}
```

主要实现：

| 实现类 | 用途 | 示例 |
|--------|------|------|
| `AviaterRegexFilter` | 正则过滤表名 | `foo\\..*,bar\\..*` |
| `AviaterSimpleFilter` | 简单表名匹配 | `foo.bar,baz.*` |
| `RegexFunction` | Aviator 自定义正则函数 | `regex(pattern, target)` |
| `AviaterELFilter` | EL 表达式过滤 | 字段值判断 |

#### 4.8.2 工作原理

```mermaid
flowchart LR
    A[配置字符串<br/>foo\\..*,bar\\..*] --> B[Aviator 编译表达式]
    B --> C[运行时表名]
    C --> D[执行表达式<br/>regex~pattern,target]
    D --> E{匹配?}
    E -->|是| F[通过]
    E -->|否| G[过滤掉]
```

`AviaterRegexFilter` 利用 Aviator 将规则编译为字节码缓存，**避免每次正则匹配的开销**，是 canal 性能优化的重要一环。

### 4.9 sink — 数据下沉

`sink` 模块是 `parser` 与 `store` 之间的桥接层，负责事务聚合、过滤、反压。

#### 4.9.1 类层次

```mermaid
classDiagram
    class CanalEventSink~T~ {
        <<interface>>
        +sink(event, remoteAddress, destination)
        +interrupt()
    }
    class AbstractCanalEventSink~T~ {
        #CanalEventStore store
        #CanalEventFilter filter
        #AlarmHandler alarmHandler
    }
    class EntryEventSink
    class GroupEventSink
    class HeartBeatEventSink

    CanalEventSink <|.. AbstractCanalEventSink
    AbstractCanalEventSink <|-- EntryEventSink
    AbstractCanalEventSink <|-- GroupEventSink
    AbstractCanalEventSink <|-- HeartBeatEventSink
```

#### 4.9.2 EntryEventSink 核心逻辑

- **`sinkData()`**：处理 Entry 列表，过滤事务条目，转换为内部 `Event`
- **`doSink()`**：实际写入 store，含反压重试
  ```java
  private boolean doSink(List<Event> events) {
      int fullTimes = 0;
      do {
          if (eventStore.tryPut(events)) {
              return true;
          } else {
              applyWait(++fullTimes); // 反压
          }
      } while (running && !Thread.interrupted());
  }
  ```
- **`applyWait()`**：反压策略
  - 前 3 次：`Thread.yield()`
  - 超过 3 次：`LockSupport.parkNanos()`，休眠时间随次数线性增加
  - 记录阻塞时间供监控

#### 4.9.3 GroupEventSink

支持**多库归并**：使用 `GroupBarrier` 协调多个数据源，按序聚合事件，保证事务原子性。适用于多主库同步场景。

#### 4.9.4 事务边界处理

```mermaid
flowchart TD
    A[Entry: TRANSACTIONBEGIN] --> B[开启事务缓冲区]
    B --> C[Entry: ROWDATA × N]
    C --> D{是 TRANSACTIONEND<br/>或 DDL?}
    D -->|否| C
    D -->|是| E[提交整批到 store]
    E --> F[清空缓冲区]
```

事务保证：**同一事务的所有事件要么全部写入 store，要么都不写入**。

### 4.10 store — 环形缓冲区存储

`store` 是 canal 的**核心存储引擎**，基于环形缓冲区（RingBuffer，借鉴 Disruptor 设计）实现高效内存存储。

#### 4.10.1 核心结构

`MemoryEventStoreWithBuffer`（已对照源码 `MemoryEventStoreWithBuffer.java:38-91`）：

```java
private int    bufferSize    = 16 * 1024;   // 必须是 2 的幂
private int    bufferMemUnit = 1024;        // memsize 单位，默认 1KB
private int    indexMask;                  // = bufferSize - 1，用于快速取模
private Event[] entries;                   // 实际存储数组

// 三个序列：put / get / ack
private AtomicLong putSequence = new AtomicLong(INIT_SEQUENCE); // -1
private AtomicLong getSequence = new AtomicLong(INIT_SEQUENCE);
private AtomicLong ackSequence = new AtomicLong(INIT_SEQUENCE);

// 三组对应的 memsize / execTime / tableRows
private AtomicLong putMemSize, getMemSize, ackMemSize;
private AtomicLong putExecTime, getExecTime, ackExecTime;
private AtomicLong putTableRows, getTableRows, ackTableRows;

// 阻塞控制
private ReentrantLock lock = new ReentrantLock();
private Condition     notFull  = lock.newCondition();
private Condition     notEmpty = lock.newCondition();

private BatchMode batchMode = BatchMode.ITEMSIZE;
```

#### 4.10.2 环形缓冲区示意

```mermaid
graph LR
    subgraph RingBuffer
        direction LR
        S0["entries[0]"]
        S1["entries[1]"]
        S2["entries[2]"]
        S3["entries[3]"]
        SN["...<br/>entries[N-1]"]
        S0 --- S1 --- S2 --- S3 --- SN
    end

    P[putSequence<br/>生产者写指针] -.指向.-> S2
    G[getSequence<br/>消费者读指针] -.指向.-> S1
    A[ackSequence<br/>已确认指针] -.指向.-> S0

    style S2 fill:#9f9
    style S1 fill:#ff9
    style S0 fill:#f99
```

- **绿色**：已 ACK，可被覆盖
- **黄色**：已 GET 未 ACK（待确认区，支持回滚）
- **绿色之后**：未读新数据

#### 4.10.3 三大操作

**Put（生产者写入）**：
```java
public void put(List<Event> data) {
    lock.lockInterruptibly();
    try {
        while (!checkFreeSlotAt(putSequence.get() + data.size())) {
            notFull.await(); // 满则等待
        }
        doPut(data);
    } finally { lock.unlock(); }
}

private void doPut(List<Event> data) {
    long current = putSequence.get();
    long end = current + data.size();
    for (long next = current + 1; next <= end; next++) {
        entries[getIndex(next)] = data.get((int)(next - current - 1));
    }
    putSequence.set(end);
    notEmpty.signal(); // 通知消费者
}
```

**Get（消费者批量读取）**：
```java
private Events doGet(Position start, int batchSize) {
    long current = getSequence.get();
    long maxAble = putSequence.get();
    long end = Math.min(current + batchSize, maxAble);
    List<Event> result = new ArrayList<>();
    for (long next = current + 1; next <= end; next++) {
        result.add(entries[getIndex(next)]);
    }
    getSequence.set(end);
    // 标记可 ACK 的事务边界
    return new Events(result, range);
}
```

**Ack（确认消费）**：
```java
public void ack(Position position) {
    cleanUntil(position, -1L);
}

private void cleanUntil(Position position, Long seqId) {
    // 找到匹配位点，更新 ackSequence
    ackSequence.compareAndSet(seq, next);
    ackMemSize.addAndGet(-memsize);
    notFull.signal(); // 通知生产者有空间
}
```

#### 4.10.4 事务语义

```mermaid
graph TD
    A[put 整个事务的 Entry] --> B[写入 RingBuffer]
    B --> C[get 批量读取]
    C --> D{找到事务边界?<br/>TRANSACTIONEND / DDL}
    D -->|否| E[range.ack = null<br/>客户端不可 ACK]
    D -->|是| F[range.ack = position<br/>客户端可 ACK]
    F --> G[客户端处理成功 → ACK]
    G --> H[更新 ackSequence<br/>清理数据]
    G --> I[处理失败 → rollback]
    I --> J[getSequence = ackSequence<br/>数据回退]
```

#### 4.10.5 两个核心不变量

1. `ackSequence ≤ getSequence ≤ putSequence`
2. `get - ack ≤ bufferSize`（防止未确认数据撑爆缓冲）

#### 4.10.6 BatchMode

| 模式 | 含义 | 触发条件 |
|------|------|---------|
| `ITEMSIZE` | 按条数批量 | 默认，`batchSize` 个 Event |
| `MEMSIZE` | 按内存大小批量 | 累计字节达 `batchSize * bufferMemUnit` |

### 4.11 protocol — Protobuf 协议

`protocol` 模块定义了 canal client 与 server 之间的通信协议，以及数据交换的数据结构。

#### 4.11.1 Proto 文件

| 文件 | 内容 |
|------|------|
| `Entry_protocol.proto` | 数据交换：`Entry` / `Header` / `RowChange` / `RowData` / `Column` |
| `Canal_protocol.proto` | 通信协议：`Packet` / `Get` / `Messages` / `ClientAck` / `Subscription` 等 |

#### 4.11.2 Entry 数据结构

```proto
message Entry {
    Header header = 1;
    EntryType entryType = 2;
    bytes storeValue = 3; // 序列化的 RowChange / TransactionBegin / TransactionEnd
}

message Header {
    int64 logfileName = 2;       // binlog 文件名
    int64 logfileOffset = 3;     // 偏移
    string schemaName = 8;
    string tableName = 9;
    EventType eventType = 11;
    int64 executeTime = 6;
    string gtid = 14;
}

message RowChange {
    EventType eventType = 2;
    repeated RowData rowDatas = 12;
    string sql = 13; // DDL 时
}

message RowData {
    repeated Column beforeColumns = 1; // 修改前
    repeated Column afterColumns = 2;  // 修改后
}

message Column {
    int32 sqlType = 1;
    string name = 2;
    bool isKey = 3;
    bytes value = 4;
    bool isNull = 5;
    string mysqlType = 6;
}
```

#### 4.11.3 通信协议

```mermaid
sequenceDiagram
    participant Client
    participant Server

    Client->>Server: Packet{type=HANDSHAKE}
    Server->>Client: Packet{type=HANDSHAKE_RESPONSE}
    Client->>Server: Packet{type=CLIENTAUTH, body=ClientAuth}
    Server->>Client: Packet{type=ACK}

    Client->>Server: Packet{type=SUBSCRIPTION, body=Subscription}
    Server->>Client: Packet{type=ACK}

    loop 拉取
        Client->>Server: Packet{type=GET, body=Get}
        Server->>Client: Packet{type=MESSAGES, body=Messages}
        Client->>Client: 处理
        Client->>Server: Packet{type=CLIENTACK, body=ClientAck}
    end

    Client->>Server: Packet{type=UNSUBSCRIPTION}
    Client->>Server: Packet{type=CLIENTDISCONNECTION}
```

#### 4.11.4 关键枚举

```java
enum EntryType {
    TRANSACTIONBEGIN = 1;
    ROWDATA          = 2;
    TRANSACTIONEND   = 3;
    HEARTBEAT        = 4;
    GTIDLOG          = 5;
}

enum EventType {
    INSERT = 1;  UPDATE = 2;  DELETE = 3;
    CREATE = 4;  ALTER  = 5;  ERASE  = 6;   // DROP
    QUERY  = 7;  TRUNCATE = 8;  RENAME = 9;
    CINDEX = 10; DINDEX = 11;           // CREATE/DROP INDEX
    GTID   = 12;
}
```

#### 4.11.5 设计优势

- **跨语言**：Protobuf 支持 Java / Go / C# / Python 等
- **高效**：二进制紧凑，序列化/反序列化快
- **扩展**：`oneof` / `repeated` 字段便于扩展
- **延迟解析**：`storeValue` 为 bytes，客户端可按需反序列化 `RowChange`，减少无谓开销

### 4.12 server — 服务端

`server` 模块实现 canal 服务端，提供 `embedded` 与 `netty` 两种模式。

#### 4.12.1 核心接口

```java
public interface CanalServer extends CanalLifeCycle {
    void start();
    void stop();
}

public interface CanalService {
    void subscribe(ClientIdentity clientIdentity);
    void unsubscribe(ClientIdentity clientIdentity);
    Message get(ClientIdentity clientIdentity, int batchSize);
    Message get(ClientIdentity clientIdentity, int batchSize, Long timeout, TimeUnit unit);
    void ack(ClientIdentity clientIdentity, long batchId);
    void rollback(ClientIdentity clientIdentity);
}
```

#### 4.12.2 类层次

```mermaid
classDiagram
    class CanalServer {
        <<interface>>
    }
    class CanalService {
        <<interface>>
        +subscribe()
        +get()
        +ack()
        +rollback()
    }
    class CanalServerWithEmbedded
    class CanalServerWithNetty

    CanalServer <|.. CanalServerWithEmbedded
    CanalServer <|.. CanalServerWithNetty
    CanalService <|.. CanalServerWithEmbedded
    CanalServerWithNetty --> CanalServerWithEmbedded : 委托
```

#### 4.12.3 CanalServerWithEmbedded

嵌入式实现，**进程内直接调用**，业务系统可嵌入 canal 作为 SDK：

```java
CanalServerWithEmbedded server = CanalServerWithEmbedded.instance;
server.setCanalInstanceGenerators(...);
server.start();

CanalConnector connector = CanalConnectors.newConnector(...);
connector.connect();
connector.subscribe();
```

内部维护 `Map<String, CanalInstance> canalInstances`，所有 subscribe / get / ack 委托给对应实例的 `EventStore` 与 `MetaManager`。

#### 4.12.4 CanalServerWithNetty

独立部署的网络服务端：
- `NettyServer`：启动 Netty Bootstrap，监听 TCP 端口（默认 11111）
- `SessionHandler`（`ChannelInboundHandlerAdapter`）：处理协议交互
- 协议解码：`FixedHeaderFrameDecoder`（4 字节长度头）+ protobuf body

```mermaid
flowchart LR
    A[Netty Channel] --> B[FixedHeaderFrameDecoder]
    B --> C[PacketHandler 解析 Packet]
    C --> D{type?}
    D -->|HANDSHAKE| E[握手]
    D -->|CLIENTAUTH| F[认证]
    D -->|SUBSCRIPTION| G[CanalService.subscribe]
    D -->|GET| H[CanalService.get]
    D -->|CLIENTACK| I[CanalService.ack]
    D -->|ROLLBACK| J[CanalService.rollback]
    E --> K[封装 Packet 返回]
    F --> K
    G --> K
    H --> K
    I --> K
    J --> K
```

#### 4.12.5 客户端会话处理链路

一次 `get` 请求的服务端完整链路：

```mermaid
sequenceDiagram
    participant C as CanalClient
    participant N as Netty SessionHandler
    participant S as CanalServerWithEmbedded
    participant I as CanalInstance
    participant ES as EventStore
    participant MM as MetaManager

    C->>N: Packet{GET, body=Get}
    N->>N: 解码 Get，构造 ClientIdentity
    N->>S: get(ClientIdentity, batchSize)
    S->>I: 查找 instance
    S->>MM: 校验客户端订阅<br/>获取 cursor
    S->>ES: tryGet(start, batchSize)
    ES-->>S: Events
    S->>MM: updateCursor(newPosition)
    S->>S: 封装 Message{batchId, entries}
    S-->>N: Message
    N->>N: 序列化为 Packet{MESSAGES}
    N-->>C: 返回
```

### 4.13 client — 客户端

`client` 模块提供 Java SDK，封装与服务端的连接、订阅、拉取、ACK。

#### 4.13.1 核心接口

```java
public interface CanalConnector {
    void connect();
    void disconnect();
    boolean checkValid();
    void subscribe(String filter);
    void unsubscribe();
    Message get(int batchSize);
    Message get(int batchSize, long timeout, TimeUnit unit);
    void ack(long batchId);
    void rollback(long batchId);
    void rollback();
}
```

#### 4.13.2 主要实现

| 实现类 | 用途 |
|--------|------|
| `SimpleCanalConnector` | 单节点直连 |
| `ClusterCanalConnector` | 集群访问，支持 failover |
| `RestfulCanalConnector` | HTTP 接口（兼容 admin） |

#### 4.13.3 完整消费流程

```mermaid
sequenceDiagram
    participant App as 业务应用
    participant CC as CanalConnector
    participant S as CanalServer

    App->>CC: CanalConnectors.newSingleConnector(addr, dest, user, pwd)
    App->>CC: connect()
    CC->>S: TCP 连接 + 握手 + 认证
    App->>CC: subscribe(filter)
    CC->>S: SUBSCRIPTION
    S-->>CC: ACK
    loop 持续消费
        App->>CC: get(batchSize, timeout)
        CC->>S: GET
        S-->>CC: MESSAGES
        App->>App: 处理 Message
        alt 处理成功
            App->>CC: ack(batchId)
            CC->>S: CLIENTACK
        else 处理失败
            App->>CC: rollback(batchId)
            CC->>S: ROLLBACK
        end
    end
    App->>CC: unsubscribe()
    App->>CC: disconnect()
```

#### 4.13.4 关键特性

- **NIO SocketChannel** 异步通信
- **自定义协议**：4 字节长度头 + protobuf body
- **重试与 failover**：`ClusterCanalConnector` 在连接失败时自动切换节点
- **心跳**：通过 `soTimeout` / `idleTimeout` 保活
- **批量拉取**：可配置 `batchSize` 与超时
- **延迟反序列化**：`Message` 中的 `Entry` 可按需解析

### 4.14 connector — MQ 连接器

`connector` 模块将 canal 增量数据**投递到外部 MQ 系统**，是 canal 走"消息总线"模式的关键。

#### 4.14.1 模块结构

```
connector/
├── canal-connector-core           # 通用抽象
├── canal-connector-kafka-connector
├── canal-connector-rocketmq-connector
├── canal-connector-rabbitmq-connector
└── canal-connector-pulsarmq-connector
```

#### 4.14.2 核心接口

```java
public interface CanalMQProducer {
    void init(MQProperties properties, String destination);
    void send(MQDestination destination, Message message, Callback callback);
    void stop();
}
```

#### 4.14.3 SPI 扩展

通过 `@SPI` 注解动态加载实现：
- `canal.mq.server` = kafka → 加载 `CanalKafkaProducer`
- `canal.mq.server` = rocketmq → 加载 `CanalRocketMQProducer`
- 等等

#### 4.14.4 投递语义

以 Kafka 为例：

```mermaid
flowchart TD
    A[CanalServer 收到 Event] --> B[CanalMQProducer.send]
    B --> C{动态 topic 路由}
    C --> D[根据 schema/table<br/>计算目标 topic]
    D --> E{分区路由策略}
    E -->|default| F[按 destination hash]
    E -->|pk| G[按主键 hash]
    E -->|table| H[按 schema+table hash]
    F --> I[消息聚合]
    G --> I
    H --> I
    I --> J{是否启用事务?}
    J -->|是| K[单事务单条 MQ 消息]
    J -->|否| L[多 Entry 聚合批量]
    K --> M[KafkaProducer.send 异步]
    L --> M
    M --> N[回调确认 at-least-once]
```

#### 4.14.5 关键特性

- **分区路由**：default / pk / table
- **消息格式**：原始 protobuf / 扁平 JSON
- **批量发送**：线程池并行
- **事务边界**：可配置 1 条 MQ = 1 个 canal Message 或聚合多 Entry
- **HA 集成**：在 server 端作为 sink 集成到 `CanalInstance`

### 4.15 client-adapter — 客户端适配器

`client-adapter` 模块是 canal **数据落地的最后一公里**，将增量数据写入异构目标系统。

#### 4.15.1 模块结构

```
client-adapter/
├── common            # 通用工具与 SPI
├── escore            # ES 核心抽象
├── es/               # ES 适配器（6.x/7.x/8x 子目录）
├── rdb/              # 关系型数据库适配器
├── hbase/            # HBase
├── kudu/             # Kudu
├── phoenix/          # Phoenix
└── launcher/         # 启动器
```

#### 4.15.2 ES 适配器 — 增量同步原理

```mermaid
flowchart LR
    A[Canal Client 拉 Message] --> B[解析 Entry]
    B --> C{EntryType}
    C -->|ROWDATA| D[DML 处理]
    C -->|TRANSACTIONBEGIN/END| E[事务边界]
    D --> F[转换 DML Model]
    F --> G{是 INSERT/UPDATE/DELETE?}
    G -->|INSERT| H[ES IndexRequest]
    G -->|UPDATE| I[ES UpdateRequest]
    G -->|DELETE| J[ES DeleteRequest]
    H --> K[Bulk Processor 批量提交]
    I --> K
    J --> K
    K --> L[ES Cluster]
```

#### 4.15.3 ES 适配器 — 全量 ETL

```mermaid
flowchart TD
    A[触发 ETL 接口] --> B[读取 yml 中的全量 SQL]
    B --> C[源数据库分页查询]
    C --> D[转换为 ES 文档]
    D --> E[ES Bulk API 批量写入]
    E --> F{还有数据?}
    F -->|是| C
    F -->|否| G[完成]
```

#### 4.15.4 Mapping 映射机制

通过 `*.yml` 定义源表到目标索引的映射：

```yaml
dataSourceKey: defaultDS
destination: example
groupId: g1
esMapping:
  _index: customer
  _type: _doc
  _id: id
  sql: "SELECT a.id, a.name, b.city FROM t_user a LEFT JOIN t_address b ON a.addr_id=b.id"
  commitBatch: 3000
  es8x:
    - fieldMappings
```

支持：
- 字段映射、主键配置
- 关联查询（JOIN）
- 嵌套对象、动态字段
- 多索引路由

#### 4.15.5 扩展点

- **`OuterAdapter`** 接口：自定义新目标系统
- **`DmlHandler`**：自定义 DML 处理逻辑
- **配置热加载**：监听 yml 变更自动 reload
- **独立部署**：launcher 支持独立进程或 Spring Boot

### 4.16 admin — 管理后台

`admin` 模块提供 WebUI 化的 canal 配置 / 任务 / 日志管理。

#### 4.16.1 模块结构

```
admin/
├── admin-ui/        # 前端 Vue.js
└── admin-web/       # 后端 Spring Boot
    └── src/main/java/.../admin/
        ├── controller/
        ├── service/
        ├── model/
        ├── common/
        └── protocol/
```

#### 4.16.2 核心 Controller 与 HTTP API

| Controller | 路径 | 关键接口 |
|-----------|------|---------|
| `CanalConfigController` | `/api/{env}/canal` | `GET /config/{clusterId}/{serverId}`、`PUT /config`、`GET /config/template` |
| `CanalInstanceController` | `/api/{env}/canal` | `GET /instances`、`POST /instance`、`PUT /instance/start/{id}/{nodeId}`、`PUT /instance/stop/{id}/{nodeId}`、`GET /instance/log/{id}/{nodeId}`、`GET /active/instances/{serverId}` |
| `NodeServerController` | `/api/{env}` | `GET /nodeServers`、`PUT /nodeServer/start/{id}`、`PUT /nodeServer/stop/{id}`、`GET /nodeServer/log/{id}` |
| `UserController` | `/api/{env}/user` | `POST /user/login`、`GET /user/info`、`PUT /user`、`POST /user/logout` |

#### 4.16.3 数据库表设计

```mermaid
erDiagram
    canal_cluster ||--o{ canal_node_server : contains
    canal_cluster ||--o{ canal_config : "1主配置"
    canal_node_server ||--o{ canal_instance_config : hosts
    canal_node_server ||--o{ canal_config : "节点覆盖配置"
    canal_user ||--o{ canal_user : "自关联(角色)"

    canal_cluster {
        bigint id PK
        varchar name
        varchar zkHosts
        varchar modified_time
    }
    canal_node_server {
        bigint id PK
        bigint cluster_id FK
        varchar name
        varchar ip
        int    admin_port
        int    tcp_port
        int    metric_port
        varchar status
    }
    canal_config {
        bigint id PK
        bigint cluster_id FK
        bigint server_id FK
        varchar name
        longtext content
        varchar content_md5
        varchar status
    }
    canal_instance_config {
        bigint id PK
        bigint cluster_id FK
        bigint server_id FK
        varchar name
        longtext content
        varchar content_md5
        varchar status
    }
    canal_user {
        bigint id PK
        varchar username
        varchar password
        varchar name
        varchar roles
        varchar introduction
        varchar avatar
        datetime creation_date
    }
```

#### 4.16.4 admin-server ↔ canal-server 通信

`CanalAdminController`（在 `deployer` 中）是 canal-server 暴露给 admin 的端点，通过 Netty HTTP 协议在 **11110 端口** 提供服务：

```mermaid
sequenceDiagram
    participant U as Admin UI
    participant W as admin-web<br/>(SpringBoot)
    participant C as PlainCanalConfigClient<br/>(在 canal-server 中)
    participant A as CanalAdminController<br/>(11110 端口)
    participant IC as InstanceConfigMonitor
    participant CC as CanalController

    U->>W: PUT /instance/start/{id}/{nodeId}
    W->>A: HTTP 调用 canal-server:11110
    A->>CC: 启动指定 instance
    CC->>IC: 触发 InstanceAction.start
    IC->>IC: 创建 CanalInstance
    IC-->>A: 成功
    A-->>W: 200 OK
    W-->>U: 操作成功

    Note over C,W: 反向：canal-server 主动拉取
    C->>W: GET /api/canal/config<br/>(MD5 比对)
    W-->>C: 返回最新配置 or 304
```

#### 4.16.5 配置热刷新机制

`ManagerInstanceConfigMonitor` 工作原理：

1. 启动定时任务，**默认每 5 秒**扫描一次
2. 通过 `PlainCanalConfigClient` 从 admin 拉取实例列表 + 配置
3. 对比本地缓存 MD5，判断是否有更新
4. 差异处理：
   - **新增实例** → `start` 动作
   - **配置变更** → `reload`（先 stop 再 start）
   - **已删除实例** → `stop` 动作
5. 维护 `Map<destination, InstanceAction>` 处理动作

#### 4.16.6 用户认证

- Caffeine 缓存用户登录信息，**30 分钟**有效
- 用户名密码登录，返回 token
- 初始管理员：`admin/admin`（密码 SHA-1 加密）

### 4.17 prometheus — 监控

`prometheus` 模块通过 Micrometer 暴露 `/prometheus` 端点，集成 Prometheus + Grafana 监控体系。

#### 4.17.1 模块结构

```
prometheus/src/main/java/.../prometheus/
├── CanalInstanceExports.java
├── InstanceRegistry.java
├── PrometheusProvider.java
├── PrometheusService.java
└── impl/
    ├── EntryCollector.java
    ├── MetaCollector.java
    ├── ParserCollector.java
    ├── SinkCollector.java
    ├── StoreCollector.java
    ├── PrometheusClientInstanceProfiler.java
    └── PrometheusCanalEventDownStreamHandler.java
```

#### 4.17.2 核心 Metrics

| Collector | 指标 | 类型 | 说明 |
|-----------|------|------|------|
| **StoreCollector** | `canal_instance_store_produce_seq` | Counter | 生产事件总数 |
| | `canal_instance_store_consume_seq` | Counter | 消费事件总数 |
| | `canal_instance_store` | Gauge | 当前缓冲区占用 |
| | `canal_instance_store_produce_mem` | Counter | 生产内存字节 |
| | `canal_instance_store_consume_mem` | Counter | 消费内存字节 |
| | `canal_instance_put_delay` | Gauge | put 延迟 |
| | `canal_instance_get_delay` | Gauge | get 延迟 |
| | `canal_instance_ack_delay` | Gauge | ack 延迟 |
| | `canal_instance_put_rows` / `get_rows` / `ack_rows` | Counter | 行数统计 |
| **ParserCollector** | `canal_instance_received_binlog_bytes` | Counter | 接收 binlog 字节 |
| | `canal_instance_parser_mode` | Gauge | 解析模式（并行/串行） |
| | `canal_instance_publish_blocking_time` | Counter | 发布阻塞时间 |
| **SinkCollector** | `canal_instance_sink_blocking_time` | Counter | sink 阻塞时间 |
| **MetaCollector** | `canal_instance_metainfo` | Gauge | 订阅客户端数等 |
| **EntryCollector** | `canal_instance_event_entries` | Counter | Entry 数量按类型 |

#### 4.17.3 集成方式

```mermaid
flowchart LR
    A[CanalInstance.start] --> B[metrics.register instance]
    B --> C[各 Collector<br/>注册到 InstanceRegistry]
    C --> D[CanalInstanceExports<br/>统一暴露]
    D --> E[PrometheusService<br/>HTTPServer 暴露 /prometheus]
    E --> F[Prometheus Server 拉取]
    F --> G[Grafana 展示]

    H[CanalInstance.stop] --> I[metrics.unregister]
    I --> J[各 Collector 清理]
```

所有指标统一带 `destination` 标签，部分附带 `batchMode`、`size` 等额外标签。`DefaultExports.initialize()` 还会暴露 JVM 指标。

---

## 五、核心流程时序

### 5.1 完整启动时序

```mermaid
sequenceDiagram
    autonumber
    participant User
    participant L as CanalLauncher
    participant S as CanalStarter
    participant AC as AdminClient
    participant CC as CanalController
    participant ES as EmbeddedServer
    participant NS as NettyServer
    participant IC as InstanceConfigMonitor
    participant HA as HAController
    participant I as CanalInstance
    participant P as Parser
    participant MM as MetaManager
    participant M as MySQL

    User->>L: java -jar canal.deployer.jar
    L->>L: 加载 canal.properties
    L->>S: new CanalStarter(properties)
    alt 配置了 admin.manager
        L->>AC: new PlainCanalConfigClient
        L->>AC: findServer(null) 拉取主配置
        L->>L: 启动定时扫描<br/>(MD5 比对)
    end
    L->>S: start()
    S->>CC: new CanalController(properties)
    CC->>CC: 初始化 ZkClientx
    CC->>ES: CanalServerWithEmbedded.start()
    CC->>NS: CanalServerWithNetty.start()<br/>监听 11111
    CC->>IC: monitor.start()
    IC->>IC: 扫描实例配置
    loop 每个 destination
        IC->>I: new CanalInstanceWithXxx
        I->>MM: metaManager.start()
        I->>I: store.start()
        I->>I: sink.start()
        I->>P: parser.start()
        P->>MM: 读取位点 cursor
        P->>M: 建立 MysqlConnection<br/>认证 + 注册 slave
        P->>M: 发送 BINLOG_DUMP
        M-->>P: binlog event 流
        P->>P: 解码 + 转 Entry
        P->>I: sink.sink(events)
        I->>I: store.put(events)
    end
    CC->>HA: 启动 HA Controller
    CC->>CC: 启动 CanalAdminController<br/>11110
    L->>L: runningLatch.await()<br/>阻塞主线程
```

### 5.2 Binlog 解析与下沉时序

```mermaid
sequenceDiagram
    autonumber
    participant P as MysqlEventParser
    participant D as DirectLogFetcher
    participant LD as LogDecoder
    participant TSDB as TableMetaTSDB
    participant F as CanalEventFilter
    participant S as EntryEventSink
    participant ST as MemoryEventStore

    P->>D: fetcher.start(channel)
    loop binlog 流
        D->>P: bytes
        P->>LD: decoder.decode(bytes, context)
        LD->>P: LogEvent

        alt QUERY_EVENT + DDL
            P->>TSDB: apply ddl
            TSDB->>TSDB: Druid 解析 DDL
            TSDB->>TSDB: 更新 meta_snapshot / meta_history
        end

        alt ROWS_EVENT
            P->>TSDB: 查询表结构(executeTime)
            TSDB-->>P: TableMeta
            P->>P: 解析行数据
        end

        P->>P: 构建 Canal Entry
        P->>F: filter.filter(entry)
        alt 通过过滤
            P->>S: sink.sink(entry)
            S->>S: 事务聚合
            S->>ST: store.tryPut(events)
            ST-->>S: ok
        else 被过滤
            P->>P: 丢弃
        end
        P->>P: 更新位点
    end
```

### 5.3 客户端消费时序

```mermaid
sequenceDiagram
    autonumber
    participant C as CanalClient
    participant N as Netty SessionHandler
    participant E as CanalServerWithEmbedded
    participant MM as CanalMetaManager
    participant ST as MemoryEventStore

    C->>N: TCP connect
    N->>E: handshake + auth
    E-->>C: ACK

    C->>N: SUBSCRIPTION{destination, clientId, filter}
    N->>E: subscribe(ClientIdentity)
    E->>MM: subscribe 持久化订阅
    E->>MM: getCursor
    E-->>C: ACK

    loop 消费循环
        C->>N: GET{batchSize, timeout}
        N->>E: get(ClientIdentity, batchSize)
        E->>MM: 校验客户端订阅
        E->>ST: tryGet(cursor, batchSize)
        ST->>ST: 计算 end = min(getSeq+batch, putSeq)
        ST->>ST: 读取 entries[getSeq+1 .. end]
        ST->>ST: 标记事务边界 range.ack
        ST->>ST: getSequence.set(end)
        ST-->>E: Events
        E->>MM: updateCursor
        E-->>N: Message{batchId, entries}
        N-->>C: MESSAGES

        C->>C: 业务处理 entries

        alt 成功
            C->>N: CLIENTACK{batchId}
            N->>E: ack(ClientIdentity, batchId)
            E->>ST: ack(range.ack position)
            ST->>ST: ackSequence.set
            ST->>ST: 清理已 ACK 数据
            ST->>ST: notFull.signal
        else 失败
            C->>N: ROLLBACK{batchId}
            N->>E: rollback(ClientIdentity, batchId)
            E->>ST: rollback
            ST->>ST: getSequence = ackSequence
        end
    end
```

### 5.4 HA 主备切换流程

```mermaid
flowchart TD
    A[Master 运行中] --> B[Master 与 ZK 会话超时]
    B --> C[临时节点 /running 释放]
    C --> D[Standby 收到 Watcher 通知]
    D --> E[Standby 重新竞争创建临时节点]
    E --> F{竞争成功?}
    F -->|成功| G[新 Master]
    F -->|失败| H[继续 Standby 监听]
    G --> I[触发 ServerRunningListener.start]
    I --> J[读取 ZK 中最后位点]
    J --> K[从断点续传 binlog]
    H --> D

    style A fill:#9f9
    style G fill:#9f9
    style H fill:#ff9
```

---

## 六、关键技术深度剖析

### 6.1 环形缓冲区实现细节

#### 6.1.1 设计借鉴

canal 的 `MemoryEventStoreWithBuffer` 借鉴了 **LMAX Disruptor** 的设计思想：

| 要素 | Disruptor | Canal |
|------|-----------|-------|
| 槽位 | `entries[]` 数组 | `entries[]` 数组 |
| 序号 | `Sequence`（AtomicLong 增强） | `AtomicLong` |
| 等待策略 | `BlockingStrategy` 多策略 | `ReentrantLock + Condition` |
| 槽位复用 | 槽位覆盖 | 槽位覆盖 |
| 事件预分配 | 是 | 否（运行时 new） |

#### 6.1.2 位运算加速取模

```java
private int getIndex(long seq) {
    return (int) (seq & indexMask); // 等价于 seq % bufferSize
}
```

要求 `bufferSize` 为 2 的幂（启动时 `Integer.bitCount(bufferSize) != 1` 校验），`indexMask = bufferSize - 1`，把取模变为位运算，O(1)。

#### 6.1.3 三序列一致性模型

```
              ackSequence  getSequence  putSequence
                  ↓           ↓            ↓
        ────────────────────────────────────────────► 时间
        |←──已ACK可回收──→|←─未ACK待确认─→|←─未读→|
```

不变量：
1. `ackSequence ≤ getSequence ≤ putSequence` 始终成立
2. `putSequence - getSequence ≤ bufferSize`（防止未消费数据溢出）
3. `getSequence - ackSequence ≤ bufferSize`（防止未确认数据溢出）

#### 6.1.4 反压机制

`EntryEventSink.applyWait(fullTimes)`：
- `fullTimes ≤ 3`：`Thread.yield()`
- `fullTimes > 3`：`LockSupport.parkNanos(waitTime)`
- `waitTime` 随次数线性增长，封顶默认 3 秒
- 阻塞时间累加到 `canal_instance_sink_blocking_time` 监控

#### 6.1.5 性能优势

- 写入/读取 **O(1)** 复杂度
- 数组随机访问、CPU 缓存友好
- 大部分操作基于 `AtomicLong` 无锁
- 仅在阻塞 / 唤醒时进入 `ReentrantLock`
- 单实例吞吐测试可达 **数万 TPS**（参见 canal wiki Performance）

### 6.2 ACK 与事务语义

#### 6.2.1 显式 ACK

客户端**必须**显式发送 ACK 才会推进 `ackSequence`，否则即使 `getSequence` 前进，未 ACK 的数据仍保留在缓冲区（支持 rollback）。

#### 6.2.2 事务边界 ACK

只有事务边界（`TRANSACTIONEND` / `DDL` / `TRANSACTIONBEGIN`）的位点才会被标记为可 ACK：

```java
// doGet 中寻找可 ACK 位点
for (int i = entrys.size() - 1; i >= 0; i--) {
    Event event = entrys.get(i);
    if (TRANSACTIONBEGIN == event.getEntryType()
            || TRANSACTIONEND == event.getEntryType()
            || isDdl(event.getEventType())) {
        range.setAck(CanalEventUtils.createPosition(event));
        break;
    }
}
```

这样保证：**ACK 一个事务边界 = ACK 整个事务的所有 Entry**，事务不会被部分消费。

#### 6.2.3 回滚保证

```java
public void rollback() {
    getSequence.set(ackSequence.get());
    getMemSize.set(ackMemSize.get());
    // 客户端下次 get 会从 ackSequence 重读
}
```

#### 6.2.4 三层"不丢失"保障

```mermaid
graph TD
    A[消费不丢失保障] --> B[1. 显式 ACK 机制<br/>未 ACK 不推进位点]
    A --> C[2. 位点持久化<br/>MetaManager 持久化 cursor]
    A --> D[3. 事务边界 ACK<br/>事务原子性]
    B --> E[崩溃恢复后<br/>从 cursor 续传]
    C --> E
    D --> F[无半事务消费]
```

### 6.3 位点（Position）管理

#### 6.3.1 位点模型

```mermaid
classDiagram
    class Position {
        <<abstract>>
    }
    class LogPosition {
        -LogIdentity identity
        -EntryPosition postion
    }
    class EntryPosition {
        -String journalName
        -Long position
        -Long timestamp
        -String gtid
        -Long serverId
    }
    class LogIdentity {
        -InetSocketAddress sourceAddress
        -Long slaveId
    }

    Position <|-- LogPosition
    LogPosition *-- EntryPosition
    LogPosition *-- LogIdentity
```

#### 6.3.2 位点持久化策略

| 实现类 | 持久化 | 特点 |
|--------|-------|------|
| `MemoryLogPositionManager` | 内存 | 测试用 |
| `FileMixedLogPositionManager` | 本地文件 | 单机持久化 |
| `ZooKeeperLogPositionManager` | ZK | 集群 HA 共享 |
| `MixedLogPositionManager` | 内存 + 文件/ZK | 先内存再异步刷盘，性能与可靠性兼顾 |

#### 6.3.3 位点查询时机

1. Parser 启动时，先从 `logPositionManager` 获取起始位点
2. 若无位点 → `SHOW MASTER STATUS` 获取当前位点
3. 解析过程中实时更新内存位点
4. 定期（默认每秒）异步持久化到文件 / ZK

### 6.4 DDL 与 TSDB

#### 6.4.1 问题

binlog 中的 `ROWS_EVENT` 只包含列值，**不包含列名和类型**。需要预先知道表结构才能正确解析：
- 列顺序、列数
- 列类型（区分 int / char / blob / json）
- 字符集

但表结构会随 DDL 变更，历史 binlog 必须用当时的表结构解析。

#### 6.4.2 TSDB 解决方案

```mermaid
flowchart TD
    A[QUERY_EVENT 含 DDL] --> B[Druid SQL Parser 解析]
    B --> C{DDL 类型?}
    C -->|CREATE TABLE| D[新建表结构快照]
    C -->|ALTER TABLE| E[修改表结构快照]
    C -->|DROP TABLE| F[标记删除]
    D --> G[写入 meta_history<br/>记录 DDL 历史]
    E --> G
    F --> G
    G --> H[更新 meta_snapshot<br/>当前最新快照]

    I[ROWS_EVENT 到达] --> J[根据 executeTime<br/>查询对应版本表结构]
    J --> K[正确解析行数据]
```

#### 6.4.3 双表设计

- **`meta_snapshot`**：当前所有表的最新结构
- **`meta_history`**：DDL 历史记录（含时间、SQL、表名）

通过 H2 / MySQL 持久化，每次 ROWS_EVENT 通过 `executeTime` 查询当时版本的表结构，确保 DDL 变更后**仍能正确解析历史 binlog**。

### 6.5 HA 高可用机制

canal 的 HA 包含两个层级：

#### 6.5.1 Server 级 HA

多个 canal-server 节点对同一 destination **只有一个**处于 master 状态运行：

```mermaid
flowchart LR
    subgraph ZK
        N[/otter/canal/example/running<br/>临时节点/]
    end
    subgraph Canal Server A
        A1[Master<br/>创建节点成功]
    end
    subgraph Canal Server B
        B1[Standby<br/>注册 Watcher]
    end
    A1 -.->|会话保持| N
    B1 -.->|监听| N

    style A1 fill:#9f9
    style B1 fill:#ff9
```

#### 6.5.2 Group HA（多 instance 协同）

`GroupEventParser` + `CanalHAController` 支持**多组协同切换**：例如 A、B 两机房各部署一套，互为备份，避免双机房同时跑同一源数据库造成 binlog 重复消费。

#### 6.5.3 一致性保证

1. 位点保存于 ZK，主备共享
2. 临时节点 + Watcher 实现毫秒级感知
3. 新 master 从最后确认位点续传
4. 旧 master 必须先释放（stop）才能切换

### 6.6 全链路性能优化

| 优化点 | 位置 | 技术 |
|--------|------|------|
| 无锁环形缓冲区 | store | AtomicLong + 数组 |
| 位运算取模 | store | `seq & (size-1)` |
| Aviator 表达式预编译 | filter | 编译为字节码 |
| 批量 put / get | sink / store | 单次事务聚合 |
| NIO Netty | server / client | 异步非阻塞 |
| Protobuf 延迟解析 | protocol | bytes 字段 |
| 异步持久化位点 | meta | 内存先写 + 定时刷盘 |
| MQ 批量发送 | connector | producer batch |
| ES Bulk API | adapter | 批量写入 |
| 异常重连 | parse | 指数退避 |

---

## 七、部署模式与典型场景

### 7.1 三种部署模式

#### 7.1.1 单机模式（Standalone）

```
canal-server (1台)
  └── 多个 CanalInstance
       └── parser → sink → store → netty server → client
```

适合：开发测试、数据量小、消费端单点。

#### 7.1.2 集群模式（Cluster + ZK + admin）

```mermaid
graph TB
    subgraph Admin
        A[canal-admin<br/>WebUI]
    end
    subgraph ZK
        Z[(ZooKeeper 集群)]
    end
    subgraph Canal Server 集群
        S1[canal-server-1<br/>Master: example]
        S2[canal-server-2<br/>Standby: example<br/>Master: other]
        S3[canal-server-3<br/>Standby: other]
    end
    subgraph MySQL
        M[(MySQL Master)]
        M2[(MySQL Slave)]
    end

    A -->|配置下发| S1
    A -->|配置下发| S2
    A -->|配置下发| S3
    S1 <-->|HA 选举| Z
    S2 <-->|HA 选举| Z
    S3 <-->|HA 选举| Z
    S1 --> M
    S2 -.备用.-> M
    S3 -.备用.-> M
```

#### 7.1.3 MQ 模式

```mermaid
graph LR
    M[(MySQL)] --> CS[canal-server]
    CS -->|CanalMQProducer| K[Kafka]
    CS -->|CanalMQProducer| R[RocketMQ]
    CS -->|CanalMQProducer| Rb[RabbitMQ]
    CS -->|CanalMQProducer| P[Pulsar]
    K --> C1[多语言消费者]
    R --> C2[多语言消费者]
    Rb --> C3[多语言消费者]
    P --> C4[多语言消费者]
```

canal 直接将增量数据投递到 MQ，**消费端无需直连 canal**，借 MQ 多语言能力实现异构消费。

### 7.2 典型场景数据流

#### 7.2.1 缓存刷新

```mermaid
graph LR
    A[业务写 MySQL] --> B[MySQL binlog]
    B --> C[canal]
    C --> D[业务消费端]
    D --> E[删除 Redis 缓存]
```

#### 7.2.2 ES 索引实时构建

```mermaid
graph LR
    A[业务写 MySQL] --> B[canal]
    B --> C[client-adapter-es]
    C --> D[Elasticsearch]
```

#### 7.2.3 跨机房数据同步（配合 Otter）

```mermaid
graph LR
    A[杭州 MySQL] --> B[canal 杭州]
    B --> C[Otter 杭州机房]
    C -->|跨机房| D[Otter 美国机房]
    D --> E[canal 美国]
    E --> F[美国 MySQL]
```

### 7.3 关键配置项速查

| 配置 | 文件 | 说明 |
|------|------|------|
| `canal.ip` | canal.properties | 服务监听 IP |
| `canal.port` | canal.properties | Netty TCP 端口（默认 11111） |
| `canal.admin.port` | canal.properties | admin HTTP 端口（默认 11110） |
| `canal.metrics.pull.port` | canal.properties | Prometheus 端口（默认 11112） |
| `canal.zkServers` | canal.properties | ZK 地址（HA 必需） |
| `canal.admin.manager` | canal.properties | admin 后台地址 |
| `canal.mq.server` | canal.properties | MQ 类型（kafka/rocketmq/rabbitmq/pulsarmq） |
| `canal.instance.global.mode` | canal.properties | spring / manager |
| `canal.instance.global.lazy` | canal.properties | 是否懒加载 |
| `canal.instance.memory.buffer.size` | canal.properties | RingBuffer 大小（默认 16384） |
| `canal.instance.memory.buffer.memunit` | canal.properties | 内存单位（默认 1024） |
| `canal.instance.memory.batch.mode` | canal.properties | MEMSIZE / ITEMSIZE |

---

## 八、总结

### 8.1 架构亮点

1. **分层清晰**：协议层 / 基础层 / 核心层 / 服务层 / 消费层 / 运维层各司其职
2. **模块解耦**：18 个 Maven 子模块，依赖单向，可独立测试与扩展
3. **SPI 扩展**：MetaManager / LogPositionManager / MQProducer / OuterAdapter 均可插拔
4. **高可用**：基于 ZK 临时节点的主备切换，毫秒级感知
5. **跨语言**：Protobuf 协议 + MQ 投递，支持 Java/Go/C#/Python/PHP/Rust/Node.js
6. **运维友好**：admin WebUI + Prometheus + Grafana 全栈白屏化

### 8.2 核心创新点

- **环形缓冲区存储**：借鉴 Disruptor，无锁 / 高吞吐 / 事务安全
- **三序列位点模型**：put/get/ack 解耦生产/消费/确认
- **TSDB 表结构版本化**：DDL 变更后仍可正确解析历史 binlog
- **事务边界 ACK**：保证事务原子性消费
- **Group HA**：多机房协同切换

### 8.3 学习路径建议

```mermaid
graph TD
    A[入门: QuickStart] --> B[理解 protocol<br/>Entry/RowData/Message]
    B --> C[研读 store<br/>MemoryEventStoreWithBuffer]
    C --> D[研读 parse<br/>MysqlEventParser/MysqlConnection]
    D --> E[研读 sink<br/>EntryEventSink 事务聚合]
    E --> F[研读 server<br/>CanalServerWithNetty/SessionHandler]
    F --> G[研读 HA<br/>ServerRunningMonitor + ZK]
    G --> H[进阶: admin + connector + adapter]
    H --> I[高级: TSDB / Group HA / MQ 投递]
```

---

**文档说明**：本文档基于 canal 1.1.9-SNAPSHOT 源码（master 分支）分析整理，覆盖 18 个 Maven 模块的实现原理、核心流程、关键技术与典型部署场景。所有图表均使用 Mermaid 绘制，可在支持 Mermaid 的 Markdown 渲染器（GitHub、GitLab、VS Code、Typora 等）中直接查看。

如需深入特定模块或特定问题，可基于本文档的模块索引直接定位到对应源码包路径继续研读。


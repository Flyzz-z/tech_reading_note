<!--
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements.  See the NOTICE file distributed with
 this work for additional information regarding copyright ownership.
 The ASF licenses this file to You under the Apache License, Version 2.0
 (the "License"); you may not use this file except in compliance with
 the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
-->


# Kafka 学习（四） -- 消费组、Consumer 客户端与日志保留

## 1. Consumer Group 与 Offset Commit

### 1.1 要解决的问题

1. 一个 topic 的分区要分给组内多个消费者，每个分区同一时刻只归一个成员。
2. 消费者重启或换人后，要能从上次的进度继续。

**Offset** 是消费进度：某个消费组在某个分区上，下一条要读的 offset。消息读过不会删除，进度必须另存一份。**Commit** 就是消费者把这个进度发给 Group Coordinator，由它写入内部 topic `__consumer_offsets` 持久化，并应用到内存供查询。

### 1.2 分层职责

![消费组架构](images/consumer-group-2-architecture.svg)

| 层 | 角色 | 作用 |
|---|---|---|
| 客户端 | Consumer | 通过 heartbeat 加入组、获得 assignment、commit offset、fetch 消息 |
| broker | **Group Coordinator** | 运行在 broker 内，管理 group membership、assignment、offset 的接收和查询 |
| 存储 | `__consumer_offsets` | 组元数据和 offset 都以日志形式存在这里 |

Group Coordinator 由 `hash(groupId) % __consumer_offsets 分区数` 定位：该分区的 leader 所在的 broker 就是这个组的 Coordinator。消费者向任意 broker 发 `FindCoordinator` 请求即可得到它的地址。

### 1.3 Group Membership：两种协议

要回答的问题：成员变化时，新的 assignment 由谁算、旧成员手里的分区怎么安全交接。有两套协议：

**classic（JoinGroup / SyncGroup）**：Coordinator 只负责聚齐成员和分发结果，assignment 由客户端侧的 group leader 计算。

1. 成员变化（加入、离开、heartbeat 超时、subscription 变化）触发 rebalance，Coordinator 通过 heartbeat 响应通知所有成员重新加入。
2. 每个成员发 `JoinGroup`。Coordinator 等全员到齐后，generation 加一，选出 group leader，把全组的 subscription 发给它。
3. group leader 本地用 assignor 计算 assignment，通过 `SyncGroup` 交给 Coordinator；Coordinator 把每人的那份返回给本人。
4. 组进入稳定状态。

成员在重新加入前要先交出全部分区，第 2 步又要等全员到齐，所以 rebalance 期间全组停止消费。

**consumer（KIP-848，只有 heartbeat）**：assignment 由 Coordinator 计算，成员通过 heartbeat 逐步对齐。

1. 成员 heartbeat 带上 subscription 和自己当前的 member epoch，Coordinator 据此更新组状态。
2. 组状态变化后，Coordinator 用 assignor 算出 target assignment，每个成员对照自己当前持有的分区。
3. 只有需要移动的分区才交接：原 owner 先撤销并在下次 heartbeat 中确认，Coordinator 才把它分给新 owner。其他分区不受影响。
4. 所有成员都与 target assignment 一致后，组稳定。

| | classic | consumer |
|---|---|---|
| 谁算 assignment | group leader（客户端侧） | Coordinator |
| 交互方式 | JoinGroup + SyncGroup，全员同步 | 只用 heartbeat，各成员独立推进 |
| 变化时的影响 | 全组停顿 | 只影响要移动的分区 |

### 1.4 Offset Commit

1. 消费者处理完一批消息，发 `OffsetCommit`，内容是 `(topic, 分区) → 下一条要读的 offset`，同时带上成员身份和 epoch。
2. Coordinator 校验该成员仍在组内、epoch 有效；被替换掉的旧成员在这里被拒绝。
3. 校验通过后，把每个分区的 offset 写成一条记录，追加到 `__consumer_offsets`。
4. 记录追加到日志并应用到内存后，Coordinator 才响应客户端。

读取 offset：消费者启动或拿到新分区后发 `OffsetFetch`，Coordinator 从内存返回已 commit 的 offset。

## 2. Consumer 客户端

一个 Consumer（即一个 `KafkaConsumer` 实例）只属于一个消费组，由 `group.id` 在创建时确定。

### 2.1 整体架构

![Java Consumer 整体架构](images/consumer-client-1-overview.svg)

`KafkaConsumer` 内部有两套实现，由 `group.protocol` 决定：默认 `classic` 对应 `ClassicKafkaConsumer`，`consumer` 对应 `AsyncKafkaConsumer`。这里以后者为主线，它和 1.3 的 consumer 协议配套。`ClassicKafkaConsumer` 没有后台网络线程，请求由调用 `poll` 的线程驱动，只有 heartbeat 用独立线程。

`AsyncKafkaConsumer` 分成两个线程：

| 线程 | 职责 |
|---|---|
| 应用线程 | 调用 `poll`、`commit` 的线程。取消息、投递事件、执行用户代码（rebalance 回调、commit 回调），不碰网络 |
| 后台线程 | `ConsumerNetworkThread` 循环运行：取走应用事件，让各 `RequestManager` 生成请求（Fetch、Commit、Heartbeat、FindCoordinator 等），统一收发网络，结果放进共享结构 |

主链路（编号对应图）：

1. 后台线程发 heartbeat，响应里的分区 assignment 写入 `SubscriptionState`。
2. 后台线程按 assignment 和每个分区的 position，向 partition leader 发 Fetch。
3. Fetch 响应写入 `FetchBuffer`。
4. `poll` 从 `FetchBuffer` 批量取出消息（上限 `max.poll.records`），同时推进 position。
5. commit 被封装成事件交给后台线程，后台线程发 `OffsetCommit` 给 Coordinator。

几个要点：

- Fetch 在后台提前进行，`poll` 只从缓冲区取，不等网络。
- position 在客户端内存里，`poll` 返回消息时推进；committed offset 在 Coordinator，只有 commit 才更新。两者独立，崩溃重启后从 committed offset 重新读。
- 用户代码只能在应用线程执行，所以 `poll` 还要处理后台留下的事（rebalance 回调、commit 回调、错误）。`poll` 间隔超过 `max.poll.interval.ms`，会被踢出组。

### 2.2 共享结构

![Consumer 共享结构](images/consumer-client-2-shared-structures.svg)

两个线程只通过共享结构通信。应用线程到后台线程只有 ApplicationEvent 队列一条；后台线程到应用线程有三条：

- BackgroundEvent 队列：rebalance、错误
- commit 回调队列：commit 完成后要执行的用户回调
- `FetchBuffer`：拉取到的消息

`SubscriptionState` 是唯一两个线程都读写的状态，整体用 `synchronized` 保护。

需要返回结果的事件（如 `commitSync`）带一个 `CompletableFuture`，应用线程投递后在上面等待，后台线程处理完再 complete。

## 3. 日志保留与清理

### 3.1 基本模型

日志只追加，不处理就会无限增长。Kafka 不逐条删消息，而是以 segment 为单位，从日志头部（最老的一端）整段删除。

### 3.2 删除的主路径

1. `LogManager` 每隔 `log.retention.check.interval.ms`（默认 5 分钟）触发一次 `cleanupLogs`，对每个分区调用 `UnifiedLog.deleteOldSegments`。
2. 从最老的 segment 开始，挑出满足任一条件的：
   - 时间：segment 内最大消息时间戳距今超过 `retention.ms`（默认 7 天）。
   - 大小：分区总大小超过 `retention.bytes`（默认 -1，不限制），删到不超为止。
3. 先推进 log start offset，消费者立刻读不到这些数据。
4. segment 文件改名加 `.deleted` 后缀，并从内存中摘除。
5. `kafka-delete-logs` 线程在 `file.delete.delay.ms` 后真正删除文件。

### 3.3 log start offset

log start offset 是分区里当前还能读到的最小 offset。头部 segment 被删后，它前移到剩余第一个 segment 的 base offset，小于它的 offset 对外不可见。

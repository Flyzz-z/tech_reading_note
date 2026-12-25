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

# Kafka 学习（三） -- 元数据管理与分区副本复制

## 1. 元数据管理：KRaft 与 Controller

### 1.1 元数据是什么，谁来管

**元数据**是描述集群状态的数据：有哪些 broker，有哪些 topic 和分区，每个分区的副本在哪些 broker 上、谁是 leader、ISR 是哪些。

早期这些数据放在 ZooKeeper 里。现在由 Kafka 自己管理，分成三个角色：

| 角色 | 作用 |
|---|---|
| **KRaft** | 共识层。把元数据存成一条日志，用 Raft 在多个 controller 节点之间复制，多数派确认后才算提交 |
| **Controller** | 决策层。所有元数据变更都由它决定，写成记录交给 KRaft 提交 |
| **Broker** | 执行层。读取元数据日志，得到最新的集群状态，并据此行动 |

一个节点可以只当 broker，只当 controller，也可以两者都当（由 `process.roles` 决定）。

### 1.2 KRaft：可靠地复制元数据日志

- 元数据保存在一个内部 topic（`__cluster_metadata`）里，只有一个分区，是一条按序追加的日志。
- 所有 controller 节点组成一个 **Raft 集群**（称为 quorum），Raft 的 leader 就是 **active controller**。只有它能往元数据日志里追加记录。
- active controller 故障后，剩余节点通过 Raft 选出新的 leader，元数据日志不会丢已提交的内容。

### 1.3 Controller：决定元数据怎么变

#### 管什么

| 类别 | 内容 |
|---|---|
| topic 与分区 | 创建、删除、扩分区，为分区分配副本 |
| 分区 leader 与 ISR | 为每个分区选 leader；确认 leader 提出的 ISR 变更 |
| broker 管理 | 接收 broker 注册和心跳，判断是否存活；失联的 broker 会被隔离，它上面的 leader 重新选举 |
| 集群设置 | 配置、ACL、配额、功能版本等 |

#### 一次变更的主路径

![元数据管理：KRaft 与 Controller](images/metadata-1-kraft-controller.svg)

图中编号和下面的步骤一一对应：

1. 请求（如创建 topic、broker 心跳、leader 提出的 ISR 变更）发到 active controller。
2. controller 按顺序处理，根据当前元数据状态生成一批元数据记录。
3. 记录写入元数据日志，由 KRaft 复制到多数派，提交。
4. 提交后，controller 才把变更应用到自己的内存状态，并回复请求方。
5. 所有 broker 拉取元数据日志，回放新记录，更新自己内存里的元数据。
6. broker 发现自己负责的分区发生变化（比如成为某分区的 leader），就去执行。

### 1.4 写入侧与读取侧

主路径可以拆成写和读两半：**写只有一个入口（active controller），读有两层（broker 读日志，客户端读 broker）**。

#### 写入侧：谁能改元数据

只有 active controller 能往元数据日志追加记录。改动的来源有三类：

| 来源 | 例子 |
|---|---|
| 管理操作 | 创建或删除 topic、改配置、改 ACL。admin 请求发到 broker，由 broker 转发给 active controller |
| broker 自己上报 | 注册、心跳；partition leader 提出的 ISR 变更（`AlterPartition`） |
| controller 自己判断 | 心跳超时，隔离 broker 并重新选 leader |

写入顺序固定：**controller 生成记录 → KRaft 多数派提交 → 才生效并回复**。

#### 读取侧：谁需要元数据，怎么拿

| 谁 | 什么时候要 | 怎么拿 |
|---|---|---|
| **broker** | 处理每个请求前：我是不是这个分区的 leader？topic 存不存在？有没有 ACL 权限？配额多少？ | 持续拉取元数据日志并回放，得到内存里的 `MetadataImage`；落后太多时先加载快照再追增量 |
| **producer** | 发送前：topic 有几个分区，目标分区的 leader 在哪 | 向任意 broker 发 `Metadata` 请求，结果缓存在本地；拿不到会阻塞，最长 `max.block.ms` |
| **consumer** | 拉取前：分区的 leader 在哪；加入消费组前：coordinator 在哪 | 同上，`Metadata` 请求；coordinator 另有专门请求去找 |

客户端读到的是 **broker 内存里的视图**，不直接读 controller，所以可能略旧。它靠两种方式保持可用：

- 定期刷新（`metadata.max.age.ms`）。
- 请求出错时立即刷新，比如 `NOT_LEADER_OR_FOLLOWER`、`UNKNOWN_TOPIC_OR_PARTITION`。缓存里带着 leader epoch，用来分辨信息新旧。

#### 哪些信息不在这里

- 消息数据：在各分区自己的日志里。
- 消费位点和消费组状态：由 group coordinator 管，存在 `__consumer_offsets`。
- 事务状态：由 transaction coordinator 管，存在 `__transaction_state`。

## 2. 分区副本复制

* 持久性:已提交的消息在 ISR 的所有副本上,单个 broker 的磁盘或机器损坏,数据还在别的副本上。
* 可用性:leader 所在的 broker 宕机后,controller 从 ISR 里选一个副本当新 leader,读写继续,不用等故障机器恢复。

### 2.1 基本模型

- 一个分区有若干副本，分布在不同的 broker 上。
- 其中一个是 **leader**，其余是 **follower**。写入只能发给 leader。
- 读取：**默认从 leader 读**。只有 broker 配置了 `replica.selector.class` 时，consumer 才会定期向 leader 询问更近的 follower，并改从该 follower 读取。
- follower 只做一件事：把 leader 的日志复制到自己本地。

| 概念 | 含义 |
|---|---|
| **LEO**（Log End Offset） | 副本日志的末尾，即下一条要写入的 offset。每个副本各有一个 |
| **HW**（High Watermark） | ISR 各副本 LEO 的最小值 |
| **ISR**（In-Sync Replicas） | leader 加上"跟得上"的 follower |

### 2.2 拉取与推进

复制靠 follower 主动拉取。follower 向 leader 发 Fetch 请求，leader 返回数据，并从请求中得知该 follower 的 LEO，据此把 HW 推进到 ISR 中各副本 LEO 的最小值。新的 HW 会随后续的 Fetch 响应同步给 follower。

### 2.3 分区 leader 的切换

切换由 controller 决定，各 broker 通过回放元数据日志来执行，副本之间不会自己协商。

**触发**：
- broker 失联：controller 收不到心跳，超时后将其隔离，它上面作为 leader 的分区需要重新选举。
- broker 受控关闭：关闭前先通知 controller，把 leader 迁走。
- 优选副本选举：leader迁回优选副本。

**选择**：
- 按副本列表的顺序，选第一个在 ISR 里且可用的副本。
- 选举结果写成元数据记录，leader epoch 加 1，经 KRaft 提交。

**执行**：
1. 各 broker 回放元数据日志，发现某个分区的 leader 变了。
2. 被选中的副本停止拉取，记下"新 epoch 从当前日志末尾开始"，随后开始处理读写。
3. 其他 follower 改向新 leader 拉取，并对齐日志。
4. 旧 leader 如果还活着，同样通过回放日志转为 follower。

### 2.4 leader 切换后的日志对齐

切换时各副本的日志末尾可能不一致。比如三个副本 A、B、C：A 是 leader，写到了 offset 6，B 复制到了 6，C 只复制到 4，所以 HW 是 5，5、6 没有提交。A 下线后，C 当选新 leader，在 offset 5、6 写入了新数据。这时 B 的 5、6 是旧数据，和 C 的 5、6 内容不同，B 与 C 就不一致了。

![leader 切换时日志不一致](images/replication-2-divergence.svg)

已提交的数据不受影响：它在 ISR 的所有副本上，而新 leader 只从 ISR 里选，所以一定有。不一致的只是没提交的尾部，处理办法是让 follower 对照 **leader epoch**（leader 的任期编号，每换一次 leader 加 1，每批数据都带着写入时的 epoch）截断自己的日志：

1. follower 发 Fetch 时，带上自己最后一批数据的 epoch 和要拉取的 offset。
2. 新 leader 发现该 epoch 在自己这里的结束位置，早于 follower 要拉取的 offset，说明日志已经分叉，不返回数据，只告知这个结束位置。
3. follower 截断到该位置，再从那里继续拉取，两边日志恢复一致。

## 3. 消息幂等

**要解决的问题**：producer 发送消息后没收到响应（超时、leader 切换），只能重试。但第一次可能已经写成功了，重试就会写成两份。

**做法**：给每个 batch 编号，broker 靠编号去重。

- producer 启动时向 broker 申请一个 **producer id（PID）**。
- 对每个分区，producer 给发出的 batch 一个递增的**序列号**，batch 里带着 PID 和序列号。
- 分区 leader 记住每个 PID 最近的序列号（保留最近 5 个 batch），收到新 batch 时对照：

| 收到的序列号 | 处理 |
|---|---|
| 正好是期望的下一个 | 正常写入 |
| 已经见过 | 是重试，不重复写，直接返回成功 |
| 跳号 | 中间丢了，返回乱序错误 |

序列号随 batch 一起写进日志，所以会被复制到 follower。leader 切换后，新 leader 有同样的去重信息。

## 4. 事务

**要解决的问题**：一次业务要写多个分区，或者"读消息、处理、写结果、提交消费位点"，要么全部成功，要么全部不可见。

**角色**：

| 角色 | 作用 |
|---|---|
| `transactional.id` | 应用设置的稳定标识，重启后不变，用来认出"同一个 producer" |
| **事务协调器** | 由 `transactional.id` 哈希到内部 topic `__transaction_state` 的某个分区，该分区的 leader 所在的 broker 就是协调器。负责记录事务状态、驱动提交 |
| producer epoch | 同一个 `transactional.id` 用epoch来区分新旧实例 |

**主路径**：
1. 初始化：producer 向协调器登记，拿到 PID 和更大的 epoch，旧实例被隔离。
2. 写数据：每次要写一个新分区，先告知协调器"事务涉及这个分区"；数据照常追加到分区日志，只是标明属于某个事务。
3. 提交或中止：协调器先把"准备提交"写入 `__transaction_state`，这一刻是**提交点**，之后事务一定会完成。
4. 协调器向事务涉及的每个分区的 leader 写一条**控制标记**（commit 或 abort）。标记也是日志里的一条记录，会被复制。
5. 协调器写入"提交完成"。

**消费端**：
- `read_committed`：只读到 LSO（第一个未结束事务的起点），并过滤已中止事务的消息。
- `read_uncommitted`：读到 HW，事务中的消息也能看到。
- 事务长时间不结束，会卡住 `read_committed` 的消费进度。

**要点**：
- 事务数据先照常写入分区日志，可见性靠标记和 LSO 控制，不是缓存起来最后才写。
- 协调器的状态也存成日志（topic: `__transaction_state`），重启或换协调器后靠回放恢复。

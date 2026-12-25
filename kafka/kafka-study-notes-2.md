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

# Kafka 学习（二） -- Broker 消息处理、存储与读取

## 1. 从 KafkaApis 到磁盘：整体架构

![Broker：从 KafkaApis 到磁盘](images/broker-2-storage-architecture.svg)

**整体流程**：请求从 `KafkaApis` 进入，逐层向下：

1. `KafkaApis` 把请求交给 `ReplicaManager`，由它按分区分发到对应的 `Partition`。
2. `Partition` 区分 leader 和 follower，维护 ISR 和 HW，再把读写交给该分区的 `UnifiedLog`。
3. `UnifiedLog` 分配 offset，在内存里维护各条水位线，通过 `LocalLog` 找到要操作的 segment。
4. `LogSegment` 读写 `.log` 和索引文件。

主链路之外还有三个组件：

- `Purgatory`：条件暂时不满足的请求挂在这里，满足后唤醒。
- `ReplicaFetcherManager`：follower 靠它向 leader 拉取数据并写入本地日志。
- `LogManager`：在后台管理 broker 上所有日志，负责过期清理、刷盘和 checkpoint。

**主链路与不变量**：读写共用同一条跨层链路。Follower 的复制也是普通的 Fetch 请求，区别只是 leader 会记下它的 LEO，尝试推进HW。

## 2. 存储结构

![存储结构](images/broker-3-storage-structure.svg)

### 内存对象与磁盘目录

**内存对象**：`UnifiedLog` 持有 `LocalLog`，`LocalLog` 用一个按 baseOffset 排序的 map 管理全部 `LogSegment`，每个 `LogSegment` 持有数据文件和两个索引。

```text
UnifiedLog
 ├─ localLog : LocalLog
 │    └─ segments : LogSegments   // 内部是 ConcurrentSkipListMap<Long, LogSegment>，key 是 baseOffset，有序
 │         └─ LogSegment
 │              ├─ log         : FileRecords          // .log
 │              ├─ offsetIndex : OffsetIndex          // .index
 │              └─ timeIndex   : TimeIndex            // .timeindex
 └─ leaderEpochCache : LeaderEpochFileCache           // leader-epoch-checkpoint
```

**磁盘目录**：每个分区一个目录 `<topic>-<partition>`，每个 segment 对应 `.log`、`.index`、`.timeindex` 三个文件。另有 `leader-epoch-checkpoint`：leader epoch 是分区 leader 的“任期编号”，每次换 leader 加 1，写入的每个 batch 都带着当时的 epoch；该文件记录“epoch → 该 epoch 第一条消息的 offset”。

### 索引与 segment

**稀疏索引**：写 `.log` 时，每累计超过 `index.interval.bytes` 才加一条索引。读取时先查索引，找到不大于目标 offset 的最近一条，再从那个位置在 `.log` 里顺序扫描。

**segment 追加写**：只有最后一个 segment 会被追加，大小达到 `segment.bytes`、存在时间超过 `segment.ms` 或索引写满时，新建下一个；旧 segment 只读，过期清理按整个 segment 删除。

### 内存与缓冲

日志存储层没有自己的写缓冲或读缓存，数据的缓存交给操作系统的 page cache，JVM 堆里不留数据副本。

- **写 `.log`**：请求里的数据已在网络层的内存里，直接用 `FileChannel.write` 写文件，进入 page cache 就返回，不等落盘（何时 fsync 见第 3 节）。
- **读 `.log`**：`LogSegment` 返回的是文件的一个切片，数据没有读进堆；网络层用 `sendfile` 系统调用零拷贝地把这段文件在内核里直接送到 socket。刚写入的数据还在 page cache 里，追着尾部读的 consumer 和 follower 基本不读盘。
- **索引**：`.index`、`.timeindex` 用 mmap 映射，读写索引就是读写 page cache。查找时先只在索引末尾的一小段里二分，因为同步中的读取几乎都落在末尾，那些页常驻内存。

**可能的问题**：上面的“读不读盘、不拷贝”依赖 page cache 和零拷贝，有两种常见情况会让它失效：

- **TLS 破坏零拷贝**：启用 TLS 后，数据必须先读进用户态加密才能发送，`sendfile` 用不上。每次读都多一次从 page cache 到用户态的拷贝，加上加密的 CPU 开销和堆外缓冲的分配，吞吐和延迟都比明文差。
- **其他读挤占追尾读的缓存**：page cache 是所有分区、所有读者共用的。回溯消费、重放历史、重启后追赶的 follower 会把旧 segment 读进 page cache，内存不足时把尾部的热数据挤出去。


## 3. Produce 流程

![Produce 流程](images/broker-4-produce-flow.svg)

**HW 推进与唤醒**：HW 取 leader 和各 ISR 副本 LEO 的最小值。HW 在写入之后、follower 拉取之后、ISR 变化之后推进。HW 越过 `DelayedProduce` 的等待位置，请求完成并返回响应。

**要点**：
- 写入返回只表示数据进了 page cache。fsync 有三种触发：`flush.messages` 按条数同步刷，`flush.ms` 按时间由后台刷，两者默认都是 `Long.MAX_VALUE`，即不刷；另外 segment 滚动时，旧 segment 会被异步刷盘。
- 同一分区的写入在锁内串行执行，offset 连续分配，分区内因此有序。

## 4. Fetch 流程

![Fetch 流程](images/broker-5-fetch-flow.svg)

### 读上界与 LSO

**读上界**：follower 读到 LEO，因为它要复制全部数据；普通 consumer 读到 HW，保证看到的数据已在所有 ISR 副本上；`read_committed` 读到 LSO。

**LSO**（Last Stable Offset）：第一个还没结束（既没提交也没中止）的事务的起点，没有进行中的事务时等于 HW，所以 LSO ≤ HW。被中止事务的消息仍留在日志里，响应会附带已中止事务的列表，由客户端过滤。

### 长轮询：延迟和吞吐的权衡

数据不够 `minBytes` 时，请求挂入 `DelayedFetch`，最多等 `maxWait`，不占 handler 线程，也不用客户端空轮询。`minBytes` 小，数据一到就返回，延迟低但请求多、批次小；调大 `minBytes` 和 `maxWait`，每次返回更多，请求数和 CPU 开销降下来，代价是延迟。

### 读路径的开销

读不拿 `UnifiedLog` 的写锁，读写互不阻塞。handler 线程只做索引查找和定位批次，数据由网络线程用 `sendfile` 发出：page cache 命中时只是内存查找加内核送数据；回溯消费这类读冷数据的请求，读盘发生在网络线程里，会卡住这个线程上的所有连接，包括 Produce。

### 字节上限与配额

**字节上限**：
- 总上限取下面三个值的最小：
    - 请求里的 `fetch.max.bytes`
    - broker 的 `fetch.max.bytes`
    - consumer 配额窗口内还能取的字节数。这一项是为了避免取得过多后必然被限流，consumer 卡住不前进

**配额**：

- consumer 受两项配额限制：
    1. 带宽配额：限制客户端每秒读取的字节数，防止回溯消费占满网卡和磁盘读带宽
    2. 请求配额：限制客户端占用 handler 线程和网络线程的时间比例，防止请求太频繁的客户端挤占处理能力
    3. 超限时返回空响应并带上 `throttleTime`，暂停这条连接，客户端等够时间再来
- follower 不受这两项限制，改走 leader 侧的复制配额，避免 consumer 的限流影响副本同步。

## 5. 杂项

### sendfile 零拷贝原理

把文件的一段内容发到 socket，传统做法是 `read` 进用户缓冲区，再 `write` 到 socket，数据要在内核和用户态之间来回走：

1. `read`：磁盘 → page cache（DMA 拷贝，page cache 命中则省略）→ 用户缓冲区（CPU 拷贝）。
2. `write`：用户缓冲区 → socket 缓冲区（CPU 拷贝）→ 网卡（DMA 拷贝）。

这要两次系统调用、四次用户态与内核态的切换，其中两次 CPU 拷贝只是把数据搬进用户态再搬出来，Broker 并不处理这些数据。

`sendfile(out_fd, in_fd, offset, count)` 让内核一次完成：

1. 数据从磁盘读进 page cache（命中则省略）。
2. 这段数据在 page cache 中的位置和长度登记到 socket 缓冲区，不复制数据本身。
3. 网卡通过 scatter-gather DMA 直接从 page cache 取数据发出。

网卡不支持 scatter-gather 时，第 2 步退化为 page cache 到 socket 缓冲区的一次 CPU 拷贝。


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

# Kafka 学习（一） -- Producer、Broker 网络模型、多级时间轮

## 1. Kafka Producer 架构

![Java Kafka Producer 整体架构](images/producer-1-overview.svg)

### 线程与分区队列

一个 Producer 实例由多个应用线程和一个 Sender 线程组成，二者只通过分区队列交接数据。应用线程调用 send() 时，先等待元数据，再序列化，然后把记录追加到该分区队列的 batch 中，立即返回 Future，不等待网络。每个分区有各自的队列，队列由锁保护；batch 的内存正常大小向 BufferPool 申请，较大则直接申请内存，用尽时 send() 会阻塞。

**分区队列的数据结构**：分区队列不是一个独立的类，而是 `RecordAccumulator` 里的两层映射：先按 topic 找到 `TopicInfo`，再按 `TopicPartition` 找到该分区的 `Deque<ProducerBatch>`。队列元素 `ProducerBatch` 攒多条记录，字节写在它持有的 `MemoryRecordsBuilder` 里，内存缓冲区来自 `BufferPool`。

```text
RecordAccumulator
 └─ topicInfoMap : ConcurrentMap<String, TopicInfo>       // CopyOnWriteMap，key 是 topic
     └─ TopicInfo
         └─ batches : ConcurrentMap<TopicPartition, Deque<ProducerBatch>>   // CopyOnWriteMap
              └─ Deque<ProducerBatch>                      // ArrayDeque，每个分区一个，访问前 synchronized
                   ├─ 队首 ← Sender：peekFirst / pollFirst（ready、drain）
                   └─ 队尾 ← 应用线程：peekLast / addLast（append）
                        └─ ProducerBatch
                             ├─ recordsBuilder : MemoryRecordsBuilder   // 序列化后的字节，底层 ByteBuffer 来自 BufferPool
                             ├─ thunks         : List<Thunk>            // 每条记录一个：回调 + FutureRecordMetadata
                             └─ produceFuture  : ProduceRequestResult   // batch 级 CountDownLatch，完成时一次性放行所有 Future
```

`ConcurrentMap` 使用 `CopyOnWriteMap` 实现，`CopyOnWriteMap` 读不加锁、写时整表复制，适合"分区队列很少新增、但每次 append / ready / drain 都要读"的场景。

### Sender 循环

Sender 是唯一的 I/O 线程，在一个循环里主动从队列拉取数据，每一轮依次做：

1. `ready` 选出有 batch 可发的 broker 节点（batch 已满、`linger.ms` 到期等）。
2. `client.ready` 滤掉连接未就绪的节点。
3. `drain` 把发往同一 broker 的各分区 batch 合成一个请求，每个分区一个，总量不超过 `max.request.size`。
4. `send` 把请求排进对应连接， `poll` 完成网络读写。
6. 响应回来后，由 `completeBatch` 完成 Future、触发回调，失败时决定是否重试。

**唤醒机制**：Sender 平时阻塞在 poll 上。batch 已满、新建了 batch 或缺少元数据时，应用线程会通过 wakeup 叫醒它；没有被唤醒时，Sender 也会在 linger.ms 后自行醒来处理等待的batch等。

### 可靠性

幂等默认开启。drain 时 TransactionManager 给还没有序号的 batch 分配序号，重试沿用原序号，broker 据此去重并保序。可重试的错误会让 batch 重新入队：幂等时按序号插回队列，非幂等放队首。

## 2. Kafka Broker 网络模型

![Broker 网络模型：Reactor + Worker 线程池](images/broker-1-request-pipeline.svg)

### 线程与队列

Broker 把请求的处理拆给三类线程，彼此只通过队列交接。Acceptor 每个 listener 一个，只负责接受连接，并轮询分配给某个 Processor。Processor 是网络线程（`num.network.threads`，默认 3），只做 I/O：读请求、解码、写响应。Handler 是处理线程（`num.io.threads`，默认 8），只做业务：从请求队列取出请求，交给 `KafkaApis.handle` 按 apiKey 分发。Produce、Fetch、Metadata 等所有请求类型都走这条管线。

**关键数据结构**：线程之间的交接点是几个队列，加上一路被带着走的 `Request`。

```text
Acceptor（每个 listener 一个）
 └─ processors : ArrayBuffer<Processor>                   // 轮询选一个，把新连接交给它
 
Processor（网络线程）
 ├─ newConnections : ArrayBlockingQueue<SocketChannel>    // Acceptor → Processor
 ├─ selector       : Selector                             // 管理名下所有连接，读写都发生在 poll 里
 └─ responseQueue  : LinkedBlockingDeque<Response>        // 无界，Handler → Processor，放入后 wakeup
 
RequestChannel（Processor 与 Handler 共用）
 ├─ requestQueue  : ArrayBlockingQueue<BaseRequest>       // 有界，queued.max.requests，默认 500
 ├─ callbackQueue : ArrayBlockingQueue<BaseRequest>       // 异步回调回到处理线程，receiveRequest 优先取；入队时再往 requestQueue 塞 WakeupRequest 唤醒 Handler
 └─ processors    : ConcurrentHashMap<Int, Processor>     // 响应据此找回原 Processor
 
Request
 ├─ processor : int               // 读到它的 Processor 编号
 └─ context   : RequestContext    // connectionId、请求头（apiKey、correlationId）
```

`Request` 贯穿整条路径：`processor` 让响应回到原 Processor，`connectionId` 让 Processor 找到要写的连接。

### 请求的路径

Acceptor 把新连接交给某个 Processor，此后这个连接固定由它处理。Processor 的一轮循环依次是：注册新连接 → 处理新响应 → poll → 处理读完的请求 → 处理写完的响应 → 清理断开和超限的连接。一个请求的完整路径：

1. Processor 在 poll 里读到完整请求，构造 `Request` 放进 `requestQueue`，并 mute 这个连接。
2. Handler 取出请求，交给 `KafkaApis.handle` 处理。
3. 处理完调用 `RequestChannel.sendResponse`，把响应放进原 Processor 的 `responseQueue` 并唤醒它。
4. Processor 下一轮把响应交给 selector，poll 时写出，写完后解除 mute。

**单连接串行与背压**：请求入队后连接被 mute，响应写完才解除（`acks=0` 没有响应，直接解除），所以同一个连接上同一时刻只有一个请求在 broker 内，响应顺序必然等于请求顺序。`requestQueue` 有界，`put` 在队列满时阻塞 Processor，它名下的连接就不再被读，压力沿 队列 → 网络线程 → TCP 缓冲区 → 客户端 逐级传回。

**等待不占线程**：条件暂时不满足的请求（如 `acks=all` 的 Produce）挂进 Purgatory，Handler 立即去处理下一个请求；条件满足或超时后，回调 `sendResponse`，走上面同样的回程。

### 顺序性与批量

**分区顺序性**：同一个 Producer 实例写同一个分区，记录按 `send()` 的先后顺序处理；不同实例之间、不同分区之间没有顺序保证。 网络层面的依据是：同一个分区只有一个 leader，该 Producer 发往它的请求走同一条连接，连接被 mute 后 broker 逐个处理，所以请求按发送顺序被处理。重试可能打乱这个顺序，由幂等 Producer 的序号机制兜底；

**同 broker 的分区共享请求**：Sender 把发往同一个 broker 的各分区 batch 合成一个 `ProduceRequest`，共用一条连接。Handler 对请求里的各分区分别处理，各自成败，最后只返回一个响应。`acks=all` 时整个请求挂在同一个等待项里，所有分区都满足才回复，同一个请求里较慢的分区会拖住其他分区。

## 3. Kafka Purgatory

![Purgatory 整体架构与流程](images/purgatory-1-overview.svg)

**四个位点**：Purgatory 里等待的条件大多是这四个位点的变化。

- **LEO**（Log End Offset）：副本日志的末尾，即下一条要写入的位置。每个副本各有一个，leader 通过 follower 的 Fetch 请求得知它们的 LEO。
- **HW**（High Watermark）：已被 ISR（In-Sync Replicas，与 leader 保持同步的副本集合）内所有副本复制的位置，取各副本 LEO 的最小值。
- **LSO**（Last Stable Offset）：不超过 HW，且不越过尚未结束的事务的位置。
- **LW**（Low Watermark）：所有存活副本日志起始位点（Log Start Offset）的最小值，只在 leader 上计算。

```text
LW ≤ LSO ≤ HW ≤ LEO
 │     │    │     └─ 下一条要写入的位置
 │     │    └─ ISR 内所有副本都已复制，普通 consumer 可见的上界
 │     └─ 不越过未结束的事务，read_committed consumer 可见的上界
 └─ 所有存活副本都还保留的最早位置

Producer 等待：HW 越过本次写入的位置（acks=all）
Consumer 等待：可读数据不足时，等 HW 前进（普通）或 LSO 前进（read_committed）
```

**关键数据结构**：请求被包装成 `DelayedOperation`，同时放进两个结构：按 key 登记的 watcher 队列，和按到期时间组织的时间轮。

```text
DelayedOperationPurgatory<T extends DelayedOperation>
 ├─ watcherLists : List<WatcherList>                       // ArrayList，固定 512 个分片，按 key.hashCode 选片
 │    └─ WatcherList
 │         ├─ watchersByKey : ConcurrentHashMap<DelayedOperationKey, Watchers>
 │         ├─ watchersLock  : ReentrantLock                // 保护 key 的创建、查找和移除
 │         └─ Watchers.operations : ConcurrentLinkedQueue<T>   // 同一个 key 下等待的操作
 ├─ timeoutTimer : SystemTimer                             // 多级时间轮，执行到期任务的是单线程 executor
 └─ expirationReaper : ShutdownableThread                  // 循环 advanceClock(200ms)，并在已完成但仍挂着的操作过多时清理 watcher 队列
 
DelayedOperation extends TimerTask                         // 同一个对象既在 watcher 队列，也在时间轮
 ├─ completed : volatile boolean
 └─ lock      : ReentrantLock                              // 每个操作一把
```

**请求的路径**：Handler 发现请求暂时无法完成时：

1. 创建 `DelayedOperation`，先检查一次条件，不满足就挂进每个 key 的 watcher 队列，再检查一次，防止挂入前后发生的事件被漏掉。
2. 仍未完成，就加入时间轮，Handler 随即去处理下一个请求。
3. 之后由两条路径之一来完成它：
    - 事件路径：分区的 HW、LW、LEO 变化或远程读完成时，按 key 找到等待队列，逐个重新检查条件，满足就完成并发出响应。触发事件的线程就是发出响应的线程：
        - Produce 写入使 LEO 前进，由处理该请求的 Handler 触发，唤醒等数据的 Fetch。
        - Follower 的 Fetch 使 HW 前进，由处理该 Fetch 的 Handler 触发，唤醒等 HW 的 Produce。
    - 超时路径：Reaper 线程等时间轮的桶到期，已到期的任务交给 executor 完成。
4. 两条路径可能同时到达，操作内部加锁复核，保证只有一方完成：把任务从时间轮摘掉，发出响应，所以响应只发一次。

## 4. Kafka 多级时间轮

![多级时间轮的整体架构与流程](images/timingwheel-1-overview.svg)

### 要解决的问题

Purgatory、KRaft 的请求超时、Share Group 的锁超时等场景要同时管理大量定时任务，而且绝大多数任务会在到期前被取消（操作提前完成）。基于堆的 `DelayQueue` 插入是 O(log N)，取消要先线性查找，是 O(N)；时间轮的插入是 O(层数)，取消是 O(1)，更适合"取消远多于到期"的场景。

### 经典的多级时间轮


单层时间轮是一个环形数组加一根指针，指针每个 tick 前进一格，第 i 格存放"还有 i 个 tick 到期"的任务，走到就执行，插入和取消都是 O(1)，但覆盖范围只有 `格数 × tick`。

多级时间轮用几个精度不同的轮子扩大范围：最下层最细，每往上一层，一格等于下层的一整圈。放任务时选能装下它的最细一层；下层指针每走完一圈，上层前进一格，并把这一格里的任务取出，重新放进下层，最终落进最底层，指针走到时执行。插入是 O(层数)，取消仍是 O(1)。经典实现需要一个线程按最细层的 tick 定频推进（`tickMs = 1ms` 就是每 1ms 一次），不管有没有任务。

### Kafka 实现

沿用多级时间轮的分层结构，区别是不再用定频线程推进时钟，改成"桶到期才推进"。

- **桶是最小单位**：一个桶对应一个时间窗 `[窗口起点, 窗口起点 + tickMs)`，同一时间窗的任务共用一个桶。有任务的桶放进所有层共用的 `DelayQueue`，按窗口起点排序。Reaper 线程睡在 `DelayQueue` 上，最早的桶到期才醒来，没有任务时不空转。
- **只有一个逻辑时钟**：记为 `c`，是最近一次取出的桶的窗口起点，只在桶到期时前进。每层只能停在自己的时间窗边界上，所以各层的 `currentTimeMs` 是 `c` 按本层 `tickMs` 向下取整的结果：`curr_l = ⌊c / tickMs_l⌋ × tickMs_l`。例如 `c = 1450` 时，`tickMs` 为 1ms、20ms、400ms 的三层依次是 1450、1440、1200。代码里每层各存一个字段，但始终满足这个关系。`c` 会落后真实时间，但不会超前；落后只影响任务一开始放在哪一层，不影响执行时刻。

任务的处理分三步：

1. **放任务**：到期时刻 = 真实时间 + 延迟，放入后不再变化。从最底层开始判断：已到期就直接执行；落在本层范围内，就放进对应时间窗的桶；超出本层，就交给上一层（按需创建）。每往上一层，一整圈的宽度 `interval` 扩大 n 倍，所以任务总能找到合适的桶。桶第一次有任务，或被新一轮复用、窗口起点变了时，放进 `DelayQueue`。
2. **桶到期**：Reaper 取到最早到期的桶，在写锁内把逻辑时钟推进到它的窗口起点，各层 `curr` 随之更新，并把此刻已到期的其他桶一并 flush。等满 200ms 仍没有桶到期，时钟不动，只做线程关闭检查和 watcher 清理。
3. **处理桶里的任务**：最底层的桶到期，任务直接执行；上层的桶到期，任务重新放置，并且一定落进更低的层。原因是：
    - 第 l 层的桶窗口是 `[w, w + tickMs_l)`，桶内任务满足 `e < w + tickMs_l`；
    - `w` 是 `tickMs_l` 的倍数，也就是下面各层 `tickMs` 的倍数，所以推进到 `w` 后，第 0 到 l 层的 `curr` 都等于 `w`（例如取出 L1 窗口起点为 1440 的桶后，三层依次是 1440、1440、1200）；
    - 上层一格等于下层一整圈，即 `interval_{l−1} = tickMs_l`，所以 `e < curr_{l−1} + interval_{l−1}`，任务属于下一层或更低的层。

    因此任务只会往下走，至多被搬运"层数"次，最终在最底层 1ms 的时间窗里执行。

### 并发安全

涉及三个操作：

- **add**：业务线程提交任务，按到期时刻放进某一层的桶。
- **flush**：Reaper 取到到期的桶后，把桶里的任务逐个取出，重新放置或执行。
- **cancel**：业务线程在任务提前完成时，把任务从所在的桶里摘除。

靠两把锁保护：

- **读写锁保护 `currentTimeMs`**：`add` 持读锁，可以并发；推进时钟和 flush 持写锁，独占。
- **桶锁保护桶里的任务链表**：锁对象就是桶 `TimerTaskList` 本身（`synchronized`）。`add`、`flush`、`cancel` 都要锁桶，同一个桶的链表同一时刻只有一个线程在改。

**cancel 的处理**：大多数任务都会在到期前被取消，`cancel` 很频繁，所以要尽量便宜：不拿读写锁，只锁任务所在的那一个桶。这样它不会被 Reaper 推进时钟、flush 时持有的写锁挡住，只在和 `add` 落进同一个桶时才争用桶锁。做法类似 CAS：

1. 先把任务标记为已取消。
2. 乐观读取任务所在的桶（`volatile` 的 `list` 字段）。
3. 锁住这个桶，复核任务是否还在里面：在就摘除；不在，说明 flush 刚把它重新放置到了其他桶，回到上一步重读，直到任务不在任何桶里。
4. flush 正在把任务从一个桶搬到另一个桶时，任务的 `list` 暂时为 null，`cancel` 读到后会以为已经摘除而提前退出，任务随后被放进新桶，等于没摘掉。此时靠第 1 步的"已取消"标记兜底：新桶到期 flush 时会丢弃已取消的任务，不会执行。

```text
cancel:
  标记任务已取消            // flush 重新放置时会丢弃已取消的任务
  循环:
    b = entry.list            // 乐观读：entry 现在在哪个桶（volatile）
    if b == null: 结束         // 已不在任何桶里
    锁住 b:
      if entry.list == b:     // 复核：期间有没有被 flush 搬走
        摘除                   // 成功
      else:
        什么都不做              // 失败
    // 失败就回到循环开头重读 list，直到 list 为 null
```

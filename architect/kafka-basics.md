# Kafka 基本概念

Apache Kafka 是一个分布式事件流平台，可用于发布、存储和读取事件，以及对事件流进行处理。常见用途包括系统解耦、日志收集和实时数据处理。

## 整体关系

```text
生产者 --> Topic: orders
             分区 0 --> broker 上的副本
             分区 1 --> broker 上的副本
             分区 2 --> broker 上的副本
                  --> 消费者组 A（处理订单）
                  --> 消费者组 B（统计分析）
```

生产者写入主题，消费者从主题读取；不同消费者组可以各自独立消费同一份数据。Kafka 通常不会因为消息被消费就立即删除它，而是按照主题的保留策略清理。

## 集群、Broker 和 Controller

- **集群（Cluster）**：共同提供 Kafka 服务的一组节点。
- **Broker**：接收生产者写入和消费者读取请求，存储主题分区的副本。
- **Controller**：管理集群元数据，例如 broker 和分区副本状态。在 KRaft 模式下，controller 通过多数派维护元数据；三个 controller 通常能容忍一个故障。

一个进程可以同时承担 broker 和 controller 角色，但关键生产环境一般分离部署。旧版本 Kafka 曾使用 ZooKeeper 管理元数据；本文以 KRaft 为背景。

## 事件、Topic 和 Partition

**事件（Event，也称 Record 或 Message）**通常包含 key、value、时间戳和可选的 headers。例如，key 是订单 ID，value 是订单状态变更。Kafka 保存的是字节，应用需要约定序列化和反序列化方式。

**主题（Topic）**是事件的逻辑分类，例如 `orders`。一个主题可由多个生产者写入，也可由多个消费者组读取。

**分区（Partition）**是主题的并行和存储单位。事件追加到某一个分区，Kafka 只保证**同一分区内**的读取顺序，不保证跨分区的全局顺序。默认分区策略通常将相同的非空 key 映射到同一分区；自定义分区器或增加分区数可能改变映射，因此不能无条件依赖这一点。

分区数影响并行度：同一消费者组内，同一分区在同一时刻最多分配给一个消费者；消费者数超过分区数时，多出的消费者可能空闲。

## 副本、Leader 和 ISR

分区可以有多个**副本（Replica）**，通常分布在不同 broker 上。每个分区有一个 **Leader 副本**处理该分区的读写，其他 **Follower 副本**从 Leader 同步数据。副本数为 3 意味着每个分区有三份副本，不是整个主题只有三份消息。

**ISR（In-Sync Replicas）**是与 Leader 保持足够同步的副本集合。Leader 故障时，Kafka 可从合适的同步副本中选出新的 Leader。生产者使用 `acks=all` 且主题配置 `min.insync.replicas=2` 时，ISR 数量不足两份会拒绝写入，以降低数据丢失风险。副本、确认机制与应用处理方式共同决定可靠性，不能简单等同于绝不丢数据。

## Producer

**生产者（Producer）**向主题发送事件。它可以指定 key、选择序列化方式，并通过批量发送和压缩提高吞吐量。

`acks` 控制写入确认：`0` 不等待 broker 确认，`1` 等待 Leader 确认，`all` 等待当前 ISR 确认，并受 `min.insync.replicas` 约束。重试可能引入重复，启用幂等生产者可以避免特定生产者重试造成的重复写入，但不等于任意业务操作都恰好执行一次。

## Consumer、消费者组和 Offset

**消费者（Consumer）**按分区读取事件。使用相同 `group.id` 的消费者构成一个**消费者组**，由组内成员分担分区；不同组维护各自的消费进度。

**Offset** 是事件在某个分区中的位置。消费者组提交的 offset 记录下次应读取的位置；提交 offset 不会删除消息。消费者加入、退出或订阅变化时，分区可能重新分配（rebalance），处理可能短暂停顿。

提交时机影响语义：先处理再提交，失败重试可能重复处理；先提交再处理，失败可能漏处理。实际应用应根据需要设计幂等处理和恢复策略。

多个生产者、分区和消费者组如何配合，可参见[订单示例](./multiple-producers-consumers.md)。

## 数据保留与传递语义

- **保留策略**：Kafka 可按时间或大小清理旧日志；日志压缩（compaction）则按 key 保留最新值用于状态恢复。具体效果取决于主题配置。
- **At-most-once（至多一次）**：可能丢失，但不会因重试重复处理。
- **At-least-once（至少一次）**：通常不丢失，但可能重复处理。
- **Exactly-once（恰好一次）**：需要特定条件和正确配置，例如 Kafka 事务配合 `read_committed` 消费；外部数据库或其他系统的副作用还需要额外协调，不能仅靠 Kafka 自动保证。

## 下一步

可以按照[三节点部署文档](../provision/three-node-kafka.md)创建集群，再观察主题分区、Leader、副本和 ISR。更多细节参见 [Kafka 官方概念介绍](https://kafka.apache.org/44/getting-started/introduction/)和 [Kafka 官方文档](https://kafka.apache.org/documentation/)。

# Kafka 集群管理命令

本文面向[现有 Kubernetes 三节点部署](../provision/three-node-kafka.md)：Kafka 4.4.0、KRaft、namespace `kafka-lab`，三个 Pod 为 `kafka-0`、`kafka-1` 和 `kafka-2`。命令从本机 Bash 或 Git Bash 执行，通过 `kubectl exec` 调用 Kafka 容器内的工具。

> 以下 `demo`、`demo-group` 是示例名称，操作前请确认目标。创建、扩分区、修改配置、重置 offset 和删除主题都会改变集群或数据；先在测试环境练习。

## 1. 准备

每次打开新终端后设置变量：

```bash
NAMESPACE=kafka-lab
KAFKA_POD=kafka-0
BOOTSTRAP=kafka.kafka-lab.svc.cluster.local:9092
```

`BOOTSTRAP` 是集群内地址，由 Pod 内的 Kafka CLI 使用，不能假定本机也能直接访问。客户端连接后还需访问 broker 返回的各个 `advertised.listeners` 地址。

示例显式指定 `-c kafka`，以兼容 Pod 中还有 exporter sidecar 的情况。`MSYS_NO_PATHCONV=1` 防止 Windows Git Bash 将 `/opt/kafka/...` 改写为 Windows 路径；Linux 和 macOS 也可以使用该前缀。

先检查 Kubernetes 资源：

```bash
kubectl -n "$NAMESPACE" get pods -o wide
kubectl -n "$NAMESPACE" get statefulset,service,pvc
kubectl -n "$NAMESPACE" logs "$KAFKA_POD" -c kafka --tail=100
```

如果 `kafka-0` 不可用，可将 `KAFKA_POD` 改为其他正常 Pod。Kafka CLI 支持查看各工具的帮助，例如：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --help
```

## 2. 查看集群和 controller

查看 KRaft 元数据多数派状态：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" describe --status
```

检查 `LeaderId`、`CurrentVoters` 及 follower lag。三节点示例应有三个 voter，且至少两个 controller 存活才能维持多数派。这只能反映元数据多数派，不代表业务分区的 ISR 一定健康。

例如，一次实际查询得到以下输出（集群 ID 以自己的环境为准）：

```text
ClusterId:              CY9mqb_PTPqQynTB3o4mxA
LeaderId:               1
LeaderEpoch:            1
HighWatermark:          1414
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   220
CurrentVoters:          [{"id": 0, "endpoints": ["CONTROLLER://kafka-0.kafka-headless.kafka-lab.svc.cluster.local:9093"]}, {"id": 1, "endpoints": ["CONTROLLER://kafka-1.kafka-headless.kafka-lab.svc.cluster.local:9093"]}, {"id": 2, "endpoints": ["CONTROLLER://kafka-2.kafka-headless.kafka-lab.svc.cluster.local:9093"]}]
CurrentObservers:       []
```

- `LeaderId: 1` 表示 controller 1 是当前元数据 leader，`LeaderEpoch` 是其任期编号。
- `HighWatermark` 是元数据日志的提交水位；`MaxFollowerLag: 0` 表示查询时 follower 的最大元数据日志偏移滞后为零，`MaxFollowerLagTimeMs` 表示时间滞后指标。
- `CurrentVoters` 列出三个 controller，`CurrentObservers` 为空是此组合部署的正常情况。

查看 controller 元数据复制状态，以及 broker 支持的 API：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server "$BOOTSTRAP" describe --replication

MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP"
```

## 3. 管理主题和分区

### 列表与详情

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list

MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --topic demo
```

例如，一次实际查询得到：

```text
Topic: demo  TopicId: oJ3rWBotSDG53kEyXvqklA  PartitionCount: 3  ReplicationFactor: 3  Configs: min.insync.replicas=2
  Topic: demo  Partition: 0  Leader: 2  Replicas: 2,0,1  Isr: 2,0,1  Elr:  LastKnownElr:
  Topic: demo  Partition: 1  Leader: 0  Replicas: 0,1,2  Isr: 0,1,2  Elr:  LastKnownElr:
  Topic: demo  Partition: 2  Leader: 1  Replicas: 1,2,0  Isr: 1,2,0  Elr:  LastKnownElr:
```

- `PartitionCount: 3`：`demo` 有三个分区，编号为 0、1、2；这是主题的分区数，不是整个集群的总分区数。
- `ReplicationFactor: 3`：每个分区有三个副本，因此这个主题共有 9 个分区副本。
- `Leader` 是该分区当前的 leader broker；`Replicas` 列出副本所在的 broker ID。例如分区 0 的 leader 是 broker 2，副本位于 broker 2、0、1。
- `Isr` 是同步副本集合。上例各分区的三个副本均在 ISR 中，这是查询时的状态。

**分区数可以大于 broker 数**，例如三个 broker 可以承载六个分区，每个 broker 可以存放多个不同分区的副本。副本因子则不能大于集群的 broker 数，因为同一分区的多个副本必须分布在不同 broker 上。这里的 broker 是 Kafka 节点（Pod），不一定等同于 Kubernetes 工作节点；多个 Pod 可能位于同一工作节点。

查看欠同步分区和不可用分区；无输出通常表示该次查询没有发现对应问题：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --under-replicated-partitions

MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --describe --unavailable-partitions
```

### 创建主题

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --create --topic demo --partitions 3 --replication-factor 3
```

如果 `demo` 已存在，改用新的测试主题名。这里的 3 是**该主题的分区数**，不要求等于 broker 数；每个分区有 3 个副本，副本因子不能超过可用 broker 数。

### 增加分区

**谨慎操作：不能直接减少分区数。** 增加分区可能改变 key 到分区的映射和同 key 消息的顺序，已有数据不会自动重新分布；新分区被消费者发现前，使用 `auto.offset.reset=latest` 的消费者可能漏读。不要手动修改 Kafka 内部主题的分区数。

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" \
  --alter --topic demo --partitions 6
```

`6` 是**修改后的总数**，不是增加 6 个。修改后重新执行 `--describe --topic demo` 检查。

### 删除主题

**危险：会删除该主题的数据，不能把删除当作清空测试消息的无风险操作。** 先确认主题名称、业务影响及备份，以下仅供测试：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --delete --topic demo
```

## 4. 管理主题配置

查看主题配置：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" \
  --entity-type topics --entity-name demo --describe
```

下面将 `demo` 的 `retention.ms` 设置为一天。**缩短保留时间可能导致已有数据被清理**，不能用于保留业务历史数据的主题：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" \
  --entity-type topics --entity-name demo --alter --add-config retention.ms=86400000
```

恢复为继承 broker 默认值：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-configs.sh --bootstrap-server "$BOOTSTRAP" \
  --entity-type topics --entity-name demo --alter --delete-config retention.ms
```

删除的是主题级覆盖值，不会恢复已经清理的消息。再次执行 `--describe` 验证；主题还可能受保留大小等其他配置影响。

## 5. 检查生产和消费

向测试主题发送消息，输入每行一条，`Ctrl-C` 退出：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec -it "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic demo
```

上面的生产者默认发送不带 key 的消息。Kafka 的默认分区策略可能为了批量发送而将连续消息写入同一个分区，不保证少量消息均匀分布；写入哪个分区由生产者决定，不由消费者决定。

如果 Git Bash 提示 `Unable to use a TTY`，可在交互命令中的 `kubectl` 前加 `winpty`，例如 `MSYS_NO_PATHCONV=1 winpty kubectl ...`；也可在 PowerShell 中运行交互命令。

在另一个终端重新设置第 1 节变量后，从头读取测试消息，`Ctrl-C` 退出：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec -it "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" \
  --topic demo --from-beginning --group demo-group
```

此命令会以 `demo-group` 消费并可能提交该组的 offset，**不要使用业务消费者组做测试**。消息消费后不会立即删除，仍受主题保留策略控制。

## 6. 管理消费者组

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list

MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --describe --group demo-group

MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --describe --group demo-group --members --verbose
```

`CURRENT-OFFSET` 是已提交的下次消费位置，`LOG-END-OFFSET` 是分区末尾位置，`LAG` 大致是两者差值；没有已提交 offset 时可能显示 `-`，不能简单当作 0。`--members --verbose` 显示活跃消费者及其分区分配。

例如，一次实际查询得到以下结果（消费者 ID 和地址因环境而异）：

```text
GROUP       TOPIC  PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID                                           HOST         CLIENT-ID
demo-group  demo   0          2               2               0    console-consumer-cfc3f887-761b-42df-9e6c-65d0eae0acd2 /10.0.25.62  console-consumer
demo-group  demo   1          0               0               0    console-consumer-cfc3f887-761b-42df-9e6c-65d0eae0acd2 /10.0.25.62  console-consumer
demo-group  demo   2          0               0               0    console-consumer-cfc3f887-761b-42df-9e6c-65d0eae0acd2 /10.0.25.62  console-consumer
```

此时分区 0 的末尾 offset 和已提交 offset 都是 2；分区 1、2 的末尾 offset 都是 0。三个分区的 lag 均为 0，表示该组提交的位置在查询时已追上各分区末尾，并不单独证明所有外部业务操作都成功。同一个 `CONSUMER-ID` 出现在三行，表示这三个分区当前都分配给了该消费者。

两条测试消息都进入分区 0 是可能的：默认 console producer 没有设置 key，无 key 消息不会保证逐条轮流进入不同分区。若以订单 ID 等业务标识作为 key，在分区策略和分区数不变时，同一 key 通常会进入同一分区；不同 key 仍可能进入同一个分区。

### 重置 offset

**危险：重置到最早位置会重新处理仍保留的消息，可能产生重复业务操作。** 先停止该组所有消费者，确认目标组和主题、消息保留情况，以及业务处理具有适当的幂等或去重机制。先预览：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --group demo-group --topic demo --reset-offsets --to-earliest --dry-run
```

确认预览无误且消费组仍无活跃成员后，才执行：

```bash
MSYS_NO_PATHCONV=1 kubectl -n "$NAMESPACE" exec "$KAFKA_POD" -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --group demo-group --topic demo --reset-offsets --to-earliest --execute
```

之后用 `--describe --group demo-group` 核对，再按需启动消费者。`--to-earliest` 只能回到仍被保留的最早 offset，无法恢复已删除的数据。

## 7. 日常维护和排障

- 先看 Pod、PVC、事件和 `kubectl logs`；再看 controller 状态、不可用和欠同步分区、消费者 lag。监控接入见 [Kafka 监控](../monitor/README.md)。
- 计划维护前确认 controller 多数派和 ISR 正常，一次只维护一个节点；等待节点恢复、ISR 追平并核对业务状态后再处理下一个。
- 此部署使用静态 controller quorum，不能仅通过改变 StatefulSet 副本数来增删 controller；副本迁移、扩缩容和恢复应先制定专门方案。
- **不要删除 PVC、重新格式化存储或更换集群 ID 来重启或排障**。PVC 丢失可能导致永久数据丢失；操作前先制定恢复计划。
- 如果启用了 TLS/SASL 和 ACL，上述明文示例需增加相应的客户端配置及权限。不同工具的参数请查看各自 `--help`。

参考：[Kafka 基本运维](https://kafka.apache.org/44/operations/basic-kafka-operations/)、[KRaft 运维](https://kafka.apache.org/44/operations/kraft/)。

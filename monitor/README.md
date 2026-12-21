# 使用 sidecar 监控 Kafka

本文在现有 `kafka-lab` 三节点 StatefulSet 的每个 Pod 中增加一个 [kafka_exporter](https://github.com/danielqsj/kafka_exporter/tree/v1.12.0) sidecar，通过 Service 暴露 `/metrics`，由 Prometheus 抓取并在 Grafana 查询。先完成[三节点部署](../provision/three-node-kafka.md)。

```text
Prometheus (prometheus namespace)
    --> kafka-exporter Service --> 三个 Pod 的 :9308/metrics
                                    --> kafka-exporter sidecar
                                        --> Kafka broker / 集群
```

sidecar 和 Kafka 容器共享 Pod 网络，`127.0.0.1:9092` 是该 Pod 内 broker 的 bootstrap 地址。连接成功后 exporter 还会根据 Kafka 返回的地址访问其他 broker，所以它也必须能解析和连接各个 `advertised.listeners`。

## 1. 监控环境和范围

参考相邻 `learn-prometheus` 仓库：Prometheus 和 Grafana 分别通过 `prometheus-community/prometheus` 和 `grafana/grafana` Helm Chart 安装在 `prometheus` namespace。其示例使用带 `prometheus.io/*` 注解的 Service，由 `kubernetes-service-endpoints` 任务发现并抓取 Pod Endpoint；Grafana 的 Prometheus 数据源地址为 `http://prometheus-server.prometheus.svc.cluster.local:80`。这些是现有环境的配置约定，并非所有 Prometheus 安装的默认行为。

```bash
helm list -n prometheus
kubectl -n prometheus get pods,svc
kubectl -n kafka-lab get statefulset kafka
```

确认 Prometheus、Grafana 和三个 Kafka 节点已经正常运行，Prometheus 可访问 `kafka-lab` 中的 Pod IP:9308，且其服务发现配置和 RBAC 允许发现该 namespace。如果实际 Chart 配置不同，需先调整 Prometheus 的服务发现和权限；**注解本身不会启用抓取**。

`kafka_exporter` 主要提供集群 broker、topic、分区、副本和消费组 offset/lag 指标；不是 Kafka JVM 的 JMX 指标采集器。Kafka 请求延迟、JVM 堆和 GC 等需要另外配置 JMX exporter。这里使用明文 Kafka 连接和 HTTP 指标端点，仅适用于受信任的实验环境；启用 Kafka TLS/SASL 后需要同步调整 exporter 参数、认证权限和网络策略。

## 2. 添加 exporter sidecar

[kafka-exporter-patch.yaml](./kafka-exporter-patch.yaml) 是针对现有 StatefulSet 的 strategic merge patch，不是完整 StatefulSet：

```yaml
spec:
  template:
    spec:
      containers:
        - name: kafka-exporter
          image: danielqsj/kafka-exporter:v1.12.0
          args:
            - --kafka.server=127.0.0.1:9092
            - --kafka.version=4.4.0
          ports:
            - name: metrics
              containerPort: 9308
          resources:
            requests:
              cpu: 50m
              memory: 64Mi
            limits:
              memory: 256Mi
```

从仓库根目录执行以下命令。修改 Pod 模板会重建 Kafka Pod，**不要在需要无中断服务时直接进行**。下面先暂停自动滚动，再按 `kafka-2`、`kafka-1`、`kafka-0` 顺序更新；每次都要确认节点恢复、ISR 追平，再继续下一步。此操作不需要格式化或删除 PVC。

```bash
kubectl -n kafka-lab patch statefulset kafka --type=merge \
  -p '{"spec":{"updateStrategy":{"type":"RollingUpdate","rollingUpdate":{"partition":3}}}}'
kubectl -n kafka-lab patch statefulset kafka --type=strategic \
  --patch-file monitor/kafka-exporter-patch.yaml

# 先更新 kafka-2
kubectl -n kafka-lab patch statefulset kafka --type=merge \
  -p '{"spec":{"updateStrategy":{"rollingUpdate":{"partition":2}}}}'
```

等待 `kafka-2` 重建并且两个容器 Ready，检查副本是否恢复：

```bash
kubectl -n kafka-lab get pods -w
# 观察完毕后按 Ctrl-C 退出
kubectl -n kafka-lab get pod kafka-2 -o jsonpath='{.metadata.labels.controller-revision-hash}'; echo
kubectl -n kafka-lab get statefulset kafka -o jsonpath='{.status.updateRevision}'; echo
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --describe --under-replicated-partitions
```

确认两个 revision 值相同，Pod 显示 `2/2 Running`，且欠同步分区查询无输出；还应检查 controller 多数派和业务状态。否则停止，不要继续降低 partition。以上 `MSYS_NO_PATHCONV=1` 避免 Windows Git Bash 改写容器内绝对路径。

然后更新其余节点，每次修改后重复上述检查，并将检查的 Pod 名改为对应节点：

```bash
# 检查 kafka-1 并等待 ISR 恢复后，再执行下一条
kubectl -n kafka-lab patch statefulset kafka --type=merge \
  -p '{"spec":{"updateStrategy":{"rollingUpdate":{"partition":1}}}}'

# 检查 kafka-0 并等待 ISR 恢复
kubectl -n kafka-lab patch statefulset kafka --type=merge \
  -p '{"spec":{"updateStrategy":{"rollingUpdate":{"partition":0}}}}'
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
```

检查 `kafka-0` 时，请将上面 `kubectl exec` 的目标换成已恢复的 `kafka-1` 或 `kafka-2`。Kafka TCP readiness 不是 ISR 追平检查。exporter 启动早于本地 broker 时可能暂时重启；若持续无法启动，查看其日志。加入 sidecar 后，sidecar 故障也会影响 Pod Ready 和 Service 端点，需关注资源和镜像拉取。

这是对现有资源的 patch；[原始部署清单](../provision/kafka.yaml)本身未包含 sidecar。后续若使用其他工具重建或替换 StatefulSet，必须将 patch 合并到该工具管理的期望配置中，否则监控可能消失。不要同时用多个控制器管理同一 StatefulSet。

## 3. 创建抓取 Service

[kafka-exporter-service.yaml](./kafka-exporter-service.yaml) 只为指标创建独立 Service，不修改 Kafka 客户端使用的 Service：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: kafka-exporter
  namespace: kafka-lab
  annotations:
    prometheus.io/scrape: "true"
    prometheus.io/path: /metrics
    prometheus.io/port: "9308"
spec:
  selector:
    app: kafka
  ports:
    - name: metrics
      port: 9308
      targetPort: metrics
```

```bash
kubectl apply -f monitor/kafka-exporter-service.yaml
kubectl -n kafka-lab get pods -o wide
kubectl -n kafka-lab get service kafka-exporter
kubectl -n kafka-lab get endpoints kafka-exporter
kubectl -n kafka-lab logs kafka-0 -c kafka-exporter --tail=50
```

Service selector 与 Kafka Pod 标签匹配；`targetPort: metrics` 指向 sidecar 的 9308 端口。正常情况下 Endpoint 包含三个就绪 Pod 的地址。Prometheus 应抓取三个**独立的 Pod Endpoint**，而不是把负载均衡的 Service 虚拟 IP 作为单一 target。

## 4. 验证 Prometheus 抓取

在终端转发一个 Pod 的 exporter 端口：

```bash
kubectl -n kafka-lab port-forward pod/kafka-0 9308:9308
```

另开终端检查指标；完成后在 port-forward 终端按 `Ctrl-C`：

```bash
curl -fsS http://localhost:9308/metrics | grep '^kafka_brokers'
```

应能看到 `kafka_brokers`，通常为 `3`。端口通不代表所有 Kafka 指标都成功获取，仍应检查 exporter 日志及 Prometheus 查询。抓取大量 topic 或消费组可能较慢，需结合 Prometheus 的 scrape timeout 调整规模和配置。

按 `learn-prometheus` 的方式访问 Prometheus：

```bash
kubectl -n prometheus get service prometheus-server-ext grafana-ext
kubectl get nodes -o wide
```

在 Prometheus **Status > Targets** 的 `kubernetes-service-endpoints` 中查找 `namespace="kafka-lab"`、`service="kafka-exporter"`，预期有三个 Target 且均为 `UP`。也可在查询页面运行：

```promql
up{job="kubernetes-service-endpoints", namespace="kafka-lab", service="kafka-exporter"}
```

每条结果代表一次 exporter 抓取：`1` 表示 HTTP 抓取成功，不等于 Kafka 集群健康；`0` 表示抓取失败。无结果则检查发现配置、RBAC、Service 注解和 Endpoint；如有结果但 `DOWN`，检查 Target 错误、网络策略和 sidecar 日志。实际 job 和标签以 Targets 页面为准。

## 5. PromQL 与 Grafana

每个 sidecar 都采集**整个集群**的元数据和消费组指标，不是只采集同 Pod broker。三个 exporter 的同一分区指标可能重复，直接求和会重复计数；下面先按业务标签取 `max` 去重，再做求和。短时间内各 exporter 观察值可能不同，`max` 只是示例聚合，不是强一致视图。若今后监控多个 Kafka 集群，应增加集群标签并保留在分组中。

集群 broker 数量：

```promql
max(kafka_brokers{namespace="kafka-lab", service="kafka-exporter"})
```

欠同步分区数量：

```promql
sum(max by (topic, partition) (
  kafka_topic_partition_under_replicated_partition{namespace="kafka-lab", service="kafka-exporter"}
))
```

按消费组和 topic 汇总的近似消费 lag：

```promql
sum by (consumergroup, topic) (
  max by (consumergroup, topic, partition) (
    kafka_consumergroup_lag{namespace="kafka-lab", service="kafka-exporter"}
  )
)
```

lag 依赖可读取的已提交 offset 和对应权限；尚无消费组、无已提交 offset 或数据不可用时可能没有结果，**不要把无数据当作零**。欠同步分区数据无结果也应先检查抓取及指标，而不是视为健康。

在 Grafana 的 **Connections > Data sources** 确认现有 `prometheus` 数据源，点击 **Save & test**；然后在 **Explore** 或新 Dashboard 的面板中选择该数据源，粘贴上述 PromQL。按需分别创建抓取状态、broker 数、欠同步分区和消费 lag 面板。Prometheus 和 Grafana 的 NodePort 从上节 Service 输出中读取；若 `*-ext` 不存在，参照 `learn-prometheus` 的访问步骤创建。

## 6. 常见问题

- **Pod 无法启动或反复重启**：查看 `kubectl -n kafka-lab describe pod kafka-0` 和 exporter 日志，确认镜像可拉取、本机 9092 可用、DNS 及其他 broker 地址可达。暂停后续滚动，先恢复当前节点。
- **没有 Target**：确认 Service 注解、selector、Endpoint、Prometheus service discovery 和跨 namespace RBAC；ServiceMonitor 不是本 Helm Chart 的前提。
- **Target UP 但缺少 Kafka 指标**：检查 exporter 日志、broker 连接、实际 Kafka 版本和权限。示例锁定 exporter `v1.12.0`；该客户端与 Kafka 4.4.0 的实际兼容性应在目标集群验证。
- **消费 lag 无数据**：确认存在消费者组及其已提交 offset，且 exporter 有权读取 group 和 topic 元数据。

参考：[kafka_exporter v1.12.0](https://github.com/danielqsj/kafka_exporter/tree/v1.12.0)、[Prometheus 查询](https://prometheus.io/docs/prometheus/latest/querying/basics/)。

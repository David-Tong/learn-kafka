# 使用 sidecar 监控 Kafka

本文为 `kafka-lab` 三节点 Kafka 的每个 Pod 增加一个 [kafka_exporter](https://github.com/danielqsj/kafka_exporter/tree/v1.12.0) sidecar，通过独立 Service 暴露指标，由 Prometheus 抓取并在 Grafana 查询。开始前先完成[三节点部署](../provision/three-node-kafka.md)。

```text
Kafka Pod (Kafka broker + exporter sidecar)
    exporter :9308/metrics
        --> kafka-exporter Service
            --> Prometheus Kubernetes endpoint discovery
                --> Grafana / PromQL
```

Exporter 与 broker 共享 Pod 网络，以 `127.0.0.1:9092` 作为 bootstrap 地址；随后它还会访问 Kafka 返回的其他 broker 地址，因此必须能够解析并连接各 broker 的 `advertised.listeners`。

## 1. 前提与监控范围

- Kafka 三个节点和 `kafka-cluster-id` ConfigMap 已正常运行，PVC 已绑定。
- Prometheus 必须能发现 `kafka-lab` namespace 中的 Service/Endpoints，并能访问 Pod IP 的 9308 端口。
- 当前 Prometheus 配置页为 [http://master:31870/config](http://master:31870/config)，Targets 页面为 [http://master:31870/targets](http://master:31870/targets)。这是 Prometheus Web UI 的访问地址；Node Exporter 是独立组件，通常在 9100 端口暴露节点指标，不提供 Prometheus 的配置或 Targets 页面。
- 如果 Grafana 与 Prometheus 都在 Kubernetes 中，Grafana 数据源应指向集群内 Prometheus Service，而不是 Node Exporter，也不要把 `/config` 页面路径填入数据源 URL。

Exporter 提供 broker、topic、分区、副本和消费组 offset/lag 指标；它不是 Kafka JVM 的 JMX 指标采集器。Kafka 请求延迟、JVM 堆和 GC 等需另行配置 JMX exporter。本文使用明文 Kafka 连接和 HTTP 指标端点，仅适用于受信任的学习环境；启用 Kafka TLS/SASL 时需另行配置 exporter 连接、权限和网络策略。

## 2. 部署带 sidecar 的 StatefulSet

[kafka-with-exporter.yaml](./kafka-with-exporter.yaml) 是完整的 Kafka StatefulSet 清单，包含原有 Kafka 容器和 exporter sidecar。它不包含 Kafka 的普通 Service 和 Headless Service。

**删除并重建 StatefulSet 会同时停止三个 Kafka Pod，造成集群中断。** 仅在可接受中断的学习环境操作。删除时保留 `data-kafka-0`、`data-kafka-1`、`data-kafka-2` PVC 和 `kafka-cluster-id` ConfigMap；不要删除 PVC 或重新生成集群 ID。先确认 PVC 均为 `Bound`，从仓库根目录执行：

```bash
kubectl -n kafka-lab get pvc
kubectl -n kafka-lab delete statefulset kafka --wait=true
kubectl apply -f monitor/kafka-with-exporter.yaml
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
kubectl -n kafka-lab get pods -o wide
```

三个 Pod 应恢复为 `2/2 Running`。等待 controller 多数派和分区副本恢复后再继续。不要执行 `kubectl delete -f provision/kafka.yaml`，因为该清单还包含 Kafka Services。Exporter 启动早于本地 broker 时可能暂时重启；若持续无法启动，检查日志：

```bash
kubectl -n kafka-lab logs kafka-0 -c kafka-exporter --tail=50
```

Sidecar 故障也会影响 Pod Ready 和 Service Endpoint；注意镜像拉取及资源使用情况。

## 3. 创建 exporter Service

[kafka-exporter-service.yaml](./kafka-exporter-service.yaml) 中的 Service 名称是 `kafka-exporter`，`selector: app: kafka` 则用于选择三个 Kafka Pod；这两个名称用途不同。Prometheus 配置将 Service 名复制为 `service` 标签，因此查询筛选条件是 `service="kafka-exporter"`，不是 `service="kafka"`。Service 同时将名为 `metrics` 的端口映射到 exporter 的 9308 端口，注解供 Prometheus 发现规则使用；**注解本身不会启用抓取**。

从仓库根目录应用 Service 并检查 Endpoint：

```bash
kubectl apply -f monitor/kafka-exporter-service.yaml
kubectl -n kafka-lab get service kafka-exporter
kubectl -n kafka-lab get endpoints kafka-exporter
```

正常情况下 Endpoint 包含三个就绪 Pod 的地址。

## 4. 配置并验证 Prometheus 抓取

### 检查当前配置

打开 [Prometheus 配置页](http://master:31870/config)，搜索 `kubernetes-service-endpoints`。确认已有 job 使用 Kubernetes `endpoints` 服务发现，并通过 `prometheus.io/scrape: "true"` 注解保留目标。当前生效配置以该页面为准。

如果已经有这样的 job，不需要为 exporter 再添加一份配置。若没有，可将下面的 job 条目追加到 Prometheus 配置的 `scrape_configs` 中；不要覆盖其他 job。配置由 Helm Chart 管理时，应修改 Chart 对应的配置来源并让 Prometheus 重新加载，而不是只改运行中 Pod 的文件。

```yaml
- job_name: kubernetes-service-endpoints
  kubernetes_sd_configs:
    - role: endpoints
      namespaces:
        names:
          - kafka-lab
  relabel_configs:
    - source_labels: [__meta_kubernetes_service_annotation_prometheus_io_scrape]
      action: keep
      regex: "true"
    - source_labels: [__meta_kubernetes_endpoint_port_name]
      action: keep
      regex: metrics
    - source_labels: [__meta_kubernetes_service_annotation_prometheus_io_path]
      action: replace
      target_label: __metrics_path__
      regex: (.+)
    - source_labels: [__meta_kubernetes_namespace]
      target_label: namespace
    - source_labels: [__meta_kubernetes_service_name]
      target_label: service
```

此 job 发现 `kafka-lab` 中带 scrape 注解、且 Endpoint 端口名为 `metrics` 的目标；该 Service 端口指向 9308。Prometheus 的 ServiceAccount 需要对 `services`、`endpoints` 和 `pods` 有 `get`、`list`、`watch` 权限，Prometheus 也必须能连到 Pod IP 的 9308 端口。

需要检查 RBAC 时，先查看 Prometheus Pod 使用的 ServiceAccount，再将命令中的 `<service-account>` 替换成实际名称。对 `endpoints` 分别替换为 `services` 和 `pods`，检查这些资源的 `list`、`watch` 权限：

```bash
kubectl -n prometheus get pods -o custom-columns=NAME:.metadata.name,SA:.spec.serviceAccountName
kubectl auth can-i list endpoints -n kafka-lab --as=system:serviceaccount:prometheus:<service-account>
kubectl auth can-i watch endpoints -n kafka-lab --as=system:serviceaccount:prometheus:<service-account>
```

### 验证 exporter 和 Prometheus

先从 Kafka Pod 本地验证 exporter。运行端口转发后，在另一个终端检查指标；完成后按 `Ctrl-C` 结束端口转发：

```bash
kubectl -n kafka-lab port-forward pod/kafka-0 9308:9308
```

```bash
curl -fsS http://localhost:9308/metrics | grep '^kafka_brokers'
```

通常应看到 broker 数量为 `3`。随后打开 [Prometheus Targets](http://master:31870/targets)，查找 `kafka-exporter`。正常时应有三个 Pod Endpoint 且状态均为 `UP`；点击 Target 可查看抓取地址和失败原因。

也可在 Prometheus 查询页面检查抓取状态：

```promql
up{job="kubernetes-service-endpoints", namespace="kafka-lab", service="kafka-exporter"}
```

每条结果代表一个 exporter target：`1` 表示 HTTP 抓取成功，不代表 Kafka 集群整体健康；`0` 表示抓取失败。无结果时检查 job、RBAC、Service 注解和 Endpoint；Target 为 `DOWN` 时查看 Target 错误、网络连通性和 exporter 日志。实际 job 名称及标签以 Targets 页面为准。

## 5. PromQL 与 Grafana

每个 sidecar 都采集整个 Kafka 集群的指标，因此三个 exporter 的同一分区指标可能重复。下面先按业务标签用 `max` 去重，再汇总；短时间内各 exporter 的观测值可能不同，`max` 只是示例聚合，不是强一致视图。

集群 broker 数量：

```promql
max by (namespace, service) (
  kafka_brokers{namespace="kafka-lab", service="kafka-exporter"}
)
```

预期结果形如 `{namespace="kafka-lab", service="kafka-exporter"} 3`。这里保留 namespace 和 Service 标签，避免聚合后的结果只显示 `{}`。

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

Lag 依赖可读取的已提交 offset 和对应权限；没有消费组、已提交 offset 或可用数据时可能无结果，不要把无数据当作零。欠同步分区指标无结果时，也应先检查抓取和指标，而不是视为健康。

在 Grafana 的 **Connections > Data sources** 确认 Prometheus 数据源并执行 **Save & test**。数据源应指向 Prometheus Server 的集群内 Service 地址；具体 Service 名称以实际部署为准。之后在 **Explore** 或 Dashboard 面板中运行上述 PromQL。

## 6. 常见问题

- **Pod 无法启动或反复重启**：检查 `kubectl -n kafka-lab describe pod kafka-0` 和 exporter 日志，确认镜像可拉取、本机 9092 可用、DNS 及其他 broker 地址可达。
- **没有 Target**：确认 exporter Service 已创建且有 Endpoint，再检查 Prometheus job、Service 注解和跨 namespace RBAC。
- **Target 为 UP 但缺少 Kafka 指标**：检查 exporter 日志、broker 连接、Kafka 版本兼容性及权限。
- **消费 lag 无数据**：确认存在消费者组及其已提交 offset，且 exporter 有权读取 group 和 topic 元数据。

参考：[kafka_exporter v1.12.0](https://github.com/danielqsj/kafka_exporter/tree/v1.12.0)、[Prometheus 查询](https://prometheus.io/docs/prometheus/latest/querying/basics/)。

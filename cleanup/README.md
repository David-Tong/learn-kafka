# 清理 Kafka 学习环境

本文说明如何清理 `kafka-lab` namespace 中的资源。清理会影响集群中的主题和消息；删除 PVC 或 namespace 可能永久删除 Kafka 数据。

先确认当前上下文和目标 namespace：

```bash
kubectl config current-context
kubectl -n kafka-lab get pods,pvc,service
```

## 1. 快速停机：保留数据

只删除 StatefulSet 时，PVC 会保留，现有主题和消息通常不会随 Pod 删除而丢失。无论 Kafka 是否启用了 exporter sidecar，都可以使用此方式临时停止集群：

```bash
kubectl -n kafka-lab delete statefulset kafka --wait=true
kubectl -n kafka-lab get pvc
```

此操作会停止三个 Kafka Pod，集群会中断。普通 Service、Headless Service、exporter Service 和 `kafka-cluster-id` ConfigMap 会保留。

确认 PVC 均为 `Bound` 后，可重新应用原清单恢复：

```bash
kubectl apply -f provision/kafka.yaml
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
```

如果当前 Kafka StatefulSet 包含 exporter sidecar，恢复时应改用带 sidecar 的清单：

```bash
kubectl apply -f monitor/kafka-with-exporter.yaml
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
```

重新部署时保留原来的 `kafka-cluster-id` ConfigMap 和 PVC，不要重新生成集群 ID。恢复后检查：

```bash
kubectl -n kafka-lab get pods -o wide
kubectl -n kafka-lab get pvc
```

三个 Pod 应重新就绪；等待 controller 多数派恢复后，再检查主题 ISR 和欠同步分区：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 describe --status

MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --describe --under-replicated-partitions
```

## 2. 删除主题和测试数据

只清理 Kafka 中的测试主题，不删除 Kubernetes 资源时，先确认主题名称：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 --list
```

删除确认过的测试主题：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --delete --topic demo
```

删除主题会永久删除该主题的数据。只有在确认未被其他学习示例或业务服务使用后才执行。

若只需清理测试消费者组，先停止该组的所有消费者，再删除组：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -c kafka -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --delete --group demo-group
```

删除消费者组不会删除主题中的消息。主题的保留策略仍会决定数据何时被清理。

## 3. 删除监控资源

删除 exporter Service：

```bash
kubectl delete -f monitor/kafka-exporter-service.yaml
```

删除带 exporter 的 StatefulSet 后，保留需要重新恢复的 PVC：

```bash
kubectl -n kafka-lab delete statefulset kafka --wait=true
kubectl apply -f provision/kafka.yaml
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
```

第二组命令会先停止集群，再恢复不带 exporter 的原始 StatefulSet；不要在集群中的业务数据仍需保留时执行。

## 4. 删除整个学习环境，但保留 PVC

删除 Kafka namespace 外的其他资源时，先逐个删除 StatefulSet、Service 和 ConfigMap。`kubectl delete -f provision/kafka.yaml` 会删除 StatefulSet 和两个 Kafka Service，但不会删除 StatefulSet 的 PVC：

```bash
kubectl delete -f provision/kafka.yaml
kubectl delete -f monitor/kafka-exporter-service.yaml --ignore-not-found
kubectl -n kafka-lab delete configmap kafka-cluster-id --ignore-not-found
kubectl -n kafka-lab get pvc
```

保留 PVC 时，`kafka-cluster-id` ConfigMap 可以保留；重新部署前不应删除或重建它。删除 namespace 前需先确认 PVC 是否仍有保留价值。

## 5. 完全删除 namespace 和数据

**以下操作会删除 namespace 中的资源，并可能永久删除 PVC 和磁盘数据。** 不要用于生产环境或未备份的学习数据。

先在学习环境中确认：

- 没有需要保留的主题、消息、消费者组或 cluster ID。
- PVC 的实际回收策略和 provisioner 行为已确认。
- 监测显示没有正在进行的生产或维护操作。

删除 namespace：

```bash
kubectl delete namespace kafka-lab --wait=true
```

删除后检查 namespace 和 PVC 是否已消失：

```bash
kubectl get namespace kafka-lab
kubectl get pvc --all-namespaces
```

`kubectl get namespace kafka-lab` 找不到资源时表示 namespace 已删除。由于不同的 StorageClass 和 provisioner 对 PVC 删除后的 PV 回收行为不同，namespace 删除后仍可能残留与 NFS 目录或 PV 绑定的存储。不要假设删除 namespace 一定会清除底层磁盘；需要由存储管理员确认。

若 PVC 已被删除，但底层存储未被自动回收，可用以下只读命令先确认；只有存储管理员确认不再使用相应数据后才手动清理：

```bash
kubectl get pv
kubectl get storageclass nfs-client
```

不要直接删除所有 PV 或共享存储目录。PV 可能由同一集群中的其他工作负载使用。

## 重新创建空集群

如果已确认旧数据不再需要且完成完全清理，再按部署文档重新创建 namespace、集群 ID 和 StatefulSet：

```bash
kubectl create namespace kafka-lab

MSYS_NO_PATHCONV=1 kubectl -n kafka-lab run kafka-uuid --image=apache/kafka:4.4.0 \
  --restart=Never -i --rm --command -- /opt/kafka/bin/kafka-storage.sh random-uuid
```

将新生成的 UUID 用于创建新的 `kafka-cluster-id` ConfigMap，然后应用 [三节点部署清单](../provision/kafka.yaml)：

```bash
kubectl -n kafka-lab create configmap kafka-cluster-id \
  --from-literal=cluster-id='替换为上一步生成的 UUID'

kubectl apply -f provision/kafka.yaml
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
```

参考：[三节点部署](../provision/three-node-kafka.md)、[Kafka 集群管理](../admin/README.md)、[Kafka 监控](../monitor/README.md)。

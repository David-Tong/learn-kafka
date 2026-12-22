# 清理 Kafka 学习环境

本文提供两种清理方式。**任何清理方式都不会删除 `kafka-lab` namespace。** 执行前确认当前 Kubernetes context 和 namespace，避免误删其他环境。

```bash
kubectl config current-context
kubectl -n kafka-lab get pods,pvc,service
```

## 方式一：删除 Kafka 资源，包括 PVC

此方式会删除 Kafka StatefulSet、Service、ConfigMap 和 PVC，但保留 `kafka-lab` namespace。**PVC 中的 Kafka 数据可能无法恢复。**

执行前确认：

- 主题、消息、消费者组及 PVC 中的数据都不再需要。
- `kafka-lab` namespace 中的其他资源（如有）不会被以下命令删除。

从仓库根目录删除部署清单中的 StatefulSet 和两个 Kafka Service。`provision/kafka.yaml` 不包含 exporter Service、ConfigMap 或 PVC：

```bash
kubectl delete -f provision/kafka.yaml --wait=true
```

如果部署过 exporter，再单独删除 exporter Service；随后删除集群 ID ConfigMap 和 StatefulSet 创建的 PVC：

```bash
kubectl -n kafka-lab delete service kafka-exporter --ignore-not-found
kubectl -n kafka-lab delete configmap kafka-cluster-id --ignore-not-found
kubectl -n kafka-lab delete pvc data-kafka-0 data-kafka-1 data-kafka-2 --ignore-not-found --wait=true
```

检查 Kafka 资源和 PVC 已清理，同时确认 namespace 仍存在：

```bash
kubectl get namespace kafka-lab
kubectl -n kafka-lab get pods,services,configmaps,pvc
```

删除 PVC 不保证同步删除 PV 或底层存储数据。实际回收行为取决于 PV 的 reclaim policy、StorageClass 和 provisioner；使用 NFS 时，共享目录也可能继续存在。需要核查存储回收情况时：

```bash
kubectl get pv
kubectl get storageclass nfs-client
```

不要批量删除 PV 或共享存储目录；它们可能被其他工作负载使用。只有确认对应数据不再需要后，才由存储管理员清理残留存储。

## 方式二：只删除计算资源，保留存储

此方式会停止 Kafka 并删除 StatefulSet 和相关 Service，但保留 PVC、`kafka-cluster-id` ConfigMap 和 namespace。适合暂时释放计算资源、之后还要使用原数据的情况。

**不要删除 namespace、PVC 或 `kafka-cluster-id` ConfigMap。** 删除前可以确认 PVC 名称和状态：

```bash
kubectl -n kafka-lab get pvc
```

从仓库根目录删除部署清单中的 StatefulSet 和两个 Kafka Service。该清单不会删除 PVC 或 `kafka-cluster-id` ConfigMap：

```bash
kubectl delete -f provision/kafka.yaml --wait=true
kubectl -n kafka-lab delete service kafka-exporter --ignore-not-found
```

检查存储仍然存在：

```bash
kubectl -n kafka-lab get pvc
kubectl -n kafka-lab get configmap kafka-cluster-id
```

PVC 应仍为 `Bound`。之后可从仓库根目录应用原清单恢复 Kafka。恢复时使用原来的集群 ID 和 PVC。

不带 exporter：

```bash
kubectl apply -f provision/kafka.yaml
```

带 exporter：

```bash
kubectl apply -f provision/kafka.yaml
kubectl apply -f monitor/kafka-with-exporter.yaml
kubectl apply -f monitor/kafka-exporter-service.yaml
```

等待 Pod 就绪并检查 PVC：

```bash
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
kubectl -n kafka-lab get pods,pvc
```

恢复时不要重新生成集群 ID，也不要删除或重建 PVC。若 PVC 状态不是 `Bound`，先停止操作并检查存储状态。

# 在 Kubernetes 上部署三节点 Kafka

本文使用 StatefulSet 部署三个 Apache Kafka 4.4.0 节点，采用 KRaft 模式，不依赖 ZooKeeper。每个节点同时承担 broker 和 controller 角色，并通过 `nfs-client` StorageClass 动态创建独立的 1Gi PVC。

此方案用于学习和测试：组合角色不适合关键生产环境，示例也未配置 TLS 或认证授权。客户端仅能通过 Kubernetes 集群内部 DNS 访问 Kafka，不要将明文端口暴露到公网。

## 1. 前提与存储注意事项

- 已配置 `kubectl`，能够创建 namespace、StatefulSet、Service、ConfigMap 和 PVC。
- 集群能拉取 `apache/kafka:4.4.0` 镜像，DNS 正常工作。
- `kubectl get storageclass nfs-client` 能找到可动态供应的 StorageClass。参考 PVC 使用 `ReadWriteOnce`、`Filesystem` 和 `1Gi`。
- 三个 PVC 使用不同目录，但可能位于同一 NFS 服务器：NFS 服务或网络故障可能同时影响所有副本，Kafka 的三副本不能消除这一共同故障点。NFS 的延迟、锁、持久性和故障恢复行为需要自行验证；关键生产环境应选择经过验证、满足 Kafka 要求的存储。
- `1Gi` 是测试申请值；NFS provisioner 不一定强制实施容量配额。运行前确认 NFS 目录允许镜像内的非 root 用户读写；示例设置 `fsGroup: 1000`，但具体权限受 NFS 服务端和 root squash 配置影响。

## 2. 创建集群 ID

所有节点必须使用相同且固定的集群 ID。先创建 namespace，然后通过临时 Pod 生成 ID。以下涉及容器内绝对路径的命令使用 `MSYS_NO_PATHCONV=1`，防止 Windows Git Bash 将路径转换为 Windows 路径；Linux 和 macOS 也可以运行这些命令。

```bash
kubectl create namespace kafka-lab
```

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab run kafka-uuid --image=apache/kafka:4.4.0 \
  --restart=Never -i --rm --command -- /opt/kafka/bin/kafka-storage.sh random-uuid
```

将输出的 UUID 填入下列命令，创建配置。**仅首次部署时创建**；保留该 ConfigMap 和生成的 ID，不要在重启或重新部署时生成新 ID。

```bash
kubectl -n kafka-lab create configmap kafka-cluster-id \
  --from-literal=cluster-id='替换为上一步生成的 UUID'
```

## 3. 部署 Kafka

从仓库根目录应用独立的 [kafka.yaml](./kafka.yaml)：

```bash
kubectl apply -f provision/kafka.yaml
```

清单内容如下，与独立 YAML 文件保持一致：

```yaml
apiVersion: v1
kind: Service
metadata:
  name: kafka-headless
  namespace: kafka-lab
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
    app: kafka
  ports:
    - name: broker
      port: 9092
    - name: controller
      port: 9093
---
apiVersion: v1
kind: Service
metadata:
  name: kafka
  namespace: kafka-lab
spec:
  selector:
    app: kafka
  ports:
    - name: broker
      port: 9092
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: kafka
  namespace: kafka-lab
spec:
  serviceName: kafka-headless
  replicas: 3
  podManagementPolicy: Parallel
  selector:
    matchLabels:
      app: kafka
  template:
    metadata:
      labels:
        app: kafka
    spec:
      securityContext:
        fsGroup: 1000
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                labelSelector:
                  matchLabels:
                    app: kafka
                topologyKey: kubernetes.io/hostname
      containers:
        - name: kafka
          image: apache/kafka:4.4.0
          command:
            - /bin/bash
            - -ec
            - |
              export KAFKA_NODE_ID="${POD_NAME##*-}"
              export KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://${POD_NAME}.kafka-headless.kafka-lab.svc.cluster.local:9092"
              exec /etc/kafka/docker/run
          ports:
            - name: broker
              containerPort: 9092
            - name: controller
              containerPort: 9093
          env:
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
            - name: CLUSTER_ID
              valueFrom:
                configMapKeyRef:
                  name: kafka-cluster-id
                  key: cluster-id
            - name: KAFKA_PROCESS_ROLES
              value: broker,controller
            - name: KAFKA_CONTROLLER_QUORUM_VOTERS
              value: "0@kafka-0.kafka-headless.kafka-lab.svc.cluster.local:9093,1@kafka-1.kafka-headless.kafka-lab.svc.cluster.local:9093,2@kafka-2.kafka-headless.kafka-lab.svc.cluster.local:9093"
            - name: KAFKA_LISTENERS
              value: "PLAINTEXT://:9092,CONTROLLER://:9093"
            - name: KAFKA_LISTENER_SECURITY_PROTOCOL_MAP
              value: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT"
            - name: KAFKA_INTER_BROKER_LISTENER_NAME
              value: PLAINTEXT
            - name: KAFKA_CONTROLLER_LISTENER_NAMES
              value: CONTROLLER
            - name: KAFKA_LOG_DIRS
              value: /var/lib/kafka/data
            - name: KAFKA_NUM_PARTITIONS
              value: "3"
            - name: KAFKA_DEFAULT_REPLICATION_FACTOR
              value: "3"
            - name: KAFKA_MIN_INSYNC_REPLICAS
              value: "2"
            - name: KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR
              value: "3"
            - name: KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR
              value: "3"
            - name: KAFKA_TRANSACTION_STATE_LOG_MIN_ISR
              value: "2"
            - name: KAFKA_HEAP_OPTS
              value: "-Xms512m -Xmx512m"
          readinessProbe:
            tcpSocket:
              port: broker
            initialDelaySeconds: 10
            periodSeconds: 10
          resources:
            requests:
              cpu: 250m
              memory: 1Gi
            limits:
              memory: 2Gi
          volumeMounts:
            - name: data
              mountPath: /var/lib/kafka/data
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes:
          - ReadWriteOnce
        volumeMode: Filesystem
        storageClassName: nfs-client
        resources:
          requests:
            storage: 1Gi
```

StatefulSet 为 `kafka-0`、`kafka-1` 和 `kafka-2` 分配稳定的节点 ID 和 DNS 名称。Headless Service 发布未就绪 Pod 的地址，加上并行创建，避免 controller 等待彼此启动时发生循环等待；普通 `kafka` Service 仅作为集群内客户端的 bootstrap 地址。客户端首次连接后，还必须能访问返回的各 Pod DNS 地址。若集群 DNS 后缀不是 `cluster.local`，请同时修改所有上述地址。

示例沿用 Apache 镜像的**静态 controller quorum** 配置；不要通过简单修改副本数来增删 controller。反亲和性只是尽量分散 Pod，不保证三个节点位于不同 Kubernetes 工作节点。TCP readiness 只验证端口已监听，不代表副本已经同步。

官方镜像启动时会自动初始化空的数据目录；保留已格式化的 PVC 和原集群 ID。**切勿通过删除 PVC 或将空卷挂到已有节点来重启或修复集群**，尤其不要同时丢失多数 controller 的数据；应先停止操作并按实际故障制定恢复方案。

## 4. 检查部署

```bash
kubectl -n kafka-lab rollout status statefulset/kafka --timeout=300s
kubectl -n kafka-lab get pods -o wide
kubectl -n kafka-lab get pvc
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -- \
  /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 describe --status
```

三个 Pod 应为 Running/Ready，`data-kafka-0`、`data-kafka-1`、`data-kafka-2` 均应为 Bound，controller 状态应有有效的 `LeaderId` 和三个 `CurrentVoters`。如果 PVC 持续 Pending，检查 StorageClass 和 provisioner；若出现权限错误，检查 NFS 导出目录权限和 root squash 配置。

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

- `LeaderId: 1` 表示 controller 1 是当前元数据 leader；`LeaderEpoch` 是其任期编号。
- `HighWatermark` 是元数据日志的提交水位；`MaxFollowerLag: 0` 表示查询时 follower 的最大元数据日志偏移滞后为零，`MaxFollowerLagTimeMs` 表示时间滞后指标。
- `CurrentVoters` 列出三个 controller，`CurrentObservers` 为空是此组合部署的正常情况。

这是查询时的快照，不能单独证明所有业务分区和副本都健康；仍需通过下文的主题检查确认 ISR。

## 5. 验证消息

在 Kafka Pod 内运行工具，创建并检查三分区、三副本的主题：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --create --topic demo --partitions 3 --replication-factor 3
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec kafka-0 -- \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 \
  --describe --topic demo
```

每个分区应有一个 leader 和三个副本，正常情况下 ISR 包含三个副本。运行生产者，输入几行消息，按 `Ctrl-C` 退出：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec -it kafka-0 -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 --topic demo
```

从头消费并确认收到消息；完成后按 `Ctrl-C` 退出：

```bash
MSYS_NO_PATHCONV=1 kubectl -n kafka-lab exec -it kafka-0 -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka.kafka-lab.svc.cluster.local:9092 --topic demo --from-beginning
```

三个 controller 至少需要两个存活才能形成多数派；维护时一次只处理一个节点，并等待其恢复和 ISR 追平。PVC 的删除可能造成永久数据丢失，不要将删除 namespace、StatefulSet 或 PVC 当作常规重启步骤。

参考：[Apache Kafka 镜像说明](https://github.com/apache/kafka/blob/4.4.0/docker/examples/README.md)、[KRaft 运维文档](https://kafka.apache.org/44/operations/kraft/)、[Kubernetes StatefulSet](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/)。

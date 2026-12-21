# Learn Kafka

学习 Apache Kafka 的基本概念、Kubernetes 部署和监控。

- [Kafka 基本概念](architect/kafka-basics.md)：主题、分区、副本、生产者和消费者。
- [多生产者与多消费者](architect/multiple-producers-consumers.md)：通过订单示例了解分区、顺序和消费者组。
- [Kubernetes 三节点部署](provision/three-node-kafka.md)：使用 KRaft、StatefulSet 和 `nfs-client` PVC。
- [Kafka 集群管理](admin/README.md)：查看集群状态，管理主题、配置和消费者组。
- [Kafka 监控](monitor/README.md)：使用 exporter sidecar、Prometheus 和 Grafana 查看指标。
- [清理 Kafka 学习环境](cleanup/README.md)：临时停机、删除测试数据和清理 namespace。

部署和监控示例面向学习环境，使用明文通信，不应直接用于生产环境。

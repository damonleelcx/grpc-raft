# Raft KV 部署说明

## Kubernetes

### 1. 构建镜像并加载到集群（本地 kind/minikube）

```bash
docker build -t raft-kv:latest .
# kind
kind load docker-image raft-kv:latest
# minikube
minikube image load raft-kv:latest
```

### 2. 单副本（Deployment）

```bash
kubectl apply -f namespace.yaml
kubectl apply -f configmap.yaml
kubectl apply -f deployment.yaml
```

- gRPC: `raft-kv.raft-kv.svc.cluster.local:9000`
- Metrics: `http://raft-kv.raft-kv.svc.cluster.local:9090/metrics`

### 3. 三节点 Raft 集群（StatefulSet）

```bash
kubectl apply -f namespace.yaml
kubectl apply -f statefulset.yaml
```

- 客户端 gRPC: `raft-kv-client.raft-kv.svc.cluster.local:9000`（负载均衡）
- 指定节点: `raft-kv-0.raft-kv.raft-kv.svc.cluster.local:9000` 等
- 每 Pod 有 PVC 持久化 `/data`

### 4. Prometheus 抓取

- **标准 Prometheus**：在 Prometheus 配置中加入 scrape_config，抓取 `raft-kv.raft-kv:9090/metrics`（或 StatefulSet 时按 Pod 抓取）。
- **Prometheus Operator**：`kubectl apply -f servicemonitor.yaml`（需先有 Prometheus CRD 与 Operator）。

### 5. Grafana 仪表盘

- 在 Grafana 中添加 Prometheus 数据源（指向集群内 Prometheus）。
- 导入仪表盘：**Create → Import → Upload JSON file**，选择 `../grafana/dashboard-raft-kv.json`。
- 或使用 Grafana 的 sidecar 自动加载 dashboards ConfigMap（需自行从 `../grafana/dashboard-raft-kv.json` 制作 ConfigMap）。

### 6. OpenTelemetry

- 启动时通过 `-otlp-endpoint=<host>:4317` 或环境变量 `OTEL_EXPORTER_OTLP_ENDPOINT` 指定 OTLP gRPC 端点。
- 在 K8s 中可配置为 Collector/Jaeger 的 OTLP 服务地址，例如：`-otlp-endpoint=otel-collector.observability:4317`。

## 本地 docker-compose（可选）

见项目根目录 `docker-compose.monitoring.yaml`（若已添加），可一键启动 Prometheus + Grafana + OpenTelemetry Collector，用于本地联调。

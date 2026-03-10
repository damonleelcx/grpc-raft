# Raft KV - 分布式键值存储（Go + gRPC）

类似 etcd/Consul 的迷你分布式 KV，基于 **Raft 共识**，提供 Put/Get/Delete/Watch API。

## 架构

```
Client
  │
  ▼
gRPC API (Put / Get / Delete / Watch)
  │
  ▼
Raft 集群
  ├─ Node1 ─┬─ LogStore (BoltDB, WAL)
  ├─ Node2  │  SnapshotStore (File)
  └─ Node3  │  Transport (gRPC)
            └─ FSM → Storage (Badger)
```

## 组件

| 组件          | 说明                                                                                      |
| ------------- | ----------------------------------------------------------------------------------------- |
| **raft**      | [hashicorp/raft](https://github.com/hashicorp/raft)：Leader 选举、log 复制、提交          |
| **wal**       | Raft LogStore（[raft-boltdb](https://github.com/hashicorp/raft-boltdb)），持久化 Raft log |
| **snapshot**  | FileSnapshotStore + FSM.Persist/Restore，log 压缩与节点恢复                               |
| **transport** | [raft-grpc-transport](https://github.com/Jille/raft-grpc-transport)，节点间 gRPC 通信     |
| **fsm**       | 将已提交的 Put/Delete 应用到状态机                                                        |
| **storage**   | [Badger](https://github.com/dgraph-io/badger) 持久化 KV                                   |

## 构建与运行

### 本地

```bash
# 生成 proto（需 buf 或 Docker）
buf generate
# 或: docker run --rm -v "${PWD}:/workspace" -w /workspace bufbuild/buf generate
# docker run --rm -v "%CD%:/workspace" -w /workspace bufbuild/buf generate

# 编译
go build -o bin/server ./cmd/server

# 重要：若曾以无 -peers 或不同 -peers 启动过，必须先清空数据目录，否则 bootstrap 不生效
# rm -rf ./data/node1 ./data/node2 ./data/node3
```
**清空数据（若出现 `servers=[]` 或 “no known peers”，请先执行）：**
```bash
rm -rf ./data/node1 ./data/node2 ./data/node3
```

```bash
# 单节点（必须带 -peers 包含自己，才能 bootstrap 并成为 leader）
./bin/server -id node1 -raft 127.0.0.1:7000 -grpc 0.0.0.0:9000 -data ./data/node1 \
  -peers "node1=127.0.0.1:7000"

# 三节点集群（三个终端，每个节点用相同 -peers；node2/node3 用不同 -metrics 避免端口冲突）
# 终端1 - node1
./bin/server -id node1 -raft 127.0.0.1:7000 -grpc 0.0.0.0:9000 -data ./data/node1 \
  -peers "node1=127.0.0.1:7000,node2=127.0.0.1:7001,node3=127.0.0.1:7002"
# 终端2 - node2
./bin/server -id node2 -raft 127.0.0.1:7001 -grpc 0.0.0.0:9001 -metrics 0.0.0.0:9091 -data ./data/node2 \
  -peers "node1=127.0.0.1:7000,node2=127.0.0.1:7001,node3=127.0.0.1:7002"
# 终端3 - node3
./bin/server -id node3 -raft 127.0.0.1:7002 -grpc 0.0.0.0:9002 -metrics 0.0.0.0:9092 -data ./data/node3 \
  -peers "node1=127.0.0.1:7000,node2=127.0.0.1:7001,node3=127.0.0.1:7002"

# 测试（另开终端）
./bin/client -addr 127.0.0.1:9000
```

**Windows CMD：**

```cmd
rem 编译
go build -o bin\server.exe .\cmd\server
go build -o bin\client.exe .\cmd\client

rem 重要：若曾以无 -peers 或不同 -peers 启动过，必须先清空数据目录，否则 bootstrap 不生效
rem 清空数据（若出现 servers=[] 或 "no known peers"，请先执行下一行）：
rem rmdir /s /q .\data\node1 2>nul & rmdir /s /q .\data\node2 2>nul & rmdir /s /q .\data\node3 2>nul

rem 单节点（必须带 -peers 包含自己，才能 bootstrap 并成为 leader）
bin\server.exe -id node1 -raft 127.0.0.1:7000 -grpc 0.0.0.0:9000 -data .\data\node1 -peers "node1=127.0.0.1:7000"

rem 三节点集群：建议用环境变量 PEERS 避免 CMD 对逗号/引号的解析问题
rem 在每个终端先执行（再运行本终端的 server）：
rem   set PEERS=node1=127.0.0.1:7000,node2=127.0.0.1:7001,node3=127.0.0.1:7002
rem 终端1 - node1
bin\server.exe -id node1 -raft 127.0.0.1:7000 -grpc 0.0.0.0:9000 -data .\data\node1
rem 终端2 - node2
bin\server.exe -id node2 -raft 127.0.0.1:7001 -grpc 0.0.0.0:9001 -metrics 0.0.0.0:9091 -data .\data\node2
rem 终端3 - node3
bin\server.exe -id node3 -raft 127.0.0.1:7002 -grpc 0.0.0.0:9002 -metrics 0.0.0.0:9092 -data .\data\node3

rem 测试（另开终端）
bin\client.exe -addr 127.0.0.1:9000
```

### Docker

```bash
docker build -t raft-kv .
docker run -p 9000:9000 -p 7000:7000 -p 9090:9090 -v raft-data:/app/data raft-kv \
  -grpc 0.0.0.0:9000 -raft 0.0.0.0:7000 -metrics 0.0.0.0:9090 -data /app/data
```

## 可观测性（Prometheus / Grafana / OpenTelemetry）

- **Prometheus**：服务在 `-metrics` 端口（默认 9090）暴露 `GET /metrics`，指标前缀 `raft_kv_`（请求数、延迟、Raft 是否 Leader、Apply 延迟、Watch 订阅数）。
- **Grafana**：导入 `deploy/grafana/dashboard-raft-kv.json`，添加 Prometheus 数据源即可查看 Raft KV 仪表盘。
- **OpenTelemetry**：gRPC 使用 OTel StatsHandler 打 trace；设置 `-otlp-endpoint=host:4317` 或 `OTEL_EXPORTER_OTLP_ENDPOINT` 将 trace 发送到 Collector/Jaeger。

本地一键启动监控栈（Prometheus + Grafana + OTLP Collector）：

```bash
docker compose -f docker-compose.monitoring.yaml up -d
# 启动 KV 时加: -metrics=0.0.0.0:9090 -otlp-endpoint=localhost:4317
# Grafana: http://localhost:3000 (admin/admin)，导入 deploy/grafana/dashboard-raft-kv.json
```

## Kubernetes 部署

见 **deploy/** 目录：

- **deploy/k8s/**：`namespace.yaml`、`configmap.yaml`、`deployment.yaml`（单副本）、`statefulset.yaml`（三节点 Raft 集群）、`servicemonitor.yaml`（Prometheus Operator）。
- **deploy/README.md**：构建镜像、kubectl apply 顺序、Prometheus 抓取、Grafana 导入、OTLP 配置说明。

## API（gRPC）

- **Put(key, value)**：写（仅 Leader）
- **Get(key)**：读（本地 FSM，强一致）
- **Delete(key)**：删（仅 Leader）
- **Watch(key)**：流式订阅 key 的 Put/Delete 事件

Proto 定义见 `api/proto/kv.proto`，生成代码在 `api/gen/`。

## 配置说明

| 参数             | 默认           | 说明                                                                               |
| ---------------- | -------------- | ---------------------------------------------------------------------------------- |
| `-grpc`          | 0.0.0.0:9000   | gRPC 监听地址                                                                      |
| `-raft`          | 127.0.0.1:7000 | Raft 通信地址（供其他节点连接）                                                    |
| `-metrics`       | 0.0.0.0:9090   | Prometheus metrics HTTP 地址                                                       |
| `-otlp-endpoint` | 空             | OTLP trace 端点（如 localhost:4317）；也可用环境变量 `OTEL_EXPORTER_OTLP_ENDPOINT` |
| `-id`            | node1          | 本节点 ID                                                                          |
| `-data`          | ./data         | 数据目录（raft.db、snapshots、badger）                                             |
| `-peers`         | 空             | 初始集群：id1=addr1,id2=addr2；也可用环境变量 `PEERS`（Windows CMD 下更可靠） |

## 概念简述

- **共识**：Raft 保证多数派达成一致后才提交 log。
- **Leader 选举**：无 Leader 时自动选举，写请求只由 Leader 处理。
- **Log 复制**：Leader 将 log 复制到 Follower，多数派确认后提交。
- **状态机**：FSM 按 log 顺序应用 Put/Delete 到 Badger。
- **快照**：定期将状态机序列化为 snapshot，便于新节点追赶与 log 压缩。
- **故障恢复**：节点重启从 BoltDB + Snapshot 恢复；新节点通过 snapshot + 后续 log 同步。

## 目录结构

```
.
├── api/
│   ├── proto/kv.proto      # KV 服务定义
│   └── gen/               # 生成的 Go + gRPC 代码
├── cmd/server/            # 入口
├── pkg/
│   ├── storage/           # Badger 封装
│   ├── fsm/               # Raft FSM（Apply / Snapshot / Restore）
│   ├── raftnode/          # Raft 节点组装（LogStore, Snapshot, Transport）
│   ├── server/            # KV gRPC 实现（Put/Get/Delete/Watch）
│   ├── metrics/           # Prometheus 指标
│   ├── telemetry/         # OpenTelemetry tracing（gRPC StatsHandler）
│   ├── wal/               # 说明：WAL = Raft LogStore
│   ├── snapshot/          # 说明：快照组件
│   └── transport/         # 说明：gRPC Transport
├── deploy/
│   ├── k8s/               # Kubernetes 清单（Namespace, Deployment, StatefulSet, Service, ServiceMonitor）
│   ├── grafana/            # Grafana 仪表盘 JSON
│   ├── prometheus.yml     # 本地 Prometheus 抓取配置
│   ├── otelcol-config.yaml
│   └── README.md          # 部署说明
├── docker-compose.monitoring.yaml  # 本地 Prometheus + Grafana + OTLP Collector
├── go.mod
├── Dockerfile
└── README.md
```

## License

MIT

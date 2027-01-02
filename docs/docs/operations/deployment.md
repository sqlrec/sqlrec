# 服务部署

| 你的环境 | 从哪里开始 |
| --- | --- |
| 只想体验推荐流程和 API | [Docker 快速开始](../getting-started/docker.md) |
| 本机没有 Kubernetes 集群 | [用 Minikube 搭建开发环境](#本机-minikube) |
| 已有 Kubernetes 集群，需要安装 SQLRec 和依赖组件 | [使用已有集群](#已有-kubernetes-集群) |
| 已有集群、PostgreSQL、Hive Metastore 和 HDFS | [独立部署 SQLRec](#独立部署-sqlrec) |

首次部署需要访问镜像仓库和资源下载地址。已有源码时，直接进入仓库根目录。

```bash
git clone https://github.com/sqlrec/sqlrec.git
cd sqlrec
```

后续命令都在**仓库根目录**执行。请在同一个终端完成所选流程，以保留环境变量。

## 部署完整开发环境

先从下面两种方式中选一种准备集群，再[安装组件](#安装组件)。全量脚本使用开发凭据、NodePort 和部分单实例服务，生产环境请先评估权限、网络和存储方案。

### 本机 Minikube

- **Linux（AMD64 或 ARM64）** 使用 Docker。若脚本首次安装了 Docker，按提示重新登录，再运行一次脚本。
- **macOS** 需要 Apple Silicon、macOS 14 或更高版本和 Homebrew。脚本使用 vfkit，无需 Docker Desktop。

```bash
bash deploy/deploy_minikube.sh
kubectl get nodes -o wide
```

节点显示 `Ready` 后，直接跳到[安装组件](#安装组件)。Minikube 默认挂载本机的 `deploy/data` 目录，客户端和 JAR 无需上传。

### 已有 Kubernetes 集群

部署机需要配置 kubeconfig，并安装 `kubectl`、`helm`、`curl`、`tar`、`gzip`、`envsubst` 和 `psql`。先确认当前集群、工作节点和存储类。

```bash
kubectl config current-context
kubectl get nodes -o wide
kubectl get storageclass
```

| 检查项 | 要求 |
| --- | --- |
| 部署权限 | 可以创建命名空间、安装 Operator 和 CRD、配置 RBAC |
| 节点地址 | 选择 `Ready` 工作节点的 `INTERNAL-IP`。HDFS 用它定位节点，部署机和 Pod 都要能通过该地址访问 NodePort |
| 共享存储 | 为客户端和 JAR 选择支持多节点读写（`ReadWriteMany`，RWX）的 StorageClass。默认申请 `128Gi` |
| 数据卷 | PostgreSQL、RustFS 等使用集群默认 StorageClass，可与共享存储不同 |

将下面的地址、存储类和节点架构替换为实际值。`CONTAINER_ARCH` 按集群节点选择 `amd64` 或 `arm64`。

```bash
export NAMESPACE=sqlrec
export NODE_IP=10.0.0.10
export STORAGE_MODE=shared
export STORAGE_CLASS=nfs-rwx
export CONTAINER_ARCH=amd64
```

### 安装组件

**先确认当前集群是部署目标。** 默认脚本会给 SQLRec 创建 ServiceAccount，并通过固定的 `sqlrec-role` 绑定授予集群级 `edit` 权限。已有授权账号时，提前设置 `SQLREC_SERVICE_ACCOUNT` 可复用该账号。

```bash
kubectl config current-context

# 下载客户端和 JAR，配置 Helm 仓库并安装 Operator
bash deploy/download_resource.sh

# 部署依赖和 SQLRec
bash deploy/deploy_components.sh
```

默认安装 PostgreSQL、RustFS、JuiceFS、Hive Metastore、HDFS、Flink SQL Gateway、Kafka、Redis 和 Milvus。Milvus 位于单独的 `${NAMESPACE}-milvus` 命名空间。

默认文件系统为 `jfs://myjfs`，访问 HDFS 时使用 `hdfs://myhdfs`。

### 验证部署

```bash
kubectl get pods,pvc -n "${NAMESPACE:-sqlrec}"
bash bin/beeline.sh -e 'SHOW TABLES;'
```

SQLRec Pod 就绪且 `SHOW TABLES` 成功返回，即可[连接服务](../guides/clients.md)。新环境的表列表可以为空。默认 JDBC 端口为 `30000`，REST 端口为 `30001`。

## 独立部署 SQLRec

已有 PostgreSQL、Hive Metastore 和 HDFS 时，直接运行 `deploy/sqlrec/deploy_core.sh`，跳过上面的全量部署。该脚本会在指定数据库中补建缺失的表，并等待 SQLRec 就绪。

### 1. 准备账号和连接信息

- 在目标命名空间准备已授权的 ServiceAccount。确认当前 kubectl 上下文正确，部署机已安装 `kubectl`、`envsubst` 和 `psql`。
- 确认数据库已就绪。部署机使用 `psql`，SQLRec 使用 JDBC，两者应连接同一个数据库。
- 通过部署系统注入数据库密码 `META_DB_PASSWORD` 和服务登录密码 `AUTH_PASSWORD`。部署脚本的命令跟踪可能记录凭据，请限制日志访问。

请使用 [SQLRec 最新发布版](https://github.com/sqlrec/sqlrec/releases/latest)。将下面的 `X.Y.Z` 替换为发布标签去掉开头 `v` 后的版本号。示例使用 Linux AMD64 节点，请按实际环境调整路径、地址和端口。

```bash
export NAMESPACE=sqlrec-prod SQLREC_SERVICE_ACCOUNT=sqlrec-prod
export SQLREC_VERSION=X.Y.Z DEPLOY_TIMEOUT=3600
export SQLREC_THRIFT_PORT=30000 SQLREC_REST_PORT=30001 SQLREC_DEBUG_PORT=30002
export AUTH_ENABLED=true AUTH_USERNAME=sqlrec

export POSTGRESQL_HOST=pg.example.com POSTGRESQL_PORT=5432 POSTGRESQL_DB=sqlrec
export META_DB_USER=sqlrec
export META_DB_URL="jdbc:postgresql://${POSTGRESQL_HOST}:${POSTGRESQL_PORT}/${POSTGRESQL_DB}"
export HIVE_METASTORE_URI=thrift://hms.example.com:9083
export MODEL_BASE_PATH=hdfs://production/user/sqlrec/models

export RESOURCE_PV_NAME=sqlrec-resource-pv RESOURCE_PVC_NAME=sqlrec-resource-pvc
export BASE_DIR=/opt/sqlrec CONTAINER_ARCH=amd64
export RESOURCE_DIR="${BASE_DIR}/data/resource"
export JAVA_VERSION=8.472.08.1 HADOOP_VERSION=3.4.3
export CONTAINER_JAVA_HOME="${RESOURCE_DIR}/amazon-corretto-${JAVA_VERSION}-linux-x64"
export HADOOP_HOME="${RESOURCE_DIR}/hadoop-${HADOOP_VERSION}"
```

ARM64 节点请将 `CONTAINER_ARCH` 改为 `arm64`，并把 JDK 目录后缀改为 `linux-aarch64`。

### 2. 选择一种方式部署

**首次上传客户端或更新 Hadoop 配置**时，部署机还需要 `curl` 和 `tar`。将集群的 `core-site.xml` 和 `hdfs-site.xml` 放入 `HADOOP_CONFIG_DIR`，新建资源卷时指定支持 RWX 的存储类。

```bash
export STORAGE_MODE=shared STORAGE_CLASS=nfs-rwx
export RESOURCE_STORAGE_SIZE=20Gi
export HADOOP_CONFIG_DIR=/etc/hadoop/conf
bash deploy/sqlrec/deploy_core.sh
```

**已有可用的资源卷**时，保留第 1 步的配置，改用下面的命令。脚本只检查 PVC 是否存在，跳过下载和上传。

```bash
bash deploy/sqlrec/deploy_core.sh --reuse-resources
```

复用前检查挂载在 `RESOURCE_DIR` 的卷。

- 卷根目录包含完整解压的 Linux JDK 和 Hadoop 客户端，路径与第 1 步一致。
- `bin/java` 和 `bin/hadoop` 可执行，Hadoop 的 `etc/hadoop/` 下有上述两个 XML 文件。
- 使用 HDFS 时保留 Hadoop 自带的 JAR 即可。使用 JuiceFS 时还需将 `juicefs-hadoop-*.jar` 放入 `${HADOOP_HOME}/share/hadoop/common/lib/`。

### 3. 检查服务

```bash
kubectl rollout status deployment/sqlrec -n "${NAMESPACE}"
kubectl get service sqlrec -n "${NAMESPACE}"
```

将示例 IP 换成部署机可访问的节点地址。健康检查应返回 `{"status":"ok"}`。

```bash
curl -fsS "http://10.0.0.10:${SQLREC_REST_PORT}/health"
```

## 常用配置与更新

### 更新开发环境

沿用首次部署时的命名空间、版本、架构和路径。默认值见 `deploy/env.sh`。

| 要做什么 | 在仓库根目录执行 |
| --- | --- |
| 修改 SQLRec 配置后重新部署，复用已有客户端和资源卷 | `bash deploy/sqlrec/deploy.sh` |
| 更新客户端、JAR 或配置后同步资源 | `bash deploy/storage/sync.sh` |
| 保存 Minikube 镜像，下次启动时自动加载 | `bash deploy/cache_images.sh save` |

同步会覆盖同名文件，同一命名空间内一次只运行一个同步任务。镜像缓存不包含数据库数据，删除 Minikube 集群会丢失节点动态卷中的数据。

### 入口认证

全量开发环境默认开启认证，账号为 `sqlrec`，密码为 `abc123456`。独立部署时显式设置 `AUTH_ENABLED=true` 或 `false`。

开启认证后，用 `AUTH_USERNAME` 和 `AUTH_PASSWORD` 指定凭据。多个账号用逗号分隔，用户名和密码按位置一一对应。客户端每次只传一组凭据。

修改凭据后，重新运行对应的部署脚本更新 Secret，再重启 SQLRec 让新凭据生效。

```bash
kubectl rollout restart deployment/sqlrec -n "${NAMESPACE:-sqlrec}"
```

HTTP 和 UI 使用 Basic 认证，JDBC 使用 SASL PLAIN。所有账号权限相同。请使用 HTTPS 或 TLS 隧道保护凭据。`/health` 和 `/metrics` 允许匿名访问。

### Gateway 转发配置

全量部署默认连接 `NODE_IP:30018`。接入外部 Flink SQL Gateway 时，设置 `FLINK_SQL_GATEWAY_ADDRESS` 和 `FLINK_SQL_GATEWAY_PORT`，使用 HiveServer2/Thrift 接口。

不需要转发时，将 `FLINK_SQL_GATEWAY_ADDRESS` 设为空字符串并重新部署 SQLRec。已有 Flink 组件会保留。哪些请求需要 Gateway，见[转发边界](../reference/architecture.md#gateway-转发边界)。

## 常见问题

| 现象 | 先检查什么 |
| --- | --- |
| 客户端或 JAR 缺失 | 全量部署时重新运行 `bash deploy/download_resource.sh`。独立部署时核对资源卷内的客户端目录 |
| PVC 或同步 Pod 一直是 `Pending` | 用 `kubectl describe pvc <名称> -n <命名空间>` 检查存储类、RWX 支持和可用容量 |
| PostgreSQL 连接失败 | 检查数据库是否就绪、部署机能否访问端口，以及数据库名和凭据是否正确 |
| HDFS 找不到节点 | 对照 `kubectl get nodes -o wide`，确认 `NODE_IP` 与工作节点的 `INTERNAL-IP` 一致 |
| 服务未就绪 | 用 `kubectl logs deployment/sqlrec -n <命名空间>` 查看启动日志 |

更多指标、Trace 和日志查询方法见[可观测性](./observability.md)。

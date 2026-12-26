# 服务部署

部署分为两步：准备 Kubernetes 集群，再部署 SQLRec 和依赖组件。Minikube 和已有集群使用相同的 `download_resource.sh`、`deploy_components.sh`，客户端文件的存储方式由 `STORAGE_MODE` 决定。

## 系统要求

部署机器支持 AMD64/ARM64 Linux 和 Apple Silicon macOS。首次部署需要能访问镜像仓库、Helm 仓库和资源下载地址。

| 部署方式 | 准备工作 |
|----------|----------|
| Minikube 开发环境 | Linux 使用 Docker driver；macOS 使用 vfkit、vmnet-shared 网络和 VirtioFS 挂载。`deploy_minikube.sh` 安装缺少的工具并启动集群 |
| 已有 Kubernetes 集群 | 配置 kubeconfig，安装 `kubectl`、`helm`、`curl`、`tar`、`gzip`、`envsubst`、`psql`；无需安装 Minikube |

macOS 的 Minikube 部署需要 macOS 14 或更高版本，以及预先安装 Homebrew。脚本安装的主要依赖等效于：

```bash
brew install minikube vfkit docker docker-buildx helm gettext libpq
```

缺少 `kubectl` 时脚本还会安装 `kubernetes-cli`，并配置 Buildx 和 `vmnet-helper`。macOS 不需要 Docker Desktop。具体工具版本要求以 `deploy/` 中的检查逻辑为准。

## 快速部署（Minikube）

```bash
git clone https://github.com/sqlrec/sqlrec.git
cd sqlrec/deploy

# 安装工具、启动集群并配置默认 StorageClass
bash ./deploy_minikube.sh
kubectl get nodes -o wide

# 下载客户端/JAR，添加 Helm 仓库并安装所需 Operator
bash ./download_resource.sh

# 部署 SQLRec 和依赖组件
bash ./deploy_components.sh
kubectl get pods --all-namespaces

# 待必需组件就绪后验证连接
cd ..
bash ./bin/beeline.sh
```

在 Beeline 中执行 `SHOW TABLES;` 成功，表示 SQLRec 基本服务已就绪。

Minikube 的配置说明：

- 脚本将本机 `data` 目录挂载到 Minikube 中的相同路径；客户端和 JAR 直接使用本机文件，不再上传一份到 PVC。
- macOS 默认使用宿主机物理核心数、总内存的 80% 和 256GB 磁盘。可通过 `MINIKUBE_CPUS`、`MINIKUBE_MEMORY_PERCENT`、`MINIKUBE_MEMORY`、`MINIKUBE_DISK_SIZE` 覆盖；显式设置 `MINIKUBE_MEMORY` 时优先使用该值。实际资源需求取决于启用的组件和数据量。
- 动态卷默认使用项目安装的 `local-path` StorageClass，数据位于节点的 `/data/local-path-provisioner`；启动前可用 `LOCAL_PATH_PROVISIONER_DATA_DIR` 指定其他绝对路径。这些动态卷与挂载本机资源目录的 hostPath PV 不同。
- NodePort 使用 Minikube 节点地址，不保证局域网其他机器可通过宿主机物理 IP 访问。

::: details 手动保存镜像缓存

组件部署完成后，按需执行：

```bash
# 在 deploy 目录执行；保存已拉取的工作负载镜像
bash ./cache_images.sh save
```

缓存保存到 `data/image-cache/<arch>`。之后运行 `deploy_minikube.sh` 会自动加载已有缓存；`deploy_components.sh` 只提示保存命令，不会自动保存。镜像缓存不包含数据库数据，删除 Minikube 集群会丢失节点动态卷中的数据。
:::

## 在已有 Kubernetes 集群上部署

此流程在当前 kubeconfig context 指向的集群中安装组件，不会创建集群。

### 部署前准备

1. 确认部署账号可以创建命名空间、安装 Operator/CRD 和创建脚本所需的 RBAC 资源。`download_resource.sh` 除了下载文件，还会安装 CloudNativePG、Flink 等 Operator，并配置 Helm 仓库。
2. 准备支持 **ReadWriteMany（RWX）** 的 StorageClass，通过 `STORAGE_CLASS` 指定，供客户端和 JAR 跨节点共享。脚本会检查 StorageClass 是否存在，实际 RWX 能力需由集群管理员确认。
3. 确保集群有可用的默认 StorageClass，供 PostgreSQL、RustFS 等组件创建数据卷。它可以与客户端使用的 RWX StorageClass 不同。
4. 选择部署机器和 Pod 都能访问的工作节点地址作为 `NODE_IP`，并确认所用 NodePort 可达。自动发现只选择 Ready、未被 cordon 的工作节点，排除管控面节点；默认取工作节点的 InternalIP。部署机器无法访问 InternalIP 时应显式设置可达地址。
5. 如果部署机器和集群节点架构不同，在下载资源前设置 `CONTAINER_ARCH=amd64` 或 `arm64`，用于选择容器内 Java 和 Hadoop 原生库。它不会改变部署机器使用的 Java 架构，也不会自动统一集群中不同节点的架构。

### 部署示例

以下命令在同一个终端执行，将示例 context、地址和 StorageClass 替换为实际值：

```bash
cd /path/to/sqlrec
kubectl config use-context your-cluster-context
kubectl get nodes -o wide
kubectl get storageclass

export NAMESPACE=sqlrec
export NODE_IP=10.0.0.10
export STORAGE_MODE=shared
export STORAGE_CLASS=nfs-rwx
export CONTAINER_ARCH=amd64

bash ./deploy/download_resource.sh
bash ./deploy/deploy_components.sh

kubectl get pods -n "${NAMESPACE}"
kubectl get pvc -n "${NAMESPACE}"
bash ./bin/beeline.sh
```

`K8S_APISERVER_ADDR` 默认从当前 kubeconfig 中读取，格式为 `k8s://https://...`；它用于访问 Kubernetes API，与 NodePort 使用的 `NODE_IP` 不同。

`deploy_components.sh` 默认部署 PostgreSQL、RustFS/JuiceFS、Hadoop 配置、Spark 配置、HMS、HDFS、Flink SQL Gateway、Kafka、Redis 和 Milvus，最后调用 `sqlrec/deploy.sh` 部署 SQLRec。Milvus 位于 `${NAMESPACE}-milvus` 命名空间。MongoDB、Kyuubi、Jupyter、监控等组件通过各自脚本单独启用。默认文件系统仍为 `jfs://myjfs`，HDFS 使用 `hdfs://myhdfs` 显式访问。

HDFS 使用单 NameNode、单 DataNode，部署到 `NODE_IP` 对应节点；重复部署保留已有元数据。需要更高容量或可用性时，应单独规划 HDFS 集群。

### 全量部署后单独更新 SQLRec

在项目根目录执行 `deploy/sqlrec/deploy.sh` 即可应用 SQLRec 配置变更。请沿用原部署的命名空间、路径、客户端版本、架构和数据库配置。例如，开启 Trace 后单独部署 SQLRec 可执行以下命令。

```bash
DEBUG_TRACE=true bash deploy/sqlrec/deploy.sh
```

脚本读取 `deploy/env.sh`，设置 PostgreSQL、HMS 和 Trace 地址，再调用 `deploy_core.sh --reuse-resources`。它会复用已有数据库和资源 PVC，检查连接、补建缺失的表并等待 SQLRec 就绪，跳过依赖组件安装和客户端上传。

## 存储与资源同步

### 两种存储模式

| 项目 | `hostpath`（Minikube） | `shared`（已有集群） |
|------|-----------------------|---------------------|
| 模板 | `deploy/storage/hostpath_pvc.yaml` | `deploy/storage/shared_pvc.yaml` |
| 资源 | 静态 hostPath PV + PVC，ReadWriteOnce | 由指定 StorageClass 提供 PVC，ReadWriteMany |
| 文件来源 | Minikube 挂载的本机目录 | 从部署机器上传到共享 PVC |
| 上传行为 | 只复制本机配置，跳过上传 | 通过 `kubectl cp` 将选中的资源全量复制到临时 Pod 挂载的 PVC |

未指定 `STORAGE_MODE` 时，context 名为 `minikube` 使用 `hostpath`，其他 context 使用 `shared`。`deploy_minikube.sh` 自身始终使用 `hostpath`。远程集群应使用 `shared`，部署机器的本机目录不会自动出现在远程节点上。

客户端和依赖 JAR 共用一个资源 PVC，`RESOURCE_PVC_NAME` 默认值为 `sqlrec-resource-pvc`，`RESOURCE_STORAGE_SIZE` 默认为 `128Gi`。脚本复用已有 PVC，保留原容量。若访问模式或指定的 StorageClass 不匹配，脚本会停止。hostPath PV 使用 `Retain` 回收策略，`RESOURCE_PV_NAME` 默认为 `sqlrec-resource-pv`。

RustFS 以单节点模式提供 S3 存储，部署脚本创建 JuiceFS 和 Milvus 所需的 bucket。数据卷统一使用集群默认 StorageClass，客户端/JAR 的 `STORAGE_CLASS` 不影响 RustFS。容量通过 `RUSTFS_DATA_STORAGE_SIZE`、`RUSTFS_LOG_STORAGE_SIZE` 设置，默认分别为 `128Gi`、`1Gi`。

### 资源同步

部署脚本会自动准备客户端、JAR 和配置；无需手动应用 PV/PVC 模板或单独准备 HMS 配置。已有资源更新后，可在项目根目录执行 `bash ./deploy/storage/sync.sh`。全量部署时，HMS 和 HDFS 各调用一次同步脚本。`hostpath` 模式只复制本地配置，`shared` 模式会全量上传两次。SQLRec 直接复用已有资源。同步会覆盖同名文件，保留 PVC 中的其他文件。同一命名空间内不要并发执行。传输中断可能留下不完整的文件，需重新执行同步。

本地 `deploy/data/resource/` 对应 PVC 根目录，设置 `BASE_DIR` 后路径为 `${BASE_DIR}/data/resource/`。各客户端目录和依赖 JAR 直接放在这一层。生成的配置保存在 `data/conf/`，同步前复制到各客户端目录。共享模式每次都会复制选中的客户端目录和根目录下的 JAR，跳过下载的压缩包和宿主机工具。同步 Pod 的镜像需要包含 `tar`。

从双 PVC 升级时，重新运行 `download_resource.sh`，将自定义 JAR 复制到 `data/resource/`，再执行 `deploy_components.sh`。脚本不会迁移或删除原目录和旧 PVC。

```bash
bash ./deploy/storage/sync.sh
```

## 生产环境配置

已有集群部署流程可以复用，但生产环境仍需由 SRE 审查组件容量、持久化存储、网络、凭据和权限。当前默认部署包含单实例服务和 NodePort，应按实际运维方案调整。

### 独立部署 SQLRec

已有 Kubernetes、PostgreSQL、Hive Metastore 和 HDFS 时，直接在项目根目录执行 `deploy/sqlrec/deploy_core.sh`。先确认当前 kubectl context。生产环境自行导出变量，跳过开发环境的 `deploy.sh`、`download_resource.sh` 和 `deploy_components.sh`。

#### 资源 PV 文件清单

SQLRec 和模型 Pod 通过 `RESOURCE_PVC_NAME` 挂载同一个资源卷。**PV 根目录对应容器内的 `RESOURCE_DIR`**。手动准备时，把完整解压的 Linux JDK 和 Hadoop 客户端目录并排放在卷根目录，保留脚本、JAR、库文件及执行权限。只放压缩包或单独复制两个可执行文件都无法运行。

以下以 Linux amd64 为例，仅列出关键路径。目录名要与 `CONTAINER_JAVA_HOME`、`HADOOP_HOME` 一致。arm64 节点设置 `CONTAINER_ARCH=arm64`，JDK 目录后缀改为 `linux-aarch64`，并使用对应架构的 Hadoop 发行包。

```text
${RESOURCE_DIR}/
├── amazon-corretto-8.472.08.1-linux-x64/   (${CONTAINER_JAVA_HOME})
│   ├── bin/java
│   ├── jre/
│   └── lib/
└── hadoop-3.4.3/                          (${HADOOP_HOME})
    ├── bin/hadoop
    ├── libexec/
    ├── lib/native/
    ├── share/hadoop/
    └── etc/hadoop/
        ├── core-site.xml
        ├── hdfs-site.xml
        └── hive-site.xml                   # 可选
```

- `bin/java` 和 `bin/hadoop` 必须能由容器用户执行。Hadoop 通过 `hadoop classpath` 加载客户端依赖。
- `core-site.xml` 和 `hdfs-site.xml` 必须可读、非空，且指向目标集群。按需提供 `hive-site.xml`。自动上传时若该文件缺失或为空，脚本写入 `<configuration/>` 清除旧配置。
- 独立部署只同步上述两个目录。全量开发环境还会同步 Hive、Spark、可选的 Kyuubi 和卷根目录下的依赖 JAR。模型文件保存在 `MODEL_BASE_PATH` 指向的文件系统中。

#### PV 中需要哪些 JAR

使用标准 SQLRec 镜像、HDFS 和已有 Hive Metastore 独立部署时，保留 Hadoop 发行包中的全部 JAR 即可，**无需在 PV 根目录额外放置 JAR**。

| 使用场景 | 所需 JAR 及位置 |
|---|---|
| HDFS（`hdfs://`） | 保留 `HADOOP_HOME` 下的 `share/hadoop/common/hadoop-common-*.jar`、`share/hadoop/hdfs/hadoop-hdfs-client-*.jar` 及其依赖。启动脚本通过 `hadoop classpath` 加载它们。 |
| PostgreSQL 和已有 Hive Metastore | 镜像内的 SQLRec 前端 JAR 已包含 PostgreSQL JDBC 驱动和 Hive Metastore 客户端。 |
| JuiceFS（`jfs://`） | 将匹配版本的 `juicefs-hadoop-*.jar` 放入 `${HADOOP_HOME}/share/hadoop/common/lib/`。全量开发环境会自动复制。独立部署时，可在上传前放入本机已解压的 Hadoop 客户端目录，或直接放入挂载卷的对应目录。 |

独立部署的 `sync.sh --client-only` 只复制两个客户端目录，跳过 PV 根目录的散装 JAR。SQLRec 默认也不会扫描卷根目录。**全量开发环境**还会检查以下根目录 JAR，复用该环境的共享卷时需要保留这些文件。

- JuiceFS 和 HMS 使用 `juicefs-hadoop-*.jar`、`postgresql-*.jar` 和 `commons-collections-*.jar`。HMS 初始化时还会将 Commons Collections 复制到 Hive 的 `lib/`。
- Flink SQL Gateway 除了使用 JuiceFS JAR，还使用 `flink-shaded-hadoop-2-uber-*.jar`、`flink-sql-connector-hive-*.jar` 和 `sqlrec-flink-*.jar`。

#### 配置挂载路径和服务地址

以下示例假设已有授权的 ServiceAccount 和可连接的 SQLRec 数据库。通过部署系统注入 `META_DB_PASSWORD` 和 `AUTH_PASSWORD`，按实际环境修改路径、版本、端口和地址。脚本开启了命令跟踪，部署日志可能包含密码，请限制访问。

```bash
export NAMESPACE=sqlrec-prod
export SQLREC_VERSION=0.2.0
export SQLREC_SERVICE_ACCOUNT=sqlrec-prod
export SQLREC_THRIFT_PORT=30000 SQLREC_REST_PORT=30001 SQLREC_DEBUG_PORT=30002
export DEPLOY_TIMEOUT=3600

export RESOURCE_PV_NAME=sqlrec-resource-pv
export RESOURCE_PVC_NAME=sqlrec-resource-pvc
export BASE_DIR=/opt/sqlrec
export RESOURCE_DIR="${BASE_DIR}/data/resource"
export CONTAINER_ARCH=amd64
export JAVA_VERSION=8.472.08.1 HADOOP_VERSION=3.4.3
export CONTAINER_JAVA_HOME="${RESOURCE_DIR}/amazon-corretto-${JAVA_VERSION}-linux-x64"
export HADOOP_HOME="${RESOURCE_DIR}/hadoop-${HADOOP_VERSION}"

export POSTGRESQL_HOST=pg.example.com POSTGRESQL_PORT=5432 POSTGRESQL_DB=sqlrec
export META_DB_USER=sqlrec
export META_DB_URL="jdbc:postgresql://${POSTGRESQL_HOST}:${POSTGRESQL_PORT}/${POSTGRESQL_DB}"
export HIVE_METASTORE_URI=thrift://hms.example.com:9083
export MODEL_BASE_PATH=hdfs://production/user/sqlrec/models
export AUTH_ENABLED=true AUTH_USERNAME=sqlrec
```

#### 首次上传或复用资源

**首次上传或更新配置**时，部署机需要 kubectl、psql、envsubst、curl 和 tar。将集群 XML 放在部署机的 `HADOOP_CONFIG_DIR`。脚本在 `${BASE_DIR}/data/resource` 准备客户端，把 XML 复制到 Hadoop 的 `etc/hadoop/`，再通过临时 Pod 上传到 PV。新建 PVC 需要支持 ReadWriteMany 的 StorageClass。已有兼容 PVC 时可省略 `STORAGE_CLASS`。

```bash
export STORAGE_MODE=shared
export STORAGE_CLASS=nfs-rwx
export RESOURCE_STORAGE_SIZE=20Gi
export HADOOP_CONFIG_DIR=/etc/hadoop/conf
bash deploy/sqlrec/deploy_core.sh
```

**复用已准备好的 PV** 时，保留上述服务和挂载路径变量。下面的命令只检查 PVC 是否存在，跳过下载、上传和卷内文件检查。手动准备的卷也可以直接使用此命令。

```bash
bash deploy/sqlrec/deploy_core.sh --reuse-resources
```

如果已有运行中的 SQLRec Pod，可以在容器内检查挂载。`JAVA_HOME` 对应部署时的 `CONTAINER_JAVA_HOME`。仅更新 XML 后，执行 `kubectl rollout restart deployment/sqlrec -n "${NAMESPACE}"` 让新配置生效。

```bash
kubectl exec -n "${NAMESPACE}" deployment/sqlrec -- sh -ec '
  test -x "$JAVA_HOME/bin/java"
  test -x "$HADOOP_HOME/bin/hadoop"
  ls "$HADOOP_HOME"/share/hadoop/common/hadoop-common-*.jar
  ls "$HADOOP_HOME"/share/hadoop/hdfs/hadoop-hdfs-client-*.jar
  for file in core-site.xml hdfs-site.xml; do
    test -r "$HADOOP_HOME/etc/hadoop/$file"
    test -s "$HADOOP_HOME/etc/hadoop/$file"
  done
  echo "SQLRec client files OK"
'
```

SQLRec 读取数值和布尔配置时，变量未设置或为空字符串都会使用配置的默认值。字符串配置保留空字符串。

如需 Flink 转发，设置 `FLINK_SQL_GATEWAY_ADDRESS`。`FLINK_SQL_GATEWAY_PORT` 默认值为 `30018`。配置 `TRACE_ENDPOINT` 后，`DEBUG_TRACE` 仍默认为 `false`。

Milvus、Redis 和 Kafka 通过建表 SQL 的 Connector 参数接入。`sqlrec/uninstall.sh` 仅用于开发环境。

### 依赖服务

| 服务 | 用途 |
|------|------|
| Kubernetes | 部署和管理模型训练、导出及服务 |
| PostgreSQL | 模型、服务、函数等元数据 |
| Hive Metastore | Hive 表元数据 |
| Flink SQL Gateway | 可选；执行需要转发的 Flink SQL/RPC |
| 分布式存储 | 模型文件和训练数据，默认使用 RustFS + JuiceFS |

Kafka、Redis、Milvus、Spark、Kyuubi、Jupyter 等按业务需求使用，其中 Kafka、Redis、Milvus 已包含在默认组件部署流程中。

### 脚本参数与容器配置

脚本读取 `deploy/env.sh`，可在执行前用同名环境变量覆盖它支持的参数，例如：

```bash
export NAMESPACE=dev
export SQLREC_VERSION=your-version
bash ./deploy/download_resource.sh
bash ./deploy/deploy_components.sh
```

需在下载资源和部署时保持命名空间、版本、路径和架构配置一致。主要脚本参数和容器配置如下：

| 参数 | 作用 |
|------|------|
| `NODE_IP` | NodePort 访问地址，应同时对部署机器和 Pod 可达 |
| `SQLREC_POSTGRESQL_USER` / `SQLREC_POSTGRESQL_PASSWORD` | SQLRec 元数据库凭据 |
| `HMS_POSTGRESQL_USER` / `HMS_POSTGRESQL_PASSWORD` | HMS 元数据库凭据 |
| `SQLREC_POSTGRESQL_PORT` / `HMS_POSTGRESQL_PORT` | 数据库 NodePort |
| `HMS_PORT` | HMS NodePort |
| `FLINK_SQL_GATEWAY_ADDRESS` | Gateway 主机地址；部署时默认 `NODE_IP`，空地址禁用转发 |
| `FLINK_SQL_GATEWAY_PORT` | Gateway NodePort 和 SQLRec 连接端口，默认 `30018` |
| `FLINK_SQL_GATEWAY_CONNECT_TIMEOUT` | SQLRec 容器运行时配置；连接和 RPC 读取超时，默认 `600000` 毫秒（10 分钟） |
| `SQLREC_THRIFT_PORT` / `SQLREC_REST_PORT` | JDBC/Beeline / REST 的进程监听端口和 NodePort，默认 `30000` / `30001` |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | 共享 S3 凭据 |
| `DEPLOY_TIMEOUT` | 部署等待超时，默认 `3600` 秒 |

两种部署方式共用 `deploy/sqlrec/deploy_core.sh` 完成授权、建表和发布。开发环境的 `deploy/sqlrec/deploy.sh` 负责部署 PostgreSQL 并复用已有资源 PVC。独立部署时，分别为 psql 设置 `POSTGRESQL_HOST`、`POSTGRESQL_PORT`、`POSTGRESQL_DB`，为 JDBC 设置 `META_DB_URL`。两者应连接同一个数据库。如需指定 SSL 模式，保持 psql 的 `PGSSLMODE` 与 JDBC URL 的 `sslmode` 参数一致。

直接启动 SQLRec 时，远程元数据模式需设置 `META_DB_URL`、`HIVE_METASTORE_URI`；`FLINK_SQL_GATEWAY_ADDRESS`、`TRACE_ENDPOINT` 默认空值，分别关闭转发和 Trace。文件模式改用 `SQL_SCHEMA_DIR`。

客户端连接见 [CLI、Beeline 与 Python](../guides/clients.md)，源码环境和测试见[开发与测试](../development/testing.md)。

独立部署时，通过 `SQLREC_SERVICE_ACCOUNT` 指定已授权的账号。设置 `CREATE_SQLREC_SERVICE_ACCOUNT=true` 会创建账号，并通过固定的 `sqlrec-role` 绑定授予集群级 `edit` 权限。跨命名空间复用该绑定会覆盖原来的授权对象。

### 执行变量与结果参数

SQL 的 `GET` 和标量函数 `get` 只读取执行上下文中的变量。升级后，原来依赖同名环境变量的业务参数可通过 SQL `SET`、请求 `params` 或 SQL 中的默认值提供。

SQL 和函数 REST API 默认在响应的 `params` 字段中返回执行变量。将服务进程的环境变量 `EXECUTE_RESULT_INCLUDE_PARAMS` 设为 `false` 并重启服务，即可省略该字段。此设置不影响变量的使用，SQL `SET` 和请求 `params` 无法覆盖它。

### 入口认证

直接启动服务默认关闭认证；全量部署默认开启，开发凭证为 `sqlrec` / `abc123456`。独立部署启用认证时需显式设置账号和密码。以下示例适用于全量部署后的开发环境。

| 环境变量 | 服务默认值 | 说明 |
| --- | --- | --- |
| `AUTH_ENABLED` | `false` | 开启 HTTP Basic 和 JDBC/Thrift SASL PLAIN。直接启动时，空字符串会关闭认证。独立部署脚本要求明确设置 `true` 或 `false`。 |
| `AUTH_USERNAME` | 空字符串 | 逗号分隔的用户名 |
| `AUTH_PASSWORD` | 空字符串 | 与用户名按位置配对的密码 |

```bash
AUTH_ENABLED=true AUTH_USERNAME=alice AUTH_PASSWORD='replace-with-your-password' \
  bash deploy/sqlrec/deploy.sh
```

多个账号可设置 `AUTH_USERNAME=alice,bob`、`AUTH_PASSWORD=alice-secret,bob-secret`。两份列表长度须一致，每项非空白，用户名不能重复或包含冒号。逗号不能转义，空格属于凭证，控制字符不允许；不合法的配置会导致启动失败。

主服务和 Demo 的 Kubernetes 模板都使用 `sqlrec-env` Secret 保存认证配置，只有主服务模板写入元数据库凭据。两者均将 `env.sh` 只读挂载到 `/etc/sqlrec/secret/env.sh`，由 `bin/server.sh` 通过 `SQLREC_ENV_CONF` 在启动时加载。SQL `SET` 和请求 `params` 不能覆盖认证配置。部署日志和卸载时生成的 `sqlrec.yaml.tmp` 可能包含凭据。

仅修改凭据时，重新运行部署脚本更新 Secret，再执行 `kubectl rollout restart deployment/sqlrec -n "${NAMESPACE:-sqlrec}"` 让新凭据生效。

- HTTP 和 UI 使用 Basic 认证，缺少或错误凭证返回 `401`。`GET /health` 和 `GET /metrics` 允许匿名访问。
- 所有认证客户端拥有相同能力，尚无角色或资源级权限控制。
- Basic 和 SASL PLAIN 不加密传输，需要时使用 HTTPS 或 TLS 隧道保护连接。

Beeline、PyHive 等客户端示例见[客户端连接](../guides/clients.md)。

### 健康检查

SQLRec 主部署通过就绪探针请求 REST 端口的 `GET /health`。该接口返回 `200` 和 `{"status":"ok"}`。Pod 就绪后才接收 Service 流量，运行中连续探测失败 3 次后暂停接收流量。使用此模板部署时，通过 `SQLREC_VERSION` 选择包含 `/health` 接口的新镜像。

### Gateway 转发配置

`deploy_components.sh` 默认安装 Flink SQL Gateway，并配置 SQLRec 的连接地址。Gateway 仅供需要 Flink 执行的请求使用；本地 SQL、[元数据查询](../reference/sql.md#元数据查询)（如 `SHOW CREATE TABLE`、`DESCRIBE`）、JDBC 元数据和持久表、库、UDF 的纯元数据 DDL 不依赖 Gateway。

默认配置无需调整。连接外部 Gateway 时，设置上表中的地址和端口，使用该服务的 HiveServer2/Thrift 接口。全量部署后，将地址设为空并重新部署 SQLRec，可关闭远程转发；这不会跳过默认 Flink 组件部署或删除已有组件。

```bash
export FLINK_SQL_GATEWAY_ADDRESS=""
bash ./deploy/sqlrec/deploy.sh
```

SQL 执行范围见[架构说明](../reference/architecture.md#gateway-转发边界)，SET/RESET 行为见[SQL 参考](../reference/sql.md#set)。

### 本地 SQL 文件元数据

| 环境变量 | 默认值 | 说明 |
|----------|--------|------|
| `SQL_SCHEMA_DIR` | 空字符串 | 非空时从该目录递归加载 SQL 定义；为空时使用远程元数据 |
| `SQL_SCHEMA_DDL_ENABLED` | `false` | 仅在文件模式下开放库、表、Java UDF、SQL 函数和 API 的内存 DDL |

在容器环境或 `SQLREC_ENV_CONF` 中配置，修改后重启服务。该开关不支持会话 `SET`。开启后所有会话共享当前进程的变更，SQL 文件保持不变，重启恢复文件定义；不同实例之间不共享变更。`FLUSH` 不撤销内存修改。模型和 Service 等生命周期命令保持原有限制。语句范围见[元数据 DDL](../reference/sql.md#元数据-ddl)。

### SQL 初始化

生产数据库需提前就绪。`deploy/sqlrec/deploy_core.sh` 在事务内执行一次 `deploy/sql/master.sql`，只补建缺失的表，保留已有表结构。连接失败或 SQL 报错会停止部署，SQL 报错时回滚本次事务。

只有开发环境的 `deploy/sqlrec/deploy.sh` 等待 PostgreSQL 就绪。默认最多尝试 30 次（`PSQL_MAX_ATTEMPTS`），每次间隔 5 秒（`PSQL_RETRY_INTERVAL`），连接超时为 10 秒（`PGCONNECT_TIMEOUT`）。

## 验证与排障

以下命令在项目根目录执行；未设置 `NAMESPACE` 时使用默认值 `sqlrec`：

```bash
kubectl get pods -n "${NAMESPACE:-sqlrec}"
kubectl get pvc -n "${NAMESPACE:-sqlrec}"
bash ./bin/beeline.sh
```

| 现象 | 检查方法 |
|------|----------|
| 提示缺少或损坏的客户端/JAR | 先运行 `deploy/download_resource.sh`；如仍报错，移除损坏的对应文件或解压目录后重跑 |
| 共享 PVC 或同步 Pod 一直 Pending | `kubectl describe pvc <名称> -n <命名空间>`，确认 StorageClass 的 RWX 能力、容量和权限；使用 WaitForFirstConsumer 的类会在同步 Pod 创建后开始绑定 |
| PostgreSQL 连接重试耗尽 | 确认数据库 Pod 就绪，并检查 `NODE_IP`、NodePort、路由和凭据；SQL 错误应按 `psql` 输出修正 |
| 提示已有同步 Pod | 等待正在进行的同步完成；只有确认前一次同步已停止后，才清理残留 Pod |

部署后查看指标、Trace 和日志的方法见[可观测性](./observability.md)。

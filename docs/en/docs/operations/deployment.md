# Service Deployment

Deployment has two stages: prepare a Kubernetes cluster, then deploy SQLRec and its dependencies. Minikube and existing clusters use the same `download_resource.sh` and `deploy_components.sh`; `STORAGE_MODE` selects how client files are stored.

## System Requirements

The deployment machine can run AMD64/ARM64 Linux or Apple Silicon macOS. The first deployment needs access to image registries, Helm repositories, and resource download URLs.

| Deployment | Preparation |
|------------|-------------|
| Minikube development environment | Linux uses the Docker driver; macOS uses vfkit, vmnet-shared networking, and VirtioFS mounts. `deploy_minikube.sh` installs missing tools and starts the cluster |
| Existing Kubernetes cluster | Configure kubeconfig and install `kubectl`, `helm`, `curl`, `tar`, `gzip`, `envsubst`, and `psql`; Minikube is not required |

Minikube deployment on macOS requires macOS 14 or later and Homebrew. The main packages installed by the script are equivalent to:

```bash
brew install minikube vfkit docker docker-buildx helm gettext libpq
```

The script also installs `kubernetes-cli` if `kubectl` is missing and configures Buildx and `vmnet-helper`. Docker Desktop is not required on macOS. Use the checks under `deploy/` for exact tool version requirements.

## Quick Deployment (Minikube)

```bash
git clone https://github.com/sqlrec/sqlrec.git
cd sqlrec/deploy

# Install tools, start the cluster, and configure its default StorageClass
bash ./deploy_minikube.sh
kubectl get nodes -o wide

# Download clients/JARs, add Helm repositories, and install required operators
bash ./download_resource.sh

# Deploy SQLRec and its dependencies
bash ./deploy_components.sh
kubectl get pods --all-namespaces

# Verify the connection after required components are ready
cd ..
bash ./bin/beeline.sh
```

A successful `SHOW TABLES;` in Beeline confirms that the core SQLRec service is ready.

Minikube configuration:

- The script mounts the host's `data` directory into Minikube at the same path. Clients and JARs use the host files directly, without uploading a second copy to the PVC.
- On macOS, defaults are the host's physical core count, 80% of total memory, and a 256GB disk. Override them with `MINIKUBE_CPUS`, `MINIKUBE_MEMORY_PERCENT`, `MINIKUBE_MEMORY`, or `MINIKUBE_DISK_SIZE`; an explicit `MINIKUBE_MEMORY` takes precedence. Actual resource needs depend on enabled components and data volume.
- Dynamic volumes use the project-installed `local-path` StorageClass by default, with data at `/data/local-path-provisioner` on the node. Set `LOCAL_PATH_PROVISIONER_DATA_DIR` before startup to use another absolute path. These dynamic volumes are separate from the hostPath PV that mounts the local resource directory.
- NodePorts use the Minikube node address. Access through the host's physical IP from other LAN machines is not guaranteed.

::: details Save Image Caches Manually

After deploying components, optionally run:

```bash
# Run from deploy; save workload images that have already been pulled
bash ./cache_images.sh save
```

Caches are stored in `data/image-cache/<arch>`. Later runs of `deploy_minikube.sh` load existing caches automatically. `deploy_components.sh` prints the save command but does not save images automatically. Image caches do not contain database data; deleting the Minikube cluster loses data in node dynamic volumes.
:::

## Deploy to an Existing Kubernetes Cluster

This flow installs components in the cluster selected by the current kubeconfig context. It does not create a cluster.

### Prerequisites

1. Ensure the deployment account can create namespaces, install operators/CRDs, and create the RBAC resources used by the scripts. Besides downloading files, `download_resource.sh` installs operators including CloudNativePG and Flink and configures Helm repositories.
2. Prepare a StorageClass supporting **ReadWriteMany (RWX)** and set `STORAGE_CLASS` so clients and JARs can be shared across nodes. The script checks that the class exists; the cluster administrator must confirm RWX support.
3. Ensure a usable default StorageClass is available for data volumes such as PostgreSQL and RustFS. It can differ from the RWX class used for clients.
4. Select a worker node address reachable from both the deployment machine and pods as `NODE_IP`, and ensure the required NodePorts are accessible. Discovery selects a Ready worker that is not cordoned, excludes control-plane nodes, and uses its InternalIP. Set a reachable address explicitly if the deployment machine cannot reach that InternalIP.
5. If the deployment machine and cluster nodes have different architectures, set `CONTAINER_ARCH=amd64` or `arm64` before downloading resources to select container Java and Hadoop native libraries. This does not change host Java or automatically reconcile different architectures within a cluster.

### Deployment Example

Run these commands in the same terminal, replacing the example context, address, and StorageClass:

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

`K8S_APISERVER_ADDR` is read from the current kubeconfig by default, in the form `k8s://https://...`. It accesses the Kubernetes API and is separate from `NODE_IP`, which is used for NodePorts.

`deploy_components.sh` deploys PostgreSQL, RustFS/JuiceFS, Hadoop configuration, Spark configuration, HMS, HDFS, Flink SQL Gateway, Kafka, Redis, and Milvus. It then calls `sqlrec/deploy.sh` to deploy SQLRec. Milvus runs in `${NAMESPACE}-milvus`. MongoDB, Kyuubi, Jupyter, and observability components use their own deployment scripts. The default filesystem remains `jfs://myjfs`; access HDFS explicitly through `hdfs://myhdfs`.

HDFS uses one NameNode and one DataNode on the selected `NODE_IP` node. The deployment preserves existing metadata. Use separate capacity and availability planning for workloads that need more than this development setup.

### Redeploy SQLRec after a full deployment

Run `deploy/sqlrec/deploy.sh` from the project root to apply changes to SQLRec. Keep the original namespace, paths, client versions, architecture and database settings. For example, to enable tracing for this deployment, run

```bash
DEBUG_TRACE=true bash deploy/sqlrec/deploy.sh
```

The script reads `deploy/env.sh`, sets the PostgreSQL, HMS and Trace endpoints, then calls `deploy_core.sh --reuse-resources`. It reuses the existing database and resource PVC, checks connectivity, creates missing tables and waits for the SQLRec rollout. It skips dependency installation and client uploads.

## Storage and Resource Synchronization

### Storage Modes

| Item | `hostpath` (Minikube) | `shared` (existing cluster) |
|------|----------------------|----------------------------|
| Template | `deploy/storage/hostpath_pvc.yaml` | `deploy/storage/shared_pvc.yaml` |
| Resources | Static hostPath PV + PVC, ReadWriteOnce | PVC provisioned by the specified StorageClass, ReadWriteMany |
| File source | Host directories mounted into Minikube | Deployment machine files uploaded to the shared PVC |
| Upload behavior | Copy local configuration only; skip upload | `kubectl cp` copies all selected resources into a temporary pod with the PVC mounted |

If `STORAGE_MODE` is unset, a context named `minikube` selects `hostpath`; all other contexts select `shared`. `deploy_minikube.sh` itself always uses `hostpath`. Remote clusters should use `shared`: local deployment directories do not automatically exist on remote nodes.

Clients and dependency JARs share one PVC. `RESOURCE_PVC_NAME` defaults to `sqlrec-resource-pvc` and `RESOURCE_STORAGE_SIZE` defaults to `128Gi`. The script reuses a compatible PVC without resizing it. It stops if the access mode or specified StorageClass does not match. The hostPath PV uses `Retain` and defaults to `RESOURCE_PV_NAME=sqlrec-resource-pv`.

RustFS provides S3 storage in standalone mode, and the deployment creates the buckets required by JuiceFS and Milvus. Data volumes always use the cluster's default StorageClass; `STORAGE_CLASS` for clients/JARs does not affect RustFS. Set capacities with `RUSTFS_DATA_STORAGE_SIZE` and `RUSTFS_LOG_STORAGE_SIZE`, defaulting to `128Gi` and `1Gi` respectively.

### Resource Synchronization

Deployment scripts prepare clients, JARs, and configuration automatically. No manual PV/PVC template application or separate HMS configuration step is needed. After updating prepared resources, run `bash ./deploy/storage/sync.sh` from the repository root. During a full deployment, HMS and HDFS each run the sync script. In `hostpath` mode both calls only copy local configuration. In `shared` mode each call uploads the full set of resources. SQLRec reuses the prepared resources. Uploads overwrite matching files in place and leave other files on the PVC. Avoid concurrent uploads in one namespace. If a transfer fails, rerun it to replace any incomplete files.

The local `deploy/data/resource/` directory maps to the PVC root. With a custom `BASE_DIR`, use `${BASE_DIR}/data/resource/`. Client directories and dependency JARs sit side by side. Generated configuration stays in `data/conf/` and is copied into the clients before synchronization. Shared mode copies all selected client directories and root-level JARs on every run. It skips downloaded archives and host tools. The sync pod image must include `tar`.

When upgrading from two PVCs, rerun `download_resource.sh`, copy any custom JARs into `data/resource/`, then run `deploy_components.sh`. The scripts leave old directories and PVCs in place.

```bash
bash ./deploy/storage/sync.sh
```

## Production Configuration

The existing-cluster flow can be reused, but SRE teams should review component capacity, persistent storage, networking, credentials, and permissions for production. Default deployments include single-instance services and NodePorts; adapt them to your operational requirements.

### Deploy SQLRec on its own

With existing Kubernetes, PostgreSQL, Hive Metastore and HDFS services, check the current kubectl context and run `deploy/sqlrec/deploy_core.sh` from the repository root. Export production settings yourself. Skip the development scripts `deploy.sh`, `download_resource.sh` and `deploy_components.sh`.

#### Files on the resource PV

SQLRec and model pods mount the same volume through `RESOURCE_PVC_NAME`. **The PV root maps to `RESOURCE_DIR` in the container.** To prepare the volume manually, place the complete extracted Linux JDK and Hadoop client directories side by side at the root. Keep the scripts, JARs, libraries and executable permissions. Archives or the two executables alone are insufficient.

This Linux amd64 example shows key paths only. Match the directory names to `CONTAINER_JAVA_HOME` and `HADOOP_HOME`. For arm64 nodes, set `CONTAINER_ARCH=arm64`, use the `linux-aarch64` JDK directory suffix and select the matching Hadoop distribution.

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
        └── hive-site.xml                   # Optional
```

- The container user must be able to execute `bin/java` and `bin/hadoop`. Hadoop supplies client dependencies through `hadoop classpath`.
- Provide readable, nonempty `core-site.xml` and `hdfs-site.xml` for the target cluster. Include `hive-site.xml` if needed. If it is missing or empty during upload, the script writes `<configuration/>` to clear stale settings.
- Standalone deployments sync only these two directories. A full development deployment also syncs Hive, Spark, optional Kyuubi and dependency JARs at the volume root. Model files live on the filesystem specified by `MODEL_BASE_PATH`.

#### Which JARs belong on the PV?

For standalone SQLRec with the standard image, HDFS and an existing Hive Metastore, keep the Hadoop distribution intact. No extra JARs are needed at the PV root.

| Use case | JARs and location |
|---|---|
| HDFS (`hdfs://`) | Keep `share/hadoop/common/hadoop-common-*.jar`, `share/hadoop/hdfs/hadoop-hdfs-client-*.jar` and their dependencies under `HADOOP_HOME`. The startup script adds the output of `hadoop classpath` to the JVM classpath. |
| PostgreSQL and an existing Hive Metastore | The SQLRec frontend JAR in the image includes the JDBC driver and Hive Metastore client. |
| JuiceFS (`jfs://`) | Install the compatible `juicefs-hadoop-*.jar` in `${HADOOP_HOME}/share/hadoop/common/lib/`. The development stack copies it there automatically. For standalone deployments, add it to the extracted client before upload or to the same directory on the mounted volume. |

The standalone upload (`sync.sh --client-only`) copies the two client directories and skips JARs at the PV root. SQLRec does not scan the volume root by default. The **full development stack** also checks for the following root-level JARs for its other components. Keep these files on a shared development volume.

- JuiceFS and HMS use `juicefs-hadoop-*.jar`, `postgresql-*.jar` and `commons-collections-*.jar`. The HMS setup also copies Commons Collections into Hive's `lib/`.
- Flink SQL Gateway uses the JuiceFS JAR plus `flink-shaded-hadoop-2-uber-*.jar`, `flink-sql-connector-hive-*.jar` and `sqlrec-flink-*.jar`.

#### Configure mount paths and endpoints

This example assumes an authorized ServiceAccount and a reachable SQLRec database. Inject `META_DB_PASSWORD` and `AUTH_PASSWORD` through your deployment system. Adjust paths, versions, ports and endpoints for your environment. Restrict access to deployment logs because shell tracing can expose passwords.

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

#### Upload or reuse resources

**For the first upload or a configuration update**, install kubectl, psql, envsubst, curl and tar on the deployment host. Put the cluster XML files in `HADOOP_CONFIG_DIR` on that host. The script stages clients in `${BASE_DIR}/data/resource`, copies the XML into Hadoop's `etc/hadoop/` and uploads both clients through a temporary pod. A new PVC needs a StorageClass supporting ReadWriteMany. Omit `STORAGE_CLASS` for a compatible existing PVC.

```bash
export STORAGE_MODE=shared
export STORAGE_CLASS=nfs-rwx
export RESOURCE_STORAGE_SIZE=20Gi
export HADOOP_CONFIG_DIR=/etc/hadoop/conf
bash deploy/sqlrec/deploy_core.sh
```

**To reuse a populated PV**, keep the service and mount settings above. The command below checks only that the PVC exists. It skips downloads, uploads and file checks on the volume. Use it for a manually populated volume as well.

```bash
bash deploy/sqlrec/deploy_core.sh --reuse-resources
```

If a SQLRec pod is already running, check the mount from inside the container. Its `JAVA_HOME` corresponds to `CONTAINER_JAVA_HOME` at deployment time. After an XML-only update, run `kubectl rollout restart deployment/sqlrec -n "${NAMESPACE}"` to reload the files.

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

SQLRec uses the declared default for numeric and boolean settings when the variable is unset or empty. String settings preserve empty strings.

For Flink forwarding, set `FLINK_SQL_GATEWAY_ADDRESS`. The default `FLINK_SQL_GATEWAY_PORT` is `30018`. Even with `TRACE_ENDPOINT` configured, `DEBUG_TRACE` defaults to `false`.

Configure Milvus, Redis and Kafka through connector options in your table DDL. Use `sqlrec/uninstall.sh` only in development.

### Dependencies

| Service | Purpose |
|---------|---------|
| Kubernetes | Manage model training, export, and serving |
| PostgreSQL | Model, service, and function metadata |
| Hive Metastore | Hive table metadata |
| Flink SQL Gateway | Optional; executes forwarded Flink SQL/RPCs |
| Distributed storage | Model files and training data; RustFS + JuiceFS by default |

Use Kafka, Redis, Milvus, Spark, Kyuubi, and Jupyter according to workload needs. Kafka, Redis, and Milvus are already included in the default component deployment flow.

### Script Parameters and Container Configuration

Scripts read `deploy/env.sh`. Override supported parameters using matching environment variables before execution, for example:

```bash
export NAMESPACE=dev
export SQLREC_VERSION=your-version
bash ./deploy/download_resource.sh
bash ./deploy/deploy_components.sh
```

Keep namespace, version, path, and architecture settings consistent between resource download and deployment. Main script parameters and container settings include:

| Parameter | Purpose |
|-----------|---------|
| `NODE_IP` | NodePort address reachable from both the deployment machine and pods |
| `SQLREC_POSTGRESQL_USER` / `SQLREC_POSTGRESQL_PASSWORD` | SQLRec metadata database credentials |
| `HMS_POSTGRESQL_USER` / `HMS_POSTGRESQL_PASSWORD` | HMS metadata database credentials |
| `SQLREC_POSTGRESQL_PORT` / `HMS_POSTGRESQL_PORT` | Database NodePorts |
| `HMS_PORT` | HMS NodePort |
| `FLINK_SQL_GATEWAY_ADDRESS` | Gateway host; defaults to `NODE_IP` during deployment, and an empty address disables forwarding |
| `FLINK_SQL_GATEWAY_PORT` | Gateway NodePort and SQLRec connection port, default `30018` |
| `FLINK_SQL_GATEWAY_CONNECT_TIMEOUT` | SQLRec container runtime setting; connection and RPC read timeout, default `600000` ms (10 minutes) |
| `SQLREC_THRIFT_PORT` / `SQLREC_REST_PORT` | JDBC/Beeline and REST listener ports and NodePorts, default `30000` and `30001` |
| `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` | Shared S3 credentials |
| `DEPLOY_TIMEOUT` | Deployment wait timeout, default `3600` seconds |

Both paths use `deploy/sqlrec/deploy_core.sh` for permissions, schema initialization and rollout. The development wrapper `deploy/sqlrec/deploy.sh` provisions PostgreSQL and reuses the populated PVC. For standalone deployments, set `POSTGRESQL_HOST`, `POSTGRESQL_PORT` and `POSTGRESQL_DB` for psql and `META_DB_URL` for JDBC. Use the same database and SSL mode for both clients. Set `PGSSLMODE` for psql and the `sslmode` parameter in the JDBC URL.

When starting SQLRec directly, set `META_DB_URL` and `HIVE_METASTORE_URI` for remote metadata. `FLINK_SQL_GATEWAY_ADDRESS` and `TRACE_ENDPOINT` default to empty and disable those features. For SQL-file mode, set `SQL_SCHEMA_DIR` instead of metadata endpoints.

Connect using [CLI, Beeline, or Python](../guides/clients.md). Source development and integration tests are covered in [Development and Testing](../development/testing.md).

For standalone deployments, specify an authorized `SQLREC_SERVICE_ACCOUNT`. Setting `CREATE_SQLREC_SERVICE_ACCOUNT=true` creates the account and grants cluster-wide `edit` through the fixed binding `sqlrec-role`. Reusing that binding in another namespace replaces its subject.

### Execution Variables and Result Parameters

SQL `GET` and the scalar function `get` read only execution variables. If your queries previously relied on environment variables of the same name, supply those application parameters through SQL `SET`, request `params`, or defaults in SQL.

By default, the SQL and function REST APIs return execution variables in the `params` field. To omit this field, set `EXECUTE_RESULT_INCLUDE_PARAMS=false` in the server environment and restart the service. This setting leaves variable access unchanged. SQL `SET` and request `params` cannot override it.

### Entry Authentication

Direct server startup disables authentication by default. The full deployment enables it with development credentials `sqlrec` / `abc123456`. For standalone deployment, set the username and password explicitly unless authentication is disabled. The example below updates credentials after a full development deployment.

| Environment variable | Server default | Description |
| --- | --- | --- |
| `AUTH_ENABLED` | `false` | Enable HTTP Basic and JDBC/Thrift SASL PLAIN. An empty string disables authentication on direct startup. The standalone deployment script requires an explicit `true` or `false`. |
| `AUTH_USERNAME` | Empty | Comma-separated usernames |
| `AUTH_PASSWORD` | Empty | Passwords paired with usernames by position |

```bash
AUTH_ENABLED=true AUTH_USERNAME=alice AUTH_PASSWORD='replace-with-your-password' \
  bash deploy/sqlrec/deploy.sh
```

For multiple accounts, set `AUTH_USERNAME=alice,bob` and `AUTH_PASSWORD=alice-secret,bob-secret`. Both lists must have the same length; entries must be non-blank, usernames unique, and usernames must not contain colons. Commas separate entries and cannot be escaped. Spaces are part of credentials; control characters are rejected. Invalid credentials prevent startup.

Both Kubernetes templates use the `sqlrec-env` Secret for authentication settings. Only the main server template includes metadata database credentials. Both mount `env.sh` read-only at `/etc/sqlrec/secret/env.sh`, which `bin/server.sh` loads through `SQLREC_ENV_CONF` at startup. SQL `SET` and request `params` cannot override authentication settings. Deployment logs and the `sqlrec.yaml.tmp` file generated during uninstall may contain credentials.

If only credentials changed, rerun the deployment script to update the Secret, then run `kubectl rollout restart deployment/sqlrec -n "${NAMESPACE:-sqlrec}"` to load the new credentials.

- HTTP and UI require Basic credentials. Missing or incorrect credentials return `401`. `GET /health` and `GET /metrics` allow anonymous access.
- Authenticated clients have the same permissions; role-based and per-resource authorization are not available.
- Basic and SASL PLAIN do not encrypt transport. Use HTTPS or an appropriate TLS tunnel where required.

Client examples, including Beeline and PyHive, are in [Client Connections](../guides/clients.md).

### Health checks

The main SQLRec Deployment uses `GET /health` on the REST port as its readiness probe. The endpoint returns `200` with `{"status":"ok"}`. The Pod receives Service traffic once ready and stops receiving it after three consecutive probe failures. Set `SQLREC_VERSION` to an image version that includes `/health` when using this template.

### Gateway Forwarding Configuration

`deploy_components.sh` installs Flink SQL Gateway and configures SQLRec's connection address by default. Gateway serves requests that require Flink execution; local SQL, [metadata queries](../reference/sql.md#metadata-queries) such as `SHOW CREATE TABLE` and `DESCRIBE`, JDBC metadata, and persistent table/database/UDF metadata DDL do not depend on it.

Default settings require no changes. For an external Gateway, set the address and port listed above to its HiveServer2/Thrift endpoint. After a full deployment, an empty address followed by redeployment disables forwarding; this does not skip default Flink component deployment or remove existing components.

```bash
export FLINK_SQL_GATEWAY_ADDRESS=""
bash ./deploy/sqlrec/deploy.sh
```

See [Architecture](../reference/architecture.md#gateway-forwarding-boundaries) for execution boundaries and the [SQL Reference](../reference/sql.md#set) for SET/RESET behavior.

### Local SQL-File Metadata

| Environment variable | Default | Description |
|----------------------|---------|-------------|
| `SQL_SCHEMA_DIR` | Empty string | Recursively load SQL definitions from this directory when nonempty; otherwise use remote metadata |
| `SQL_SCHEMA_DDL_ENABLED` | `false` | Enable in-memory database, table, Java UDF, SQL function, and API DDL in file mode only |

Configure these in the container environment or `SQLREC_ENV_CONF`, then restart the service. Session `SET` cannot change the option. Changes are shared by sessions in one process, never rewrite SQL files, and are lost on restart. Separate instances do not share changes. `FLUSH` preserves in-memory changes. Model and Service lifecycle commands retain their existing restrictions. See [Metadata DDL](../reference/sql.md#metadata-ddl) for supported statements.

### SQL Initialization

The production database must already accept connections. `deploy/sqlrec/deploy_core.sh` runs `deploy/sql/master.sql` once in a transaction to create missing tables. It leaves existing tables unchanged. A connection or SQL error stops deployment. SQL errors roll back the transaction.

Only the development script `deploy/sqlrec/deploy.sh` waits for PostgreSQL. It defaults to 30 attempts (`PSQL_MAX_ATTEMPTS`), 5 seconds between attempts (`PSQL_RETRY_INTERVAL`) and a 10-second connection timeout (`PGCONNECT_TIMEOUT`).

## Verification and Troubleshooting

Run from the repository root. If `NAMESPACE` is unset, these commands use the default `sqlrec`:

```bash
kubectl get pods -n "${NAMESPACE:-sqlrec}"
kubectl get pvc -n "${NAMESPACE:-sqlrec}"
bash ./bin/beeline.sh
```

| Symptom | Check |
|---------|-------|
| Missing or invalid client/JAR | Run `deploy/download_resource.sh` first; if the error persists, remove the affected corrupt file or extracted directory and rerun |
| Shared PVC or sync pod remains Pending | Use `kubectl describe pvc <name> -n <namespace>`; check RWX support, capacity, and permissions. WaitForFirstConsumer classes begin binding after the sync pod is created |
| PostgreSQL connection retries exhausted | Check database pod readiness, `NODE_IP`, NodePorts, routes, and credentials. Fix SQL errors using the `psql` output |
| Sync pod already exists | Wait for the active sync to finish; remove a leftover pod only after confirming that the previous sync has stopped |

See [Observability](./observability.md) for metrics, traces, and logs after deployment.

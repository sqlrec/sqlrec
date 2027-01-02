# Service Deployment

| Your environment | Where to start |
| --- | --- |
| You just want to try a recommendation flow and its API | [Docker Quick Start](../getting-started/docker.md) |
| You need a local Kubernetes cluster | [Minikube on your machine](#local-minikube) |
| You have a Kubernetes cluster and need SQLRec and its dependencies | [Existing Kubernetes cluster](#existing-kubernetes-cluster) |
| You already have Kubernetes, PostgreSQL, Hive Metastore, and HDFS | [Deploy SQLRec on its own](#deploy-sqlrec-on-its-own) |

The first deployment requires access to container registries and resource download sites. If you already have the source code, go straight to the repository root.

```bash
git clone https://github.com/sqlrec/sqlrec.git
cd sqlrec
```

Run all remaining commands from the **repository root**. Use the same terminal throughout your chosen deployment so the environment variables stay in scope.

## Deploy the Full Development Environment

Choose one of the two cluster setups below, then [install the components](#install-the-components). The full deployment uses development credentials, NodePort services, and some single-instance components. Review permissions, networking, and storage before using it in production.

### Local Minikube

- **Linux (AMD64 or ARM64)** uses Docker. If the script installs Docker, it stops so you can log out and back in to activate your Docker group membership. Then rerun the script.
- **macOS** requires Apple Silicon, macOS 14 or later, and Homebrew. The script uses vfkit and runs without Docker Desktop.

```bash
bash deploy/deploy_minikube.sh
kubectl get nodes -o wide
```

Once the node shows `Ready`, skip to [Install the Components](#install-the-components). Minikube mounts the local `deploy/data` directory by default, so you can use the clients and JARs without uploading them.

### Existing Kubernetes Cluster

On the deployment machine, configure kubeconfig and install `kubectl`, `helm`, `curl`, `tar`, `gzip`, `envsubst`, and `psql`. Check the current cluster, worker nodes, and storage classes.

```bash
kubectl config current-context
kubectl get nodes -o wide
kubectl get storageclass
```

| Check | Requirement |
| --- | --- |
| Permissions | The deployment account can create namespaces, install operators and CRDs, and configure RBAC |
| Node address | Choose the `INTERNAL-IP` of a `Ready` worker. HDFS uses this address to locate the node. Both the deployment machine and pods must be able to reach NodePort services at this address |
| Shared storage | Choose a StorageClass that supports `ReadWriteMany` (RWX) for clients and JARs. The default request is `128Gi` |
| Data volumes | PostgreSQL, RustFS, and other components use the cluster's default StorageClass, which can differ from the one for shared storage |

Replace the example address and storage class with your own. Set `CONTAINER_ARCH` to `amd64` or `arm64` to match the cluster nodes.

```bash
export NAMESPACE=sqlrec
export NODE_IP=10.0.0.10
export STORAGE_MODE=shared
export STORAGE_CLASS=nfs-rwx
export CONTAINER_ARCH=amd64
```

### Install the Components

**Confirm that the current context points to the intended cluster.** By default, the scripts create a ServiceAccount for SQLRec and grant it cluster-wide `edit` permissions through the `sqlrec-role` binding. To reuse an authorized account, set `SQLREC_SERVICE_ACCOUNT` before running the scripts.

```bash
kubectl config current-context

# Download clients and JARs, configure Helm repositories, and install operators
bash deploy/download_resource.sh

# Deploy dependencies and SQLRec
bash deploy/deploy_components.sh
```

The default installation includes PostgreSQL, RustFS, JuiceFS, Hive Metastore, HDFS, Flink SQL Gateway, Kafka, Redis, and Milvus. Milvus runs in a separate namespace named `${NAMESPACE}-milvus`.

The default file system is `jfs://myjfs`. Use `hdfs://myhdfs` to access HDFS.

### Verify the Deployment

```bash
kubectl get pods,pvc -n "${NAMESPACE:-sqlrec}"
bash bin/beeline.sh -e 'SHOW TABLES;'
```

Once the SQLRec pod is ready and `SHOW TABLES` succeeds, you can [connect to the service](../guides/clients.md). A new environment may return an empty table list. The default ports are `30000` for JDBC and `30001` for REST.

## Deploy SQLRec on Its Own

If you already have PostgreSQL, Hive Metastore, and HDFS, skip the full deployment and run `deploy/sqlrec/deploy_core.sh` directly. The script creates any missing tables in the specified database and waits for SQLRec to become ready.

### 1. Prepare Accounts and Connection Settings

- Have an authorized ServiceAccount in the target namespace. Verify the current kubectl context and install `kubectl`, `envsubst`, and `psql` on the deployment machine.
- Make sure PostgreSQL is ready. The deployment machine uses `psql` and SQLRec uses JDBC. Point both at the same database.
- Set two environment variables in your deployment system or terminal. Use `META_DB_PASSWORD` for the existing PostgreSQL user's password and `AUTH_PASSWORD` for the SQLRec login password. Restrict access to deployment logs because command tracing may record credentials.

Use the [latest SQLRec release](https://github.com/sqlrec/sqlrec/releases/latest). Replace `X.Y.Z` below with the release tag without its leading `v`. This example targets Linux AMD64 nodes. Adjust the paths, addresses, and ports for your environment.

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

For ARM64 nodes, set `CONTAINER_ARCH` to `arm64` and change the JDK directory suffix to `linux-aarch64`.

### 2. Choose a Deployment Method

**To upload clients for the first time or update Hadoop configuration**, install `curl` and `tar` on the deployment machine. Put the cluster's `core-site.xml` and `hdfs-site.xml` in `HADOOP_CONFIG_DIR`. When creating a resource volume, specify a storage class that supports RWX.

```bash
export STORAGE_MODE=shared STORAGE_CLASS=nfs-rwx
export RESOURCE_STORAGE_SIZE=20Gi
export HADOOP_CONFIG_DIR=/etc/hadoop/conf
bash deploy/sqlrec/deploy_core.sh
```

**To reuse a prepared resource volume**, keep the settings from step 1 and use the command below instead. The script checks only that the PVC exists and skips downloads and uploads.

```bash
bash deploy/sqlrec/deploy_core.sh --reuse-resources
```

Before reusing the volume mounted at `RESOURCE_DIR`, check its contents.

- The volume root contains the fully extracted Linux JDK and Hadoop client directories at the paths from step 1.
- Both `bin/java` and `bin/hadoop` are executable. Hadoop's `etc/hadoop/` directory contains both XML files listed above.
- For HDFS, keep the JARs bundled with Hadoop. For JuiceFS, also place `juicefs-hadoop-*.jar` in `${HADOOP_HOME}/share/hadoop/common/lib/`.

### 3. Check the Service

```bash
kubectl rollout status deployment/sqlrec -n "${NAMESPACE}"
kubectl get service sqlrec -n "${NAMESPACE}"
```

Replace the example IP with a node address reachable from the deployment machine. The health check should return `{"status":"ok"}`.

```bash
curl -fsS "http://10.0.0.10:${SQLREC_REST_PORT}/health"
```

## Common Settings and Updates

### Update the Development Environment

Keep the namespace, versions, architecture, and paths from the initial deployment. See `deploy/env.sh` for defaults.

| Task | Run from the repository root |
| --- | --- |
| Redeploy SQLRec after a configuration change, reusing the clients and resource volume | `bash deploy/sqlrec/deploy.sh` |
| Sync updated clients, JARs, or configuration files | `bash deploy/storage/sync.sh` |
| Save Minikube images for automatic loading on the next startup | `bash deploy/cache_images.sh save` |

Syncing overwrites files with matching names. Run only one sync at a time per namespace. The image cache excludes database data. Deleting the Minikube cluster removes data on the node's dynamically provisioned volumes.

### Entry Authentication

The full development deployment enables authentication by default with username `sqlrec` and password `abc123456`. For a standalone deployment, explicitly set `AUTH_ENABLED` to `true` or `false`.

When authentication is enabled, set `AUTH_USERNAME` and `AUTH_PASSWORD`. For multiple accounts, use comma-separated lists with each password in the same position as its username. Each client supplies one pair of credentials at a time.

After changing credentials, rerun the deployment script for your setup to update the Secret. Restart SQLRec to apply the new credentials.

```bash
kubectl rollout restart deployment/sqlrec -n "${NAMESPACE:-sqlrec}"
```

HTTP and the UI use Basic authentication. JDBC uses SASL PLAIN. All accounts have the same permissions. Protect credentials with HTTPS or a TLS tunnel. The `/health` and `/metrics` endpoints allow anonymous access.

### Gateway Forwarding Configuration

The full deployment connects to `NODE_IP:30018` by default. For an external Flink SQL Gateway, set `FLINK_SQL_GATEWAY_ADDRESS` and `FLINK_SQL_GATEWAY_PORT` to its HiveServer2/Thrift endpoint.

To disable forwarding, set `FLINK_SQL_GATEWAY_ADDRESS` to an empty string and redeploy SQLRec. Existing Flink components stay in place. See [Gateway Forwarding Boundaries](../reference/architecture.md#gateway-forwarding-boundaries) for which requests use the gateway.

## Troubleshooting

| Symptom | What to check first |
| --- | --- |
| Missing clients or JARs | For a full deployment, rerun `bash deploy/download_resource.sh`. For a standalone deployment, check the client directories on the resource volume |
| PVC or sync pod stays `Pending` | Run `kubectl describe pvc <name> -n <namespace>` and check the storage class, RWX support, and available capacity |
| PostgreSQL connection fails | Check database readiness, port access from the deployment machine, the database name, and credentials |
| HDFS cannot find the node | Run `kubectl get nodes -o wide` and confirm that `NODE_IP` matches the worker's `INTERNAL-IP` |
| Service is not ready | Check startup logs with `kubectl logs deployment/sqlrec -n <namespace>` |

See [Observability](./observability.md) for metrics, traces, and logs.

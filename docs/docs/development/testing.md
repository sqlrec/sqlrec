# 开发与测试

本文面向修改源码或验证扩展的开发者。部署服务见[服务部署](../operations/deployment.md)，日常 SQL 使用见[客户端连接](../guides/clients.md)。以下命令在仓库根目录执行。

## 构建与本地运行

用 JDK 21 和 Maven 构建服务及依赖模块：

```bash
mvn package -pl sqlrec-frontend -am -DskipTests
SQL_SCHEMA_DIR="$PWD/sqlrec-demo/src/main/sql" bash bin/cli.sh
```

文件模式不依赖 HMS 或 Minikube；执行具体查询时仍需可用的 Connector 和 UDF JAR。CLI 日志默认位于 `sqlrec-frontend/target/logs`。

使用远程元数据时，设置 `HIVE_METASTORE_URI`、`META_DB_URL` 及数据库凭证。源码 CLI 未配置这些地址时，会尝试使用 `DEFAULT_TEST_IP`、`NODE_IP` 或 Minikube 地址生成开发环境默认值；显式设置（包括空值）会保留。

## 测试已有环境

```bash
bash bin/test.sh -pl sqlrec-core -am
```

脚本运行 Maven `test` 阶段的普通测试和集成测试，其余参数原样传给 Maven。测试地址优先使用 `DEFAULT_TEST_IP`，其次 `NODE_IP`，均未设置时从 Minikube 获取。可覆盖各组件连接配置和 `HADOOP_CONF_DIR`。Maven 使用当前终端的 JDK，Hive/Hadoop 客户端使用各自配置。

脚本默认开启 Java 覆盖率，可用 `-Djacoco.skip=true` 关闭。`mvn test` 默认跳过外部集成测试，可用 `mvn -Pcoverage test` 测量这套测试的覆盖率。

用以下命令单独验证 Flink shaded JAR：

```bash
mvn -pl sqlrec-flink -am verify
```

## 重建环境并执行完整测试

```bash
bash bin/test.sh -all
```

`--all` 与 `-all` 等效。若尚未安装 Minikube 或名为 `minikube` 的集群不存在，脚本会跳过镜像缓存和集群删除，直接准备新环境。若集群已存在，脚本会先缓存镜像，再**删除并重建名为 `minikube` 的集群，节点动态卷中的数据会丢失**。宿主机镜像缓存和客户端目录会保留。缓存步骤失败时不会删除集群。

流程包括部署依赖、等待服务就绪、Maven 普通测试和集成测试，以及 SQL 性能、GrowthBook、Hugging Face、模型效果 benchmark。任一步骤失败会停止。脚本使用配置的发布镜像，不构建本地源码镜像；验证代码改动时应先构建镜像并配置对应版本。运行需要外网、部署权限及足够的存储和计算资源。

## 查看报告

Java 测试成功后，`bin/test.sh` 打印本次生成的覆盖率报告路径。全量运行的汇总报告位于 `sqlrec-coverage/target/site/jacoco-aggregate/`，合并各模块测试对生产代码的命中。用 `-pl` 选择模块时，参与构建并执行 Java 测试的代码模块在各自的 `target/site/jacoco/` 下生成报告。两个目录中的 `index.html` 可直接浏览，`jacoco.xml` 可用于读取行和分支覆盖率。报告排除生成的 JavaCC parser 实现。

完整测试的报告和各阶段日志位于 `benchmark/runs/` 中本次运行的目录，结束时会打印路径；失败的运行也生成报告。设置 `TEST_REPORT_ROOT` 可更改父目录。

- `summary.md`：阶段状态、测试和 benchmark 结果。
- `logs/`：每个阶段的命令输出。
- `growthbook/`、`huggingface/`、`model_quality/`：对应 benchmark 的详细产物。

单独运行 benchmark 的选项见各自 README：

- [SQL 性能](https://github.com/sqlrec/sqlrec/blob/master/benchmark/sql_performance/README.md)
- [GrowthBook](https://github.com/sqlrec/sqlrec/blob/master/benchmark/growthbook/README.md)
- [Hugging Face](https://github.com/sqlrec/sqlrec/blob/master/benchmark/huggingface/README.md)
- [模型效果](https://github.com/sqlrec/sqlrec/blob/master/benchmark/model_quality/README.md)

## 文档预览与检查

```bash
npm ci
npm run docs:dev
npm run docs:build
```

文档源文件位于 `docs/docs/` 和 `docs/en/docs/`。调整页面位置时同步更新中英文链接和 `docs/.vitepress/config.mts`，不要编辑生成的 `.vitepress/dist` 或缓存文件。

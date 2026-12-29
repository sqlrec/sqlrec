# 自定义 UDF

当内置函数无法满足需求时，可以编写 Java UDF 并通过 `CREATE FUNCTION` 注册。建议先确认需求应实现为逐行计算的标量函数，还是处理整张表的表函数。

## 开发准备

自定义 UDF 的 JAR 必须在 SQLRec 运行时类路径中。开发表函数时，需要依赖与部署环境版本一致的 `sqlrec-common`：

```xml
<dependency>
  <groupId>io.github.sqlrec</groupId>
  <artifactId>sqlrec-common</artifactId>
  <version>${sqlrec.version}</version>
</dependency>
```

## 实现标量函数

创建一个公共 Java 类，并提供名为 `evaluate` 的公共方法。方法参数是 SQL 输入值，返回值是函数结果：

```java
package com.example.udf;

public class PrefixFunction {
    public String evaluate(String value, String prefix) {
        return value == null ? null : prefix + value;
    }
}
```

注册后可以在 SQL 表达式中使用：

```sql
CREATE FUNCTION add_prefix AS 'com.example.udf.PrefixFunction';

SELECT add_prefix(CAST(item_id AS VARCHAR), 'item-')
FROM item_info;
```

### 标量函数的可变参数

`evaluate` 的最后一个参数可以使用 Java 可变参数语法。SQLRec 按声明的类型校验固定参数，再把剩余的 SQL 实参打包成数组。没有剩余实参时，方法收到空数组。

```java
package com.example.udf;

public class JoinWordsFunction {
    public static String evaluate(String separator, String... words) {
        return String.join(separator, words);
    }
}
```

```sql
CREATE FUNCTION join_words AS 'com.example.udf.JoinWordsFunction';
SELECT join_words('-'), join_words('-', 'sql', 'rec');
-- 结果依次为空字符串和 sql-rec
```

只声明 `evaluate(String... words)` 时可以不传参数。需要混合接收字符串、数字等值时可用 `Object...`。若要接收一个 SQL 数组，继续使用 `List<?>`。Java 方法中的 `DataContext` 由 SQLRec 注入，不占 SQL 参数位置。

## 实现表函数

表函数以 `evaluate` 为入口。SQL 显式参数支持 `CacheTable`、`String`、`Integer`、`Long`、`Double`、`Boolean` 及对应基本类型；`ExecuteContext`、`ReadonlyContext` 由 SQLRec 自动注入，调用方无需传入。

```java
package com.example.udf;

import com.sqlrec.common.schema.CacheTable;

public class PassThroughFunction {
    public CacheTable evaluate(CacheTable input) {
        return input;
    }
}
```

注册后使用 `CALL` 调用：

```sql
CREATE FUNCTION pass_through AS 'com.example.udf.PassThroughFunction';

CACHE TABLE output AS
CALL pass_through(input_table);
```

`evaluate` 支持重载，最后一个参数可使用受支持类型的可变参数。重载优先精确匹配，再考虑 INT 到 BIGINT/DOUBLE、BIGINT 到 DOUBLE 的数值扩展；存在同等匹配时会报歧义错误。用 `GET` 传入数字或布尔参数时，应提供对应类型的默认值，例如 `GET('limit', 100)`。

### 处理输入表和召回结果

`sqlrec-common` 的 `com.sqlrec.common.utils` 包提供以下工具。

- `DataTypeUtils.findFieldIndex(input.getDataFields(), "item_id")` 按列名查找字段，忽略大小写。使用索引前先检查是否返回了 `-1`。
- `RowTransformUtils.materializeRows(input)` 将输入表读入内存，适合需要多次遍历的表函数。
- `MergeUtils.weightedMerge()` 按权重轮流取出多路召回结果。传入去重键提取函数后，重复项不占用本轮配额。
- `VectorMathUtils.cosineSimilarity()` 计算两个等长向量的余弦相似度。

## 注册与部署

1. 将包含 UDF 及其依赖的 JAR 放入 SQLRec 运行时类路径，并重启相关进程。
2. 使用函数名和 Java 类全限定名注册：

```sql
CREATE FUNCTION my_function AS 'com.example.udf.MyFunction';
```

3. 用最小输入验证函数的参数类型、`NULL` 行为和返回字段。

远程元数据模式通过 Beeline 或 JDBC 注册；文件模式可将定义放入 `SQL_SCHEMA_DIR` 并重启，也可开启 `SQL_SCHEMA_DDL_ENABLED` 后在当前进程中注册。两种方式均需先部署 JAR。

## 返回表结构

SQLRec 需要在编译期知道表函数的返回字段。对于依赖真实数据、调用网络服务或有副作用的 UDF，建议显式指定结果结构，避免编译期为了推断结构而执行函数：

```sql
CALL my_function(input_table) LIKE output_template;

CALL my_function(input_table)
LIKE FUNCTION 'another_function';
```

`LIKE output_template` 复用模板表结构；`LIKE FUNCTION` 复用另一个函数的返回结构。不指定时，返回 `CacheTable` 的函数可能在编译期被调用一次以推断字段。服务环境变量 `ENABLE_JAVA_FUNCTION_SCHEMA_INFERENCE=false` 可强制要求返回 `CacheTable` 的函数显式声明结果结构。

## 发布前检查

- JAR 已部署到所有 SQLRec 进程使用的类路径，依赖没有版本冲突。
- 类和 `evaluate` 方法是公共的，注册的类名包含完整包名。
- 表函数的 SQL 参数使用上述支持类型，上下文参数不由用户传入。
- 明确定义 `NULL`、空表、非法参数和异常的处理方式。
- 对动态返回结构或有副作用的表函数使用 `LIKE` 固定返回字段。

项目内可运行的最小示例见 `sqlrec-demo/src/main/java/com/sqlrec/demo/udf/`。SQL 中的函数调用、动态返回结构和异步调用方式见[编写推荐流程](../guides/recommendation-flow.md#调用函数)。

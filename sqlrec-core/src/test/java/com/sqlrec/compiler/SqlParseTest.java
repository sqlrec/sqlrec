package com.sqlrec.compiler;

import com.sqlrec.common.internal.utils.SqlStatementUtils;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.dialect.AnsiSqlDialect;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

public class SqlParseTest {
    @Test
    void validSqlStillParsesAfterSplitting() throws Exception {
        for (String sql : List.of("SELECT/*comment*/1", "SELECT 1 AS `a;b`")) {
            SqlRecSqlParser.parse(sql);
            List<String> statements = SqlStatementUtils.splitStatements(sql + ";");
            assertEquals(1, statements.size());
            assertNotNull(SqlRecSqlParser.parse(statements.get(0)));
        }
    }

    @Test
    public void testCalciteSql() throws Exception {
        List<String> sqlList = Arrays.asList(
                "set param=test",
                "set 'param'='test'",
                "use default",
                "show databases",
                "show tables from default",
                "show tables in default",
                "describe t1",
                "show create table t1",
                "select id, name from t1 where id > 0",
                "select * from t1 order by id fetch next 10 rows only",
                "select id from t1 union all select id from t2",
                "insert into t1 (id, name) values row(1, 'Alice')",
                "insert into t1 (id, name) (select id, name from t2)",
                "update t1 set name='Alice' where id=1",
                "delete from t1 where id=1",
                "call fun1(get('id'), t1, '10')",
                "call get('fun1')()",
                "call get('fun1')(get('id'), t1, '10')",
                "call fun1(get('id'), t1, '10') like t1",
                "call get('fun1')() like t1",
                "call get('fun1')(get('id'), t1, '10') like t1",
                "call fun1(get('id'), t1, '10') like function 'fun2'",
                "call get('fun1')() like function 'fun2'",
                "call get('fun1')(get('id'), t1, '10') like function 'fun2'",
                "call fun1(t1) like function 'fun2' async",
                "call fun1(t1) partition by t1 size 100",
                "call fun1(t1) partition by t1 size get('partition_size')",
                "call fun1(t1) partition by t1 size get('partition_size', '100')",
                "call fun1(t1) partition by t1 size 100 async",
                "call fun1(t1) like t1 partition by t1 size 100",
                "call fun1(t1) like function 'fun2' partition by t1 size 100 async",
                "create sql function fun1",
                "create or replace sql function fun1",
                "create api api1 with fun1",
                "create or replace api api1 with fun1",
                "show sql functions",
                "show apis",
                "desc sql function fun1",
                "desc api api1",
                "cache table t2 as select * from t1 where id=1",
                "cache table t2 as call fun1(t1)",
                "call fun1(t1)",
                "call fun1(t1) async",
                "define input table t1(id integer, name string)",
                "define input table t1 like t2",
                "define input table t1 like db1.t2",
                "return t1",
                "return select * from t1",
                "return select id, name from t1 where id > 0 order by id",
                "return call fun1(t1)",
                "return call get('fun1')(get('id'), t1, '10')",
                "return call fun1(t1) like t1",
                "return call fun1(t1) like function 'fun2' partition by t1 size 100",
                "return call fun1(t1) async",
                "return",
                "create model `test_model` (id bigint, name string) with ('param'='value')",
                "create model if not exists `test_model` (id bigint, name string, price float) with ('param1'='value1', 'param2'='value2')",
                "drop model `test_model`",
                "drop model if exists `test_model`",
                "alter model test_model drop checkpoint='checkpoint1'",
                "alter model test_model drop if exists checkpoint='checkpoint1'",
                "train model test_model checkpoint='checkpoint_path' on data_db.test_table",
                "train model test_model checkpoint='checkpoint_path' on data_db.test_table from 'checkpoint_path1'",
                "train model test_model checkpoint='checkpoint_path' on data_db.test_table where dt>='2023-01-01' and dt < '2023-02-01'",
                "train model test_model checkpoint='checkpoint_path' on data_db.test_table where dt>='2023-01-01' and dt < '2023-02-01' WITH ( 'param1' = 'value1', 'param2' = 'value2' )",
                "show models",
                "show checkpoints test_model",
                "describe model test_model",
                "describe model test_model checkpoint='checkpoint1'",
                "describe formatted model test_model",
                "describe formatted model test_model checkpoint='checkpoint1'",
                "export model test_model checkpoint='checkpoint_path'",
                "export model test_model checkpoint='checkpoint_path' on data_db.test_table where dt>='2023-01-01'",
                "export model test_model checkpoint='checkpoint_path' WITH ( 'param1' = 'value1', 'param2' = 'value2' )",
                "create service `my-service` on model test_model",
                "create service `my-service` on model test_model checkpoint='checkpoint_path'",
                "create service `my-service` on model test_model with ('param1'='value1')",
                "create service `my-service` on model test_model checkpoint='checkpoint_path' with ('param1'='value1', 'param2'='value2')",
                "create service if not exists `my-service` on model test_model",
                "create service if not exists `my-service` on model test_model checkpoint='checkpoint_path'",
                "show services",
                "describe service `my-service`",
                "describe formatted service `my-service`",
                "drop service `my-service`",
                "drop service if exists `my-service`",
                "drop sql function fun1",
                "drop sql function if exists fun1",
                "drop api api1",
                "drop api if exists api1",
                "if (select * from t1) then (cache table t2 as select * from t1)",
                "if timein (select * from t1 where id=1) then (cache table t2 as select * from t1)",
                "if (select * from t1) then (cache table t2 as select * from t1) else (cache table t3 as select * from t2)",
                "if timein (select * from t1 where id=1) then (cache table t2 as select * from t1) else (cache table t3 as select * from t2)",
                "if (select * from t1) then (cache table t2 as call fun1(t1))",
                "if (select * from t1) then (cache table t2 as call get('fun1')(get('id'), t1, '10') like function 'fun2')",
                "if timein (select * from t1) then (cache table t2 as call fun1(t1)) else (cache table t3 as call fun2(t2))",
                "IF (SELECT count(*) > 0 FROM input1) THEN (cache table result1 as SELECT * FROM input1) ELSE (cache table result1 as SELECT 0 as id, 'empty' as name)",
                "if (select true) then (select * from t2)",
                "if (select true) then (select 1) else (select 2)",
                "if (select true) then (insert into t1 (id, name) values row(1, 'Alice'))",
                "if (select true) then (update t1 set name='Alice' where id=1)",
                "if (select true) then (delete from t1 where id=1)",
                "if (select true) then (assert select count(1) > 0 from t1)",
                "if (select true) then (call fun1(t1))",
                "if (select true) then (set 'k'='v')",
                "if (select true) then (if (select true) then (select 1) else (select 2))",
                "if (select true) then (return)",
                "if (select true) then (return t1)",
                "if (select true) then (return select * from t1)",
                "if (select true) then (return call fun1(t1))",
                "if (select true) then (return) else (return)",
                "if (select true) then (return t1) else (return t2)",
                "if (select true) then (return select 1 as id) else (return select 2 as id)",
                "if (select true) then (return call fun1(t1)) else (return call fun2(t2))",
                "if timein (select 1000) then (return select * from t1) else (return select * from t2)",
                "if (select true) then (if (select false) then (return select 1) else (return select 2))",
                "assert select count(1) > 0 from t1",
                "assert select count(*) > 0 from t1 where id > 100",
                "assert select count(1) > 0, count(*) > 5 from t1",
                "flush"
        );

        for (String sql : sqlList) {
            SqlNode sqlNode = SqlRecSqlParser.parse(sql);
            System.out.println(sqlNode.getClass());
            System.out.println(sql);
            String unparsedSql = sqlNode.toSqlString(AnsiSqlDialect.DEFAULT).getSql();
            System.out.println(unparsedSql);
            assertEquals(getPlainSql(sql), getPlainSql(unparsedSql), "round-trip SQL: " + sql);
        }
    }

    public static String getPlainSql(String sql) {
        return sql.replaceAll("'", "")
                .replaceAll("`", "")
                .replaceAll(" ", "")
                .replaceAll("\n", "")
                .replaceAll("\r", "")
                .toUpperCase();
    }
}
package com.sqlrec.db.remote;

import org.apache.ibatis.datasource.unpooled.UnpooledDataSource;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.Configuration;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.SqlSessionFactoryBuilder;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.h2.util.ScriptReader;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.UUID;

final class DbStoreTestDatabase implements AutoCloseable {
    private final Connection connection;
    final DbStoreAccess store;

    DbStoreTestDatabase() throws SQLException {
        var source = new UnpooledDataSource("org.h2.Driver",
                "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=PostgreSQL", "sa", "");
        var configuration = new Configuration(new Environment("test", new JdbcTransactionFactory(), source));
        configuration.setMapUnderscoreToCamelCase(true);
        configuration.addMapper(DbMapper.class);
        SqlSessionFactory factory = new SqlSessionFactoryBuilder().build(configuration);
        store = new DbStoreAccess() {
            @Override
            public SqlSessionFactory getSqlSessionFactory() {
                return factory;
            }
        };
        connection = source.getConnection();
    }

    void loadDeploymentSchema() throws IOException, SQLException {
        Path schema = Path.of("deploy", "sql", "master.sql");
        if (!Files.isRegularFile(schema)) {
            schema = Path.of("..").resolve(schema);
        }
        try (var statements = new ScriptReader(Files.newBufferedReader(schema));
             var statement = connection.createStatement()) {
            for (String ddl = statements.readStatement(); ddl != null; ddl = statements.readStatement()) {
                statement.execute(ddl);
            }
        }
    }

    void execute(String sql) throws SQLException {
        try (var statement = connection.createStatement()) {
            statement.executeUpdate(sql);
        }
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }
}

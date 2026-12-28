package com.sqlrec.connectors.rocketmq.calcite;

import com.sqlrec.common.schema.FieldSchema;
import com.sqlrec.common.schema.SqlRecCollection;
import com.sqlrec.common.schema.SqlRecTable;
import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.common.utils.JsonRows;
import com.sqlrec.connectors.rocketmq.RocketMqProducer;
import com.sqlrec.connectors.rocketmq.RocketMqSinkOptions;
import org.apache.calcite.linq4j.QueryProvider;
import org.apache.calcite.linq4j.Queryable;
import org.apache.calcite.linq4j.tree.Expression;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableModify;
import org.apache.calcite.rel.logical.LogicalTableModify;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.schema.ModifiableTable;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.schema.Schemas;
import org.apache.rocketmq.client.producer.MQProducer;
import org.apache.rocketmq.common.message.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class RocketMqCalciteTable extends SqlRecTable implements ModifiableTable {
    private static final Logger LOG = LoggerFactory.getLogger(RocketMqCalciteTable.class);
    private static final Map<List<String>, MQProducer> PRODUCERS = new ConcurrentHashMap<>();

    static {
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            for (MQProducer producer : PRODUCERS.values()) {
                try {
                    producer.shutdown();
                } catch (RuntimeException e) {
                    LOG.warn("Failed to close RocketMQ producer", e);
                }
            }
        }, "sqlrec-rocketmq-shutdown"));
    }

    private final List<FieldSchema> fields;
    private final RocketMqSinkOptions options;
    private final List<String> producerKey;

    RocketMqCalciteTable(List<FieldSchema> fields, RocketMqSinkOptions options) {
        this.fields = fields;
        this.options = options;
        this.producerKey = List.of(options.endpoints, options.group);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return DataTypeUtils.getRelDataType(typeFactory, fields);
    }

    @Override
    public Collection<Object[]> getModifiableCollection() {
        return new SqlRecCollection(getTableName()) {
            @Override
            public SqlRecTable getSqlRecTable() {
                return RocketMqCalciteTable.this;
            }

            @Override
            protected boolean addImpl(Object[] row) {
                Long time = options.timeColumnIndex < 0 ? null : (Long) row[options.timeColumnIndex];
                byte[] body = JsonRows.encodeRow(row, fields).getBytes(StandardCharsets.UTF_8);
                MQProducer producer = PRODUCERS.computeIfAbsent(producerKey, key -> startProducer(options));
                Message message = options.createMessage(body, time, System.currentTimeMillis());
                try {
                    RocketMqProducer.send(producer, message);
                    return true;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while sending to RocketMQ topic " + options.topic, e);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            protected boolean removeImpl(Object[] row) {
                throw new UnsupportedOperationException("RocketMQ tables only support INSERT");
            }
        };
    }

    @Override
    public TableModify toModificationRel(RelOptCluster cluster, RelOptTable table, Prepare.CatalogReader catalogReader,
            RelNode child, TableModify.Operation operation, List<String> updateColumnList,
            List<RexNode> sourceExpressionList, boolean flattened) {
        if (operation != TableModify.Operation.INSERT) {
            throw new UnsupportedOperationException("RocketMQ tables only support INSERT");
        }
        return LogicalTableModify.create(table, catalogReader, child, operation,
                updateColumnList, sourceExpressionList, flattened);
    }

    @Override
    public <T> Queryable<T> asQueryable(QueryProvider provider, SchemaPlus schema, String tableName) {
        throw new UnsupportedOperationException("RocketMQ tables only support INSERT");
    }

    @Override
    public Type getElementType() {
        return Object[].class;
    }

    @Override
    public Expression getExpression(SchemaPlus schema, String tableName, Class clazz) {
        return Schemas.tableExpression(schema, getElementType(), tableName, clazz);
    }

    private static MQProducer startProducer(RocketMqSinkOptions options) {
        try {
            return RocketMqProducer.start(options);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}

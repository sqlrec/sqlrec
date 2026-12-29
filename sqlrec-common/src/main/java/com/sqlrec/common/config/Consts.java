package com.sqlrec.common.config;

public class Consts {
    public static final String DEFAULT_SCHEMA_NAME = "default";
    // Version-pinned HiveCatalog compatibility baseline; these are not deployment settings.
    public static final String HIVE_CATALOG_NAME = "hive";
    public static final String HIVE_CLIENT_VERSION = "3.1.3";

    public static final String CHECKPOINT_TYPE_ORIGIN = "origin";
    public static final String CHECKPOINT_TYPE_EXPORT = "export";

    public static final String CHECKPOINT_STATUS_CREATED = "created";
    public static final String CHECKPOINT_STATUS_SUCCEEDED = "succeeded";
    public static final String CHECKPOINT_STATUS_FAILED = "failed";

    public static final String METRICS_NODE_EXEC_DURATION = "sqlrec.node.exec.duration";
    public static final String METRICS_NODE_ROWS = "sqlrec.node.rows";
    public static final String METRICS_NODE_CANCELLED = "sqlrec.node.cancelled";
    public static final String METRICS_NODE_EMPTY = "sqlrec.node.empty";
    public static final String METRICS_NODE_INPUT_ROWS = "sqlrec.node.input.rows";
    public static final String METRICS_NODE_WAIT_DURATION = "sqlrec.node.wait.duration";
    public static final String METRICS_CACHE_TABLE_IGNORE_EXCEPTION = "sqlrec.cache.table.ignore.exception";

    public static final String METRICS_IF_CACHE_BRANCH = "sqlrec.if.cache.branch";
    public static final String METRICS_IF_BRANCH_SKIPPED = "sqlrec.if.branch.skipped";
    public static final String METRICS_IF_TIMEIN_OUTCOME = "sqlrec.if.timein.outcome";
    public static final String METRICS_IF_FALLBACK_DURATION = "sqlrec.if.fallback.duration";
    public static final String METRICS_IF_FALLBACK_SKIPPED = "sqlrec.if.fallback.skipped";
    public static final String METRICS_JOIN_FAILED_KEYS = "sqlrec.join.failed.keys";
    public static final String METRICS_JOIN_FALLBACK = "sqlrec.join.fallback";
    public static final String METRICS_JOIN_FALLBACK_ROWS = "sqlrec.join.fallback.rows";

    public static final String METRICS_PARTITION_COUNT = "sqlrec.partition.count";
    public static final String METRICS_PARTITION_DISCARDED = "sqlrec.partition.discarded";
    public static final String METRICS_PARTITION_DISCARDED_ROWS = "sqlrec.partition.discarded.rows";
    public static final String METRICS_PARTITION_EXEC_DURATION = "sqlrec.partition.exec.duration";
    public static final String METRICS_PARTITION_INPUT_ROWS = "sqlrec.partition.input.rows";
    public static final String METRICS_PARTITION_MERGE_DURATION = "sqlrec.partition.merge.duration";

    public static final String METRICS_ASYNC_EXEC_DURATION = "sqlrec.async.exec.duration";
    public static final String METRICS_ASYNC_INFLIGHT = "sqlrec.async.inflight";
    public static final String METRICS_ASYNC_SUBMITTED = "sqlrec.async.submitted";

    public static final String METRICS_TABLE_SCAN_DURATION = "sqlrec.table.scan.duration";
    public static final String METRICS_TABLE_SCAN_ROWS = "sqlrec.table.scan.rows";
    public static final String METRICS_TABLE_TEXT_SEARCH_DURATION = "sqlrec.table.text.search.duration";
    public static final String METRICS_TABLE_TEXT_SEARCH_ROWS = "sqlrec.table.text.search.rows";
    public static final String METRICS_TABLE_VECTOR_SEARCH_DURATION = "sqlrec.table.vector.search.duration";
    public static final String METRICS_TABLE_VECTOR_SEARCH_ROWS = "sqlrec.table.vector.search.rows";
    public static final String METRICS_TABLE_GET_BY_PRIMARY_KEY_DURATION = "sqlrec.table.get.by.primary.key.duration";
    public static final String METRICS_TABLE_GET_BY_PRIMARY_KEY_KEYS = "sqlrec.table.get.by.primary.key.keys";
    public static final String METRICS_TABLE_WRITE_DURATION = "sqlrec.table.write.duration";
    public static final String METRICS_TABLE_GET_BY_PRIMARY_KEY_BACKEND_DURATION = "sqlrec.table.get.by.primary.key.backend.duration";
    public static final String METRICS_TABLE_GET_BY_PRIMARY_KEY_FOUND_KEYS = "sqlrec.table.get.by.primary.key.found.keys";
    public static final String METRICS_TABLE_GET_BY_PRIMARY_KEY_ROWS = "sqlrec.table.get.by.primary.key.rows";
    public static final String METRICS_TABLE_WRITE_ACCEPTED_ROWS = "sqlrec.table.write.accepted.rows";
    public static final String METRICS_TABLE_WRITE_REQUESTED_ROWS = "sqlrec.table.write.requested.rows";
    public static final String METRICS_TABLE_WRITE_UNCHANGED = "sqlrec.table.write.unchanged";

    public static final String METRICS_HTTP_REQUEST_DURATION = "sqlrec.http.request.duration";
    public static final String METRICS_HTTP_INFLIGHT = "sqlrec.http.inflight";
    public static final String METRICS_HTTP_QUEUE_DURATION = "sqlrec.http.queue.duration";
    public static final String METRICS_HTTP_REJECTED = "sqlrec.http.rejected";
    public static final String METRICS_HTTP_REQUEST_BYTES = "sqlrec.http.request.bytes";
    public static final String METRICS_HTTP_RESPONSE_BYTES = "sqlrec.http.response.bytes";
    public static final String METRICS_HTTP_RESPONSE_WRITE_FAILURES = "sqlrec.http.response.write.failures";
    public static final String METRICS_HTTP_SERIALIZE_DURATION = "sqlrec.http.serialize.duration";

    public static final String METRICS_API_EXECUTION_DURATION = "sqlrec.api.execution.duration";
    public static final String METRICS_API_COMPLETION = "sqlrec.api.completion";
    public static final String METRICS_API_INFLIGHT = "sqlrec.api.inflight";
    public static final String METRICS_API_INPUT_ROWS = "sqlrec.api.input.rows";
    public static final String METRICS_API_OUTPUT_ROWS = "sqlrec.api.output.rows";
    public static final String METRICS_API_PREPARE_DURATION = "sqlrec.api.prepare.duration";
    public static final String METRICS_API_RESULT = "sqlrec.api.result";

    public static final String METRICS_SQL_EXECUTION_DURATION = "sqlrec.sql.execution.duration";

    public static final String METRICS_FUNCTION_UPDATE_DURATION = "sqlrec.function.update.duration";
    public static final String METRICS_FUNCTION_CACHE_LOOKUPS = "sqlrec.function.cache.lookups";
    public static final String METRICS_FUNCTION_DYNAMIC_CALLS = "sqlrec.function.dynamic.calls";
    public static final String METRICS_COMPILE_DURATION = "sqlrec.compile.duration";

    public static final String METRICS_SERVICE_INFLIGHT = "sqlrec.service.inflight";
    public static final String METRICS_SERVICE_REQUEST_BYTES = "sqlrec.service.request.bytes";
    public static final String METRICS_SERVICE_REQUEST_DURATION = "sqlrec.service.request.duration";
    public static final String METRICS_SERVICE_REQUEST_ROWS = "sqlrec.service.request.rows";
    public static final String METRICS_SERVICE_RESPONSE_BYTES = "sqlrec.service.response.bytes";
    public static final String METRICS_SERVICE_RESPONSE_ROWS = "sqlrec.service.response.rows";

    public static final String METRICS_BACKEND_RETRIES = "sqlrec.backend.retries";
    public static final String METRICS_POOL_ACQUIRE_DURATION = "sqlrec.pool.acquire.duration";
    public static final String METRICS_JDBC_AFFECTED_ROWS = "sqlrec.jdbc.affected.rows";
    public static final String METRICS_JDBC_POOL_CONNECTIONS = "sqlrec.jdbc.pool.connections";
    public static final String METRICS_JDBC_POOL_PENDING = "sqlrec.jdbc.pool.pending";

    public static final String METRICS_SESSION_OPEN_COUNT = "sqlrec.session.open.count";
    public static final String METRICS_SESSION_CLOSE_COUNT = "sqlrec.session.close.count";
    public static final String METRICS_SESSION_ACTIVE_COUNT = "sqlrec.session.active.count";
    public static final String METRICS_SESSION_EXPIRED = "sqlrec.session.expired";
    public static final String METRICS_OPERATION_OPEN_COUNT = "sqlrec.operation.open.count";
    public static final String METRICS_OPERATION_CLOSE_COUNT = "sqlrec.operation.close.count";
    public static final String METRICS_OPERATION_ACTIVE_COUNT = "sqlrec.operation.active.count";

    public static final String METRICS_THRIFT_CANCEL = "sqlrec.thrift.cancel";
    public static final String METRICS_THRIFT_EXECUTE_DURATION = "sqlrec.thrift.execute.duration";
    public static final String METRICS_THRIFT_FETCH_DURATION = "sqlrec.thrift.fetch.duration";
    public static final String METRICS_THRIFT_FETCH_ROWS = "sqlrec.thrift.fetch.rows";
    public static final String METRICS_THRIFT_OPERATION_COMPLETED = "sqlrec.thrift.operation.completed";

    public static final String METRICS_FEATURE_OBSERVED = "sqlrec.feature.observed";
    public static final String METRICS_FEATURE_NON_MISSING = "sqlrec.feature.non.missing";
    public static final String METRICS_FEATURE_EMPTY_BATCHES = "sqlrec.feature.empty.batches";

    public static final String METRICS_JVM_HEAP_MAX_BYTES = "sqlrec.jvm.heap.max.bytes";
    public static final String METRICS_JVM_HEAP_USED_BYTES = "sqlrec.jvm.heap.used.bytes";
    public static final String METRICS_REGISTRATION_FAILURES = "sqlrec.metrics.registration.failures";

    public static final String LOG_ID = "log_id";
}

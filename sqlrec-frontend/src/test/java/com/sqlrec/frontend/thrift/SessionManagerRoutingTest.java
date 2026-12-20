package com.sqlrec.frontend.thrift;

import com.sqlrec.common.internal.Consts;
import com.sqlrec.common.config.SqlRecConfigs;
import com.sqlrec.common.internal.utils.MetricsUtils;
import com.sqlrec.common.internal.utils.SilenceLoggers;
import com.sqlrec.db.MetadataAccess;
import com.sqlrec.db.MetadataAccessFactory;
import com.sqlrec.executor.ModelSqlProcessResult;
import com.sqlrec.executor.SqlExecutor;
import com.sqlrec.executor.SqlProcessResult;
import com.sqlrec.model.ModelManager;
import com.sqlrec.schema.CalciteSchemaFactory;
import com.sqlrec.frontend.utils.ThriftUtils;
import com.sqlrec.sql.parser.SqlRecSqlParser;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.hive.service.rpc.thrift.*;
import org.apache.calcite.sql.SqlNode;
import org.apache.thrift.TException;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

class SessionManagerRoutingTest {
    @Test
    void metadataInitializationFailureDoesNotPublishAClient() {
        SessionManager manager = new SessionManager();
        try (var schema = mockStatic(CalciteSchemaFactory.class);
             var proxies = mockConstruction(GatewayClient.class)) {
            schema.when(CalciteSchemaFactory::createCalciteSchema).thenThrow(new IllegalStateException("HMS unavailable"));
            assertThrows(IllegalStateException.class, () -> manager.openSession(new TOpenSessionReq()));
            assertTrue(proxies.constructed().isEmpty());
        }
    }

    @Test
    @SilenceLoggers(SessionManager.class)
    void localDdlFailureReturnsAnErrorOperationWithoutForwarding() throws Exception {
        try (Session session = new Session()) {
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq("DROP TABLE missing")))
                    .thenThrow(new IllegalArgumentException("table does not exist"));
            TExecuteStatementResp response = session.manager.executeStatement(
                    new TExecuteStatementReq(session.handle, "DROP TABLE missing"));
            assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
            verify(session.proxy, never()).executeStatement(any());
            clearInvocations(session.proxy);
            assertEquals(TOperationState.ERROR_STATE, session.manager.getOperationStatus(
                    new TGetOperationStatusReq(response.getOperationHandle())).getOperationState());
            verifyNoInteractions(session.proxy); // Local polling never enters the Gateway client.
            verify(session.executor).executeSqlAsync(any(SqlNode.class), eq("DROP TABLE missing"));
        }
    }

    @Test
    @SilenceLoggers(SessionManager.class)
    void localCompilationFailureDoesNotEnterGateway() throws Exception {
        try (var schemas = mockStatic(CalciteSchemaFactory.class);
             var metadata = mockStatic(MetadataAccessFactory.class);
             var gateways = mockConstruction(GatewayClient.class)) {
            var schema = CalciteSchema.createRootSchema(false);
            schemas.when(CalciteSchemaFactory::createCalciteSchema).thenReturn(schema);
            metadata.when(MetadataAccessFactory::getInstance).thenReturn(mock(MetadataAccess.class));
            var manager = new SessionManager();
            var handle = manager.openSession(new TOpenSessionReq()).getSessionHandle();
            try {
                var response = manager.executeStatement(new TExecuteStatementReq(handle, "SELECT missing_column"));
                assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
                var status = manager.getOperationStatus(new TGetOperationStatusReq(response.getOperationHandle()));
                assertEquals(TOperationState.ERROR_STATE, status.getOperationState());
                assertTrue(status.getErrorMessage().contains("Column 'missing_column' not found"),
                        status.getErrorMessage());
                verifyNoInteractions(gateways.constructed().getFirst());
            } finally {
                manager.closeSession(new TCloseSessionReq(handle));
            }
        }
    }

    @Test
    @SilenceLoggers(SessionManager.class)
    void fetchAfterParseFailureReturnsTheParseErrorWithoutForwarding() throws Exception {
        try (Session session = new Session()) {
            TExecuteStatementResp response = session.manager.executeStatement(
                    new TExecuteStatementReq(session.handle, "SELECT FROM"));
            assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
            var operation = response.getOperationHandle();
            var operationStatus = session.manager.getOperationStatus(new TGetOperationStatusReq(operation));
            assertEquals(TOperationState.ERROR_STATE, operationStatus.getOperationState());

            var fetchStatus = session.manager.fetchResults(
                    new TFetchResultsReq(operation, TFetchOrientation.FETCH_NEXT, 1)).getStatus();
            assertEquals(TStatusCode.ERROR_STATUS, fetchStatus.getStatusCode());
            assertFalse(fetchStatus.getErrorMessage().isBlank());
            assertTrue(operationStatus.getErrorMessage().contains(fetchStatus.getErrorMessage()));
            verify(session.executor).parseStatement("SELECT FROM");
            verifyNoMoreInteractions(session.executor, session.proxy);
        }
    }

    @Test
    void fetchingModelResultWhileRunningLeavesTheSuccessRowForRetry() throws Exception {
        try (Session session = new Session(); var models = mockStatic(ModelManager.class)) {
            CompletableFuture<Void> completion = new CompletableFuture<>();
            models.when(() -> ModelManager.watchCheckpointCompletion(anyList())).thenReturn(completion);
            String sql = "TRAIN MODEL rank_model CHECKPOINT='v1'";
            var modelResult = ModelSqlProcessResult.msg("train model success", "msg", List.of());
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq(sql))).thenReturn(modelResult);
            var operation = session.manager.executeStatement(new TExecuteStatementReq(session.handle, sql))
                    .getOperationHandle();
            var fetch = new TFetchResultsReq(operation, TFetchOrientation.FETCH_NEXT, 1);

            var pending = session.manager.fetchResults(fetch);
            assertEquals(TStatusCode.ERROR_STATUS, pending.getStatus().getStatusCode());
            assertTrue(pending.getStatus().getErrorMessage().contains("still running"));
            assertFalse(pending.isSetResults());
            assertEquals(TOperationState.RUNNING_STATE, session.manager.getOperationStatus(
                    new TGetOperationStatusReq(operation)).getOperationState());

            completion.complete(null);
            var result = session.manager.fetchResults(fetch);
            assertEquals(TStatusCode.SUCCESS_STATUS, result.getStatus().getStatusCode());
            assertEquals(0, result.getResults().getStartRowOffset());
            assertEquals(List.of("train model success"), result.getResults().getColumns().get(0).getStringVal().getValues());
            assertFalse(result.isHasMoreRows());
        }
    }

    @Test
    void fetchingFailedModelResultBeforePollingReturnsTheTaskError() throws Exception {
        try (Session session = new Session(); var models = mockStatic(ModelManager.class)) {
            CompletableFuture<Void> completion = new CompletableFuture<>();
            models.when(() -> ModelManager.watchCheckpointCompletion(anyList())).thenReturn(completion);
            String sql = "EXPORT MODEL rank_model CHECKPOINT='v1'";
            var modelResult = ModelSqlProcessResult.msg("export model success", "msg", List.of());
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq(sql))).thenReturn(modelResult);
            var operation = session.manager.executeStatement(new TExecuteStatementReq(session.handle, sql))
                    .getOperationHandle();
            completion.completeExceptionally(new IllegalStateException("export job failed"));

            var result = session.manager.fetchResults(new TFetchResultsReq(operation, TFetchOrientation.FETCH_NEXT, 1));
            assertEquals(TStatusCode.ERROR_STATUS, result.getStatus().getStatusCode());
            assertFalse(result.isSetResults());
            assertTrue(result.getStatus().getErrorMessage().contains("export job failed"));
            var status = session.manager.getOperationStatus(new TGetOperationStatusReq(operation));
            assertEquals(TOperationState.ERROR_STATE, status.getOperationState());
            assertTrue(status.getErrorMessage().contains("export job failed"));
        }
    }

    @Test
    void localStatementsLeaveGatewayUntouchedAndRemoteSqlUsesTheLatestState() throws Exception {
        try (Session session = new Session()) {
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq("USE review")))
                    .thenReturn(SqlProcessResult.msg("database changed", "msg"));
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq("SET 'parallelism.default' = '2'")))
                    .thenReturn(SqlProcessResult.msg("setting saved", "msg"));
            session.manager.executeStatement(new TExecuteStatementReq(session.handle, "USE review"));
            session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SET 'parallelism.default' = '2'"));
            verifyNoInteractions(session.proxy);

            when(session.executor.getDefaultSchema()).thenReturn("review");
            when(session.executor.getSessionSettings()).thenReturn(Map.of("parallelism.default", "2"));
            TExecuteStatementResp remote = new TExecuteStatementResp(success());
            remote.setOperationHandle(new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.EXECUTE_STATEMENT, true));
            when(session.proxy.executeStatement(any())).thenReturn(remote);
            String sql = "SELECT * FROM remote_table";
            SqlNode node = SqlRecSqlParser.parse(sql);
            try (var parser = mockStatic(SqlRecSqlParser.class)) {
                parser.when(() -> SqlRecSqlParser.parse(sql)).thenReturn(node);
                assertSame(remote, session.manager.executeStatement(new TExecuteStatementReq(session.handle, sql)));
                parser.verify(() -> SqlRecSqlParser.parse(sql), times(1));
                verify(session.executor).executeSqlAsync(same(node), eq(sql));
            }
            var order = inOrder(session.proxy);
            order.verify(session.proxy).setSessionState("review", Map.of("parallelism.default", "2"));
            order.verify(session.proxy).executeStatement(any());
        }
    }

    @Test
    void crossReferenceIsRegisteredForFetchAndRemovedOnSuccessfulClose() throws Exception {
        try (Session session = new Session()) {
            TOperationHandle operation = new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.UNKNOWN, true);
            TGetCrossReferenceResp cross = new TGetCrossReferenceResp(success());
            cross.setOperationHandle(operation);
            when(session.proxy.getCrossReference(any())).thenReturn(cross);
            TFetchResultsResp fetched = new TFetchResultsResp(success());
            when(session.proxy.fetchResults(any())).thenReturn(fetched);
            when(session.proxy.closeOperation(any())).thenReturn(new TCloseOperationResp(success()));

            assertEquals(operation, session.manager.getCrossReference(
                    new TGetCrossReferenceReq(session.handle)).getOperationHandle());
            TFetchResultsReq fetch = new TFetchResultsReq(operation, TFetchOrientation.FETCH_NEXT, 10);
            assertSame(fetched, session.manager.fetchResults(fetch));
            session.manager.closeOperation(new TCloseOperationReq(operation));
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS, session.manager.closeOperation(
                    new TCloseOperationReq(operation)).getStatus().getStatusCode());
            verify(session.proxy).fetchResults(fetch);
            verify(session.proxy).closeOperation(any());
        }
    }

    @Test
    void resetFailureDoesNotClearLocalSettings() throws Exception {
        try (Session session = new Session()) {
            doThrow(new TException("Gateway rejected RESET")).when(session.proxy).executeSessionCommand(anyString());
            TExecuteStatementResp response = session.manager.executeStatement(
                    new TExecuteStatementReq(session.handle, "RESET 'invalid.setting'"));
            assertEquals(TStatusCode.ERROR_STATUS, response.getStatus().getStatusCode());
            verify(session.executor, never()).resetSessionSettings(any());
            verify(session.proxy, never()).setSessionState(any(), any());
        }
    }

    @Test
    void successfulResetClearsLocalSettingsOnlyAfterRemoteConfirmation() throws Exception {
        try (Session session = new Session()) {
            TExecuteStatementResp response = session.manager.executeStatement(
                    new TExecuteStatementReq(session.handle, "RESET 'invalid.setting'"));
            assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
            var order = inOrder(session.proxy, session.executor);
            order.verify(session.proxy).executeSessionCommand("RESET 'invalid.setting'");
            order.verify(session.executor).resetSessionSettings("invalid.setting");
            order.verify(session.proxy).setSessionState("default", Map.of());
            verify(session.proxy, never()).executeStatement(any());
        }
    }

    @Test
    void unknownOperationHandlesAreRejectedWithoutEnteringGateway() throws Exception {
        try (Session session = new Session()) {
            TOperationHandle unknown = new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.EXECUTE_STATEMENT, true);
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS,
                    session.manager.cancelOperation(new TCancelOperationReq(unknown)).getStatus().getStatusCode());
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS,
                    session.manager.closeOperation(new TCloseOperationReq(unknown)).getStatus().getStatusCode());
            assertThrows(TException.class, () -> session.manager.getQueryId(new TGetQueryIdReq(unknown)));
            assertThrows(TException.class, () -> session.manager.getOperationStatus(new TGetOperationStatusReq(unknown)));
            assertThrows(TException.class, () -> session.manager.getResultSetMetadata(new TGetResultSetMetadataReq(unknown)));
            assertThrows(TException.class, () -> session.manager.fetchResults(
                    new TFetchResultsReq(unknown, TFetchOrientation.FETCH_NEXT, 10)));
            verifyNoInteractions(session.proxy);
        }
    }

    @Test
    void rejectedRemoteSqlDoesNotRegisterItsReturnedHandle() throws Exception {
        try (Session session = new Session()) {
            TOperationHandle handle = new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.EXECUTE_STATEMENT, true);
            TExecuteStatementResp rejected = new TExecuteStatementResp(new TStatus(TStatusCode.ERROR_STATUS));
            rejected.setOperationHandle(handle);
            when(session.proxy.executeStatement(any())).thenReturn(rejected);
            assertSame(rejected, session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT * FROM remote_table")));
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS,
                    session.manager.closeOperation(new TCloseOperationReq(handle)).getStatus().getStatusCode());
            verify(session.proxy, never()).closeOperation(any());
        }
    }

    @Test
    void closeReleasesTheLocalEntryAfterGatewayLosesTheOperation() throws Exception {
        try (Session session = new Session()) {
            TOperationHandle handle = new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.EXECUTE_STATEMENT, true);
            TExecuteStatementResp executed = new TExecuteStatementResp(success());
            executed.setOperationHandle(handle);
            var lost = new TException("FLINK_REMOTE_SESSION_LOST: remote operation belongs to an earlier session");
            when(session.proxy.executeStatement(any())).thenReturn(executed);
            when(session.proxy.closeOperation(any())).thenThrow(lost);
            when(session.proxy.hasRemoteOperation(handle.getOperationId())).thenReturn(false);
            session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT 1"));

            var close = new TCloseOperationReq(handle);
            assertSame(lost, assertThrows(TException.class, () -> session.manager.closeOperation(close)));
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS, session.manager.closeOperation(close).getStatus().getStatusCode());
            verify(session.proxy, times(1)).closeOperation(close);
        }
    }

    @Test
    void failedRemoteCloseRetainsTheOperationForAnotherClose() throws Exception {
        try (Session session = new Session()) {
            TOperationHandle handle = new TOperationHandle(
                    ThriftUtils.getHandleIdentifier(), TOperationType.EXECUTE_STATEMENT, true);
            TExecuteStatementResp executed = new TExecuteStatementResp(success());
            executed.setOperationHandle(handle);
            when(session.proxy.executeStatement(any())).thenReturn(executed);
            var retryable = new TException("temporary close failure");
            when(session.proxy.hasRemoteOperation(handle.getOperationId())).thenReturn(true);
            when(session.proxy.closeOperation(any()))
                    .thenThrow(retryable)
                    .thenReturn(new TCloseOperationResp(new TStatus(TStatusCode.ERROR_STATUS)))
                    .thenReturn(new TCloseOperationResp(success()));
            session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT * FROM remote_table"));
            assertSame(retryable, assertThrows(TException.class,
                    () -> session.manager.closeOperation(new TCloseOperationReq(handle))));
            assertEquals(TStatusCode.ERROR_STATUS,
                    session.manager.closeOperation(new TCloseOperationReq(handle)).getStatus().getStatusCode());
            assertEquals(TStatusCode.SUCCESS_STATUS,
                    session.manager.closeOperation(new TCloseOperationReq(handle)).getStatus().getStatusCode());
            assertEquals(TStatusCode.INVALID_HANDLE_STATUS,
                    session.manager.closeOperation(new TCloseOperationReq(handle)).getStatus().getStatusCode());
        }
    }

    @Test
    @SilenceLoggers(SessionManager.class)
    void parseFailureAbandonsTheActiveFunctionDefinitionInThrift() throws Exception {
        try (var schema = mockStatic(CalciteSchemaFactory.class)) {
            schema.when(CalciteSchemaFactory::createCalciteSchema).thenReturn(CalciteSchema.createRootSchema(false));
            var manager = new SessionManager();
            var handle = manager.openSession(new TOpenSessionReq()).getSessionHandle();
            try {
                manager.executeStatement(new TExecuteStatementReq(handle, "CREATE SQL FUNCTION review_function"));
                var failed = manager.executeStatement(new TExecuteStatementReq(handle, "SELECT FROM")).getOperationHandle();
                assertEquals(TOperationState.ERROR_STATE,
                        manager.getOperationStatus(new TGetOperationStatusReq(failed)).getOperationState());

                var setting = manager.executeStatement(new TExecuteStatementReq(handle, "SET 'mode' = 'normal'"))
                        .getOperationHandle();
                var page = manager.fetchResults(new TFetchResultsReq(setting, TFetchOrientation.FETCH_NEXT, 1));
                assertEquals(TStatusCode.SUCCESS_STATUS, page.getStatus().getStatusCode());
                assertTrue(page.getResults().getColumns().get(0).getStringVal().getValues().get(0)
                        .startsWith("setting saved in SQLRec session"));
            } finally {
                manager.closeSession(new TCloseSessionReq(handle));
            }
        }
    }

    @Test
    void sessionCloseWaitsForExecutionAndRemovesTheRegisteredOperation() throws Exception {
        try (Session session = new Session()) {
            CountDownLatch executing = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch closing = new CountDownLatch(1);
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq("SELECT 1"))).thenAnswer(call -> {
                executing.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return SqlProcessResult.msg("done", "msg");
            });
            var workers = Executors.newFixedThreadPool(2);
            try {
                var execution = workers.submit(() -> session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT 1")));
                assertTrue(executing.await(5, TimeUnit.SECONDS));
                var close = workers.submit(() -> {
                    closing.countDown();
                    return session.manager.closeSession(new TCloseSessionReq(session.handle));
                });
                assertTrue(closing.await(5, TimeUnit.SECONDS));
                assertThrows(TimeoutException.class, () -> close.get(100, TimeUnit.MILLISECONDS));
                release.countDown();
                TOperationHandle handle = execution.get(5, TimeUnit.SECONDS).getOperationHandle();
                assertEquals(TStatusCode.SUCCESS_STATUS, close.get(5, TimeUnit.SECONDS).getStatus().getStatusCode());
                assertFalse(session.manager.hasSession(session.handle));
                assertEquals(TStatusCode.INVALID_HANDLE_STATUS,
                        session.manager.closeOperation(new TCloseOperationReq(handle)).getStatus().getStatusCode());
                assertThrows(TException.class, () -> session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT 2")));
                verify(session.proxy).closeSession();
            } finally {
                release.countDown();
                workers.shutdownNow();
            }
        }
    }

    @Test
    void timeoutSweepSkipsLockedSessionThatIsNotIdle() throws Exception {
        try (Session session = new Session(); var worker = Executors.newSingleThreadExecutor()) {
            TSessionHandle second = session.manager.openSession(new TOpenSessionReq()).getSessionHandle();
            try {
                var sessionsField = SessionManager.class.getDeclaredField("sessions");
                sessionsField.setAccessible(true);
                var sessions = (Map<?, ?>) sessionsField.get(session.manager);
                // Choose the first entry in scan order so the idle session is only reached if it is skipped.
                var entries = sessions.entrySet().iterator();
                var active = entries.next();
                var idle = entries.next();
                var lastAccess = idle.getValue().getClass().getDeclaredField("lastAccessTime");
                lastAccess.setAccessible(true);
                lastAccess.setLong(active.getValue(), System.currentTimeMillis());
                lastAccess.setLong(idle.getValue(), 0L);
                var expireSessions = SessionManager.class.getDeclaredMethod("expireSessions", long.class);
                expireSessions.setAccessible(true);

                synchronized (active.getValue()) {
                    worker.submit(() -> expireSessions.invoke(session.manager, TimeUnit.MINUTES.toMillis(1)))
                            .get(5, TimeUnit.SECONDS);
                    assertTrue(sessions.containsKey(active.getKey()));
                    assertFalse(sessions.containsKey(idle.getKey()));
                }
            } finally {
                session.manager.closeSession(new TCloseSessionReq(second));
            }
        }
    }

    @Test
    void scheduledExpirationClosesTheGatewayAndReleasesLocalResults() throws Exception {
        try (Session session = new Session()) {
            var closed = new CountDownLatch(1);
            when(session.proxy.closeSession()).thenAnswer(invocation -> {
                closed.countDown();
                return new TCloseSessionResp(success());
            });
            var result = mock(SqlProcessResult.class);
            when(session.executor.executeSqlAsync(any(SqlNode.class), eq("SELECT 1"))).thenReturn(result);
            var response = session.manager.executeStatement(new TExecuteStatementReq(session.handle, "SELECT 1"));
            assertEquals(TStatusCode.SUCCESS_STATUS, response.getStatus().getStatusCode());
            var operation = response.getOperationHandle();
            assertNotNull(operation);

            long interval = SqlRecConfigs.SESSION_CHECK_INTERVAL.getDefaultValue();
            long timeout = SqlRecConfigs.SESSION_IDLE_TIMEOUT.getDefaultValue();
            try {
                SqlRecConfigs.SESSION_CHECK_INTERVAL.setDefaultValue(10L);
                SqlRecConfigs.SESSION_IDLE_TIMEOUT.setDefaultValue(50L);
                session.manager.startTimeoutChecker();
                assertTrue(closed.await(5, TimeUnit.SECONDS), "idle session was not closed");
                assertFalse(session.manager.hasSession(session.handle));
                assertThrows(TException.class,
                        () -> session.manager.getOperationStatus(new TGetOperationStatusReq(operation)));
                verify(result).close();
                verify(session.proxy).closeSession();
            } finally {
                session.manager.stopTimeoutChecker();
                SqlRecConfigs.SESSION_CHECK_INTERVAL.setDefaultValue(interval);
                SqlRecConfigs.SESSION_IDLE_TIMEOUT.setDefaultValue(timeout);
            }
        }
    }

    @Test
    void thriftSessionRequestsReturnInvalidHandleAfterClose() throws Exception {
        try (var executors = mockConstruction(SqlExecutor.class);
             var gateways = mockConstruction(GatewayClient.class,
                     (gateway, ignored) -> when(gateway.closeSession()).thenReturn(new TCloseSessionResp(success())))) {
            var service = new TCLIServiceImpl();
            try {
                var handle = service.OpenSession(new TOpenSessionReq()).getSessionHandle();
                var info = new TGetInfoReq(handle, TGetInfoType.CLI_SERVER_NAME);
                var clientInfo = new TSetClientInfoReq();
                clientInfo.setSessionHandle(handle);
                var token = new TGetDelegationTokenReq();
                token.setSessionHandle(handle);

                var openInfo = service.GetInfo(info);
                assertEquals(TStatusCode.SUCCESS_STATUS, openInfo.getStatus().getStatusCode());
                assertEquals("SQLRec", openInfo.getInfoValue().getStringValue());
                assertEquals(TStatusCode.SUCCESS_STATUS, service.SetClientInfo(clientInfo).getStatus().getStatusCode());
                assertEquals(TStatusCode.SUCCESS_STATUS,
                        service.CloseSession(new TCloseSessionReq(handle)).getStatus().getStatusCode());

                assertEquals(TStatusCode.INVALID_HANDLE_STATUS, service.GetInfo(info).getStatus().getStatusCode());
                assertEquals(TStatusCode.INVALID_HANDLE_STATUS, service.SetClientInfo(clientInfo).getStatus().getStatusCode());
                assertEquals(TStatusCode.INVALID_HANDLE_STATUS, service.GetDelegationToken(token).getStatus().getStatusCode());
                verify(gateways.constructed().getFirst(), never()).getDelegationToken(any());
            } finally {
                service.stop();
            }
        }
    }

    @Test
    void gatewayExceptionReturnsAnErrorResponseWithoutALocalOperation() throws Exception {
        try (Session session = new Session()) {
            TException failure = new TException("FLINK_GATEWAY_UNAVAILABLE: offline");
            when(session.proxy.executeStatement(any())).thenThrow(failure);

            TExecuteStatementResp response = session.manager.executeStatement(
                    new TExecuteStatementReq(session.handle, "SELECT * FROM remote_table"));

            assertEquals(TStatusCode.ERROR_STATUS, response.getStatus().getStatusCode());
            assertEquals(failure.getMessage(), response.getStatus().getErrorMessage());
            assertEquals("08001", response.getStatus().getSqlState());
            assertFalse(response.isSetOperationHandle());
            assertTrue(session.manager.hasSession(session.handle));
        }
    }

    @Test
    void uncheckedGatewayFailurePropagatesWithoutBecomingALocalErrorOperation() throws Exception {
        try (Session session = new Session()) {
            IllegalStateException failure = new IllegalStateException("unexpected Gateway failure");
            when(session.proxy.executeStatement(any())).thenThrow(failure);

            assertSame(failure, assertThrows(IllegalStateException.class,
                    () -> session.manager.executeStatement(
                            new TExecuteStatementReq(session.handle, "SELECT * FROM remote_table"))));
            assertTrue(session.manager.hasSession(session.handle));
        }
    }

    private static TStatus success() {
        return new TStatus(TStatusCode.SUCCESS_STATUS);
    }

    @Test
    void closingOrCancellingLocalOperationsReleasesTheirObservations() throws Exception {
        var composite = MetricsUtils.getCompositeMeterRegistry();
        var registry = new SimpleMeterRegistry();
        composite.add(registry);
        try {
            var closed = registry.counter(Consts.METRICS_OPERATION_CLOSE_COUNT);
            for (String action : java.util.List.of("operation", "cancel", "session")) {
                try (Session session = new Session()) {
                    SqlProcessResult result = mock(SqlProcessResult.class);
                    when(session.executor.executeSqlAsync(any(SqlNode.class), eq("SELECT 1"))).thenReturn(result);
                    TOperationHandle handle = session.manager.executeStatement(
                            new TExecuteStatementReq(session.handle, "SELECT 1")).getOperationHandle();
                    double previousCount = closed.count();
                    switch (action) {
                        case "operation" -> session.manager.closeOperation(new TCloseOperationReq(handle));
                        case "cancel" -> session.manager.cancelOperation(new TCancelOperationReq(handle));
                        case "session" -> session.manager.closeSession(new TCloseSessionReq(session.handle));
                    }
                    verify(result, times(1)).close();
                    assertEquals(previousCount + 1, closed.count(), action);
                    assertThrows(TException.class,
                            () -> session.manager.getOperationStatus(new TGetOperationStatusReq(handle)));
                }
            }
        } finally {
            composite.remove(registry);
            registry.close();
        }
    }

    private static final class Session implements AutoCloseable {
        private final TSessionHandle handle;
        private final MockedConstruction<SqlExecutor> executors = mockConstruction(SqlExecutor.class, (mock, context) -> {
            when(mock.getDefaultSchema()).thenReturn("default");
            when(mock.getSessionSettings()).thenReturn(Map.of());
            when(mock.parseStatement(anyString())).thenCallRealMethod();
        });
        private final MockedConstruction<GatewayClient> proxies = mockConstruction(GatewayClient.class, (mock, context) -> {
            when(mock.closeSession()).thenReturn(new TCloseSessionResp(success()));
        });
        private final SessionManager manager = new SessionManager();
        private final SqlExecutor executor;
        private final GatewayClient proxy;

        private Session() throws TException {
            handle = manager.openSession(new TOpenSessionReq()).getSessionHandle();
            executor = executors.constructed().get(0);
            proxy = proxies.constructed().get(0);
        }

        @Override
        public void close() throws TException {
            try {
                manager.closeSession(new TCloseSessionReq(handle));
            } finally {
                proxies.close();
                executors.close();
            }
        }
    }
}

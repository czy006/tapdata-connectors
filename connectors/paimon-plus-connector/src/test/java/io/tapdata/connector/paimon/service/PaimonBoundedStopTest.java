package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.commit.PaimonAsyncCommitScheduler;
import io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.write.*;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.entity.logger.Log;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.BucketMode;
import org.junit.jupiter.api.Test;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.SocketTimeoutException;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;

class PaimonBoundedStopTest {
    @Test void schedulerInterruptionMustBeRestoredOnlyOnCloseWorker() throws Exception {
        Fixture f = new Fixture(180);
        PaimonAsyncCommitScheduler scheduler = mock(PaimonAsyncCommitScheduler.class);
        InterruptedException interruption = new InterruptedException("scheduler interrupted");
        when(scheduler.shutdownAndAwait(anyLong(), any())).thenThrow(interruption).thenReturn(true);
        set(f.service, "asyncCommitScheduler", scheduler);
        assertSame(interruption, assertThrows(InterruptedException.class, f.service::close));
        f.worker().join(3000); assertFalse(f.worker().isAlive());
        assertTrue(f.worker().isInterrupted()); assertFalse(Thread.currentThread().isInterrupted());
        assertFalse(f.control().isRetained()); verify(scheduler, times(2)).shutdownAndAwait(anyLong(), any());
    }

    @Test void timeoutMustLogImmutableDiagnosticsAndAutomaticReleaseInstructionOnce() throws Exception {
        java.util.List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        Log log = mock(Log.class, invocation -> {
            if (invocation.getMethod().getName().equals("info")) { events.add(invocation.getArgument(0)); }
            return org.mockito.Mockito.RETURNS_DEFAULTS.answer(invocation);
        });
        Fixture f = new Fixture(1, log);
        PaimonAsyncCommitScheduler scheduler = mock(PaimonAsyncCommitScheduler.class);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        when(scheduler.shutdownAndAwait(anyLong(), any())).thenAnswer(i -> { entered.countDown(); await(release); return true; });
        set(f.service, "asyncCommitScheduler", scheduler); f.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS)); f.advance(1); f.joinFailedRetained();
            assertThrows(Exception.class, f.service::close);
            awaitCondition(() -> events.stream().anyMatch(e -> e.contains("event=finished")));
            assertEquals(1, events.stream().filter(e -> e.contains("event=finished")).count());
            assertEquals(1, events.stream().filter(e -> e.contains("event=timeout-retained")).count());
            String retained = events.stream().filter(e -> e.contains("event=timeout-retained")).findFirst().get();
            for (String field : new String[] {"remainingMs=0", "cancelRequested=true",
                    "executorTerminated=true", "inFlightAction="}) {
                assertTrue(retained.contains(field), retained);
            }
            assertTrue(retained.contains("待取得安全证明后自动释放"));
            assertFalse(events.stream().anyMatch(e -> e.contains("正常退出")));
        } finally { release.countDown(); f.worker().join(3000); }
    }

    @Test void blockedSchedulerConsumesBudgetWhileIdleTableClosesIndependently() throws Exception {
        Fixture f = new Fixture(1); Table t = f.table();
        PaimonAsyncCommitScheduler scheduler = mock(PaimonAsyncCommitScheduler.class);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        doAnswer(i -> { entered.countDown(); await(release); return true; })
                .when(scheduler).shutdownAndAwait(anyLong(), any());
        set(f.service, "asyncCommitScheduler", scheduler);
        f.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS)); f.advance(1); f.joinFailedRetained();
            verify(t.writer, never()).prepareCommit(anyLong());
            verify(t.io, timeout(3000)).close();
            assertSame(f.service, PaimonStopResources.retainedRoot(f.control()));
            release.countDown(); f.worker().join(3000);
        } finally { release.countDown(); t.lifecycle.shutdown(); assertTrue(t.lifecycle.awaitTermination(TimeUnit.SECONDS.toNanos(3))); }
    }

    @Test void blockedBusinessPrepareMustNotStartCommitOrFinalPrepareAfterDeadline() throws Exception {
        Fixture f = new Fixture(1); Table t = f.table();
        ((io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator) get(f.service, "microBatchCoordinator"))
                .acceptInitial("default.a", 1);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        when(t.writer.prepareCommit(anyLong())).thenAnswer(i -> {
            entered.countDown(); await(release); return Collections.singletonList(compactionMessage());
        });
        f.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS)); f.advance(1); f.joinFailedRetained();
            release.countDown(); f.worker().join(3000);
            verify(t.committer, never()).commit(anyLong(), anyList());
            verify(t.io, never()).close();
        } finally { release.countDown(); t.lifecycle.shutdown(); assertTrue(t.lifecycle.awaitTermination(TimeUnit.SECONDS.toNanos(3))); }
    }

    @Test void admittedCallbackMustRemainUnconfirmedAfterTotalDeadlineAndLateReturn() throws Exception {
        Fixture f = new Fixture(1);
        Catalog catalog = mock(Catalog.class); set(f.service, "catalog", catalog);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        set(f.service, "flushOffsetCallback", (java.util.function.Consumer<Object>)
                value -> { entered.countDown(); await(release); });
        io.tapdata.entity.event.control.HeartbeatEvent heartbeat = new io.tapdata.entity.event.control.HeartbeatEvent().init().referenceTime(100L);
        heartbeat.addInfo("syncStage", "CDC"); heartbeat.addInfo("streamOffset", "offset");
        heartbeat.addInfo("sourceTime", 100L); heartbeat.addInfo("nodeIds", Collections.singletonList("source"));
        AtomicReference<Throwable> callbackFailure = new AtomicReference<>();
        Thread callback = new Thread(() -> { try { f.service.processHeartbeat(heartbeat); } catch (Throwable e) { callbackFailure.set(e); } });
        callback.setDaemon(true); callback.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS)); f.start();
            awaitCondition(() -> { try { return f.control().isStarted(); } catch (Exception e) { throw new RuntimeException(e); } });
            f.advance(1); f.joinFailedRetained();
            release.countDown(); callback.join(3000); f.worker().join(3000);
            assertFalse(callback.isAlive()); assertNotNull(callbackFailure.get());
            io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator coordinator =
                    (io.tapdata.connector.paimon.commit.PaimonMicroBatchCoordinator) get(f.service, "microBatchCoordinator");
            assertTrue(coordinator.hasInFlight("source"), "迟到 callback 不得发布确认或清除 reservation");
            verify(catalog, never()).close();
        } finally { release.countDown(); }
    }

    @Test void connectorStopFailureMustNotInvokeBlockingWarnAndMustKeepRetainedServiceReachable() throws Exception {
        Fixture f = new Fixture(1); Catalog catalog = mock(Catalog.class);
        set(f.service, "catalog", catalog);
        RuntimeException original = new RuntimeException("catalog close failed");
        doThrow(original).when(catalog).close();
        io.tapdata.connector.paimon.PaimonConnector connector = new io.tapdata.connector.paimon.PaimonConnector();
        set(connector, "paimonService", f.service);
        Log log = mock(Log.class);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(i -> { await(release); return null; }).when(log).warn(anyString());
        doAnswer(i -> { await(release); return null; }).when(log).info(anyString());
        io.tapdata.pdk.apis.context.TapConnectionContext connection = mock(io.tapdata.pdk.apis.context.TapConnectionContext.class);
        when(connection.getLog()).thenReturn(log);
        AtomicReference<Throwable> outcome = new AtomicReference<>();
        Thread caller = new Thread(() -> { try { connector.onStop(connection); } catch (Throwable e) { outcome.set(e); } });
        caller.setDaemon(true); caller.start();
        try {
            caller.join(3000); assertFalse(caller.isAlive()); assertSame(original, outcome.get());
            assertNull(get(connector, "paimonService"));
            assertSame(f.service, PaimonStopResources.retainedRoot(f.control()));
            verify(log, never()).warn(anyString());
        } finally { release.countDown(); }
    }

    @Test void catalogAllocatedAfterStopDeadlineIsStillClosed(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path warehouse) throws Exception {
        AtomicLong nanos = new AtomicLong();
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse(warehouse.toString());
        config.setDatabase("default");
        config.setStopTimeoutSeconds(1);
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> {},
                PaimonAsyncCommitScheduler::newDaemonExecutor, nanos::get);
        PaimonStopController controller = (PaimonStopController) get(service, "stopController");
        Catalog catalog = mock(Catalog.class);
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch finishCreation = new CountDownLatch(1);
        AtomicReference<Throwable> initFailure = new AtomicReference<>();
        AtomicReference<Throwable> stopFailure = new AtomicReference<>();

        Thread initializer = new Thread(() -> {
            try (org.mockito.MockedStatic<org.apache.paimon.catalog.CatalogFactory> factory =
                         mockStatic(org.apache.paimon.catalog.CatalogFactory.class)) {
                factory.when(() -> org.apache.paimon.catalog.CatalogFactory.createCatalog(
                        any(org.apache.paimon.catalog.CatalogContext.class))).thenAnswer(call -> {
                    creating.countDown();
                    await(finishCreation);
                    return catalog;
                });
                service.init();
            } catch (Throwable failure) { initFailure.set(failure); }
        });
        Thread stopper = new Thread(() -> {
            try { service.close(); }
            catch (Throwable failure) { stopFailure.set(failure); }
        });
        initializer.setDaemon(true);
        stopper.setDaemon(true);
        initializer.start();
        try {
            assertTrue(creating.await(3, TimeUnit.SECONDS));
            stopper.start();
            awaitCondition(controller::isStarted);
            nanos.set(TimeUnit.SECONDS.toNanos(1));
            stopper.join(3_000L);
            assertFalse(stopper.isAlive());
            assertInstanceOf(PaimonStopController.StopTimeoutException.class, stopFailure.get());
            assertSame(service, PaimonStopResources.retainedRoot(controller));
        } finally {
            finishCreation.countDown();
        }
        initializer.join(3_000L);
        assertFalse(initializer.isAlive());
        assertNotNull(initFailure.get());
        verify(catalog, timeout(3000)).close();
        awaitCondition(() -> PaimonStopResources.retainedRoot(controller) == null);
        assertSame(stopFailure.get(), controller.terminal().failure);
    }

    @Test void catalogCloseTimeoutMustReturnRetainAndRefuseLatePublication() throws Exception {
        Fixture f = new Fixture(10);
        Catalog catalog = mock(Catalog.class);
        set(f.service, "catalog", catalog);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        doAnswer(i -> { entered.countDown(); await(release); return null; }).when(catalog).close();
        f.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            f.advance(10);
            f.joinFailedRetained();
            assertSame(f.service, PaimonStopResources.retainedRoot(f.control()));
            Throwable terminal = f.error.get();
            assertSame(terminal, assertThrows(Exception.class, f.service::close));
            release.countDown();
            f.worker().join(3000);
            awaitCondition(() -> {
                try { return get(f.service, "catalog") == null; }
                catch (Exception failure) { throw new AssertionError(failure); }
            });
            assertSame(terminal, f.control().terminal().failure);
            verify(catalog, times(1)).close();
        } finally { release.countDown(); }
    }

    @Test void ignoredInterruptKeepsSpillUntilLatePhysicalExit() throws Exception {
        Fixture f = new Fixture(10);
        Table t = f.table();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Future<CompactResult> future = t.lifecycle.compactionExecutor().submit(task(entered, release, false));
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        f.start();
        try {
            awaitCondition(future::isCancelled);
            verify(t.committer, timeout(3000)).close();
            assertFalse(t.lifecycle.isTerminated());
            awaitSnapshotOwnersReleased(f);
            f.advance(10);
            f.caller.join(3000);
            assertFalse(f.caller.isAlive());
            assertNull(f.error.get());
            verify(t.writer, never()).close();
            verify(t.io, never()).close();
            release.countDown();
            verify(t.io, timeout(3000)).close();
            assertTrue(t.lifecycle.isTerminated());
            verify(t.committer, never()).commit(anyLong(), anyList());
        } finally { release.countDown(); }
    }

    @Test void knownCompactionIoFailureSurvivesWriterCloseTimeout() throws Exception {
        Fixture f = new Fixture(1);
        Table t = f.table();
        SocketTimeoutException original = new SocketTimeoutException("compaction storage timeout");
        Future<CompactResult> compaction = t.lifecycle.compactionExecutor().submit(new CompactTask(null) {
            @Override protected CompactResult doCompact() throws Exception {
                throw original;
            }
        });
        assertSame(original, assertThrows(ExecutionException.class,
                () -> compaction.get(3, TimeUnit.SECONDS)).getCause());

        CountDownLatch writerClosing = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);
        doAnswer(invocation -> {
            writerClosing.countDown();
            await(releaseWriter);
            return null;
        }).when(t.writer).close();

        f.start();
        try {
            assertTrue(writerClosing.await(3, TimeUnit.SECONDS));
            awaitSnapshotOwnersReleased(f);
            verify(t.io, never()).close();
            f.advance(1);

            f.caller.join(3000);
            assertFalse(f.caller.isAlive());
            Throwable failure = f.error.get();
            assertNotNull(failure, "A known storage error cannot be reported as successful detachment");
            assertSame(original, failure == original ? failure : failure.getCause());
            assertSame(failure, f.control().terminal().failure);
            assertSame(failure, assertThrows(Exception.class, f.service::close));
        } finally {
            releaseWriter.countDown();
        }
        verify(t.io, timeout(3000)).close();
    }

    @Test void cooperativeCancellationClosesOnlyAfterPhysicalExit() throws Exception {
        Fixture f = new Fixture(10);
        Table t = f.table();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Future<CompactResult> future = t.lifecycle.compactionExecutor().submit(task(entered, release, true));
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        f.start();
        try {
            f.caller.join(3000);
            assertFalse(f.caller.isAlive());
            assertNull(f.error.get());
            assertTrue(future.isCancelled());
            assertTrue(t.lifecycle.isTerminated());
            verify(t.committer, never()).commit(anyLong(), anyList());
            verify(t.io, times(1)).close();
        } finally { release.countDown(); }
    }

    @Test void insufficientFinalBudgetMustSkipPrepareAndCancelExistingTask() throws Exception {
        Fixture f = new Fixture(1);
        Table t = f.table();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        t.lifecycle.compactionExecutor().submit(task(entered, release, true));
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        f.start();
        try {
            f.caller.join(3000);
            assertFalse(f.caller.isAlive());
            assertNull(f.error.get());
            verify(t.io).close();
            assertEquals(1, f.control().terminal().discardedTables);
        } finally { release.countDown(); }
    }

    @Test void allocationReturningAfterTimeoutMustBindToRetainedLedgerAndRejectNextAction() throws Exception {
        Fixture f = new Fixture(1);
        PaimonStopResources.Scope scope = f.resources().scope("late constructor", f.control());
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Object allocated = new Object();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread constructor = new Thread(() -> {
            try { scope.create("blocked allocate", () -> { entered.countDown(); await(release); return allocated; }); }
            catch (Throwable failure) { error.set(failure); }
        });
        constructor.setDaemon(true); constructor.start();
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        f.start();
        try {
            PaimonStopController operation = f.control();
            awaitCondition(operation::isStarted);
            f.advance(1);
            f.joinFailedRetained();
            release.countDown(); constructor.join(3000);
            assertInstanceOf(PaimonStopController.FrozenException.class, error.get());
            assertTrue(scope.hasResources());
            assertThrows(PaimonStopController.FrozenException.class, () -> scope.run("late close", () -> fail("must not execute")));
        } finally { release.countDown(); }
    }

    @Test void blockedLogBackendAndFullQueueMustNotBlockStopOrSpawnPerServiceThreads() throws Exception {
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Log blocked = mock(Log.class);
        doAnswer(i -> { entered.countDown(); await(release); return null; }).when(blocked).info(anyString());
        PaimonStopLog.offer(blocked, "block backend", null);
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            long before = PaimonStopLog.droppedCount();
            for (int i = 0; i < 300; i++) { PaimonStopLog.offer(mock(Log.class), "queued", null); }
            Fixture f = new Fixture(1);
            f.start(); f.caller.join(1000);
            assertFalse(f.caller.isAlive()); assertNull(f.error.get());
            assertTrue(PaimonStopLog.droppedCount() > before);
            assertTrue(PaimonStopLog.queuedCount() <= 256);
            assertNotNull(f.control().terminal());
        } finally { release.countDown(); }
    }

    @Test void timedOutBusinessCommitKeepsPendingWhenTheResponseIsLost() throws Exception {
        Fixture f = new Fixture(10);
        Table t = f.table();
        ((PaimonMicroBatchCoordinator) get(f.service, "microBatchCoordinator")).acceptInitial("default.a", 1);
        java.util.List<org.apache.paimon.table.sink.CommitMessage> messages =
                Collections.singletonList(compactionMessage());
        when(t.writer.prepareCommit(anyLong())).thenReturn(messages);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        doAnswer(i -> { entered.countDown(); await(release); throw new RuntimeException("late response lost"); })
                .when(t.committer).commit(0, messages);
        f.start();
        try {
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            f.advance(10);
            f.joinFailedRetained();
            release.countDown();
            f.worker().join(3000);
            assertTrue(t.context.hasPendingCommit());
            verify(t.committer, times(1)).commit(0, messages);
            verify(t.committer, never()).filterAndCommit(anyMap());
            verify(t.writer, timeout(3000)).close();
            verify(t.io, timeout(3000)).close();
            assertThrows(Exception.class, t.context::retryPendingCommit);
        } finally { release.countDown(); }
    }

    @Test void blockedCdcPrepareReturnsReplayWarningWithoutCommitting() throws Exception {
        Fixture f = new Fixture(10);
        Table t = f.table();
        ((PaimonMicroBatchCoordinator) get(f.service, "microBatchCoordinator"))
                .acceptCdc("default.a", 1, Collections.singleton("lane"), 10);
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        Future<CompactResult> compaction = t.lifecycle.compactionExecutor().submit(task(entered, release, true));
        when(t.writer.prepareCommit(anyLong())).thenAnswer(i -> {
            compaction.get();
            return Collections.emptyList();
        });
        assertTrue(entered.await(3, TimeUnit.SECONDS));
        try {
            f.start();
            f.caller.join(3000);
            assertFalse(f.caller.isAlive());
            assertNull(f.error.get());
            assertEquals(Collections.singleton("default.a"), f.control().replayRequiredTables);
            verify(t.committer, never()).commit(anyLong(), anyList());
        } finally { release.countDown(); }
    }

    private static org.apache.paimon.table.sink.CommitMessage compactionMessage() {
        return new org.apache.paimon.table.sink.CommitMessageImpl(org.apache.paimon.data.BinaryRow.EMPTY_ROW,
                0, 1, org.apache.paimon.io.DataIncrement.emptyIncrement(),
                new org.apache.paimon.io.CompactIncrement(Collections.singletonList(mock(org.apache.paimon.io.DataFileMeta.class)),
                        Collections.singletonList(mock(org.apache.paimon.io.DataFileMeta.class)), Collections.emptyList()));
    }

    private static CompactTask task(CountDownLatch entered, CountDownLatch release, boolean cooperative) {
        return new CompactTask(null) {
            @Override protected CompactResult doCompact() throws Exception {
                entered.countDown();
                if (cooperative) { release.await(); } else { await(release); }
                return new CompactResult(Collections.emptyList(), Collections.emptyList());
            }
        };
    }
    private static void await(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) { try { latch.await(); break; } catch (InterruptedException e) { interrupted = true; } }
        if (interrupted) { Thread.currentThread().interrupt(); }
    }
    private static void awaitCondition(java.util.function.BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < end) { Thread.sleep(5); }
        assertTrue(condition.getAsBoolean());
    }
    private static void awaitSnapshotOwnersReleased(Fixture fixture) throws Exception {
        Object cleanup = get(fixture.service, "stopCleanup");
        Method ownersReleased = cleanup.getClass().getDeclaredMethod("ownersReleased");
        ownersReleased.setAccessible(true);
        awaitCondition(() -> {
            try { return (boolean) ownersReleased.invoke(cleanup); }
            catch (ReflectiveOperationException failure) { throw new AssertionError(failure); }
        });
    }

    private static Object get(Object owner, String name) throws Exception {
        Field f = owner.getClass().getDeclaredField(name); f.setAccessible(true); return f.get(owner);
    }
    private static void set(Object owner, String name, Object value) throws Exception {
        Field f = owner.getClass().getDeclaredField(name); f.setAccessible(true); f.set(owner, value);
    }
    static class Fixture {
        final AtomicLong nanos = new AtomicLong();
        final PaimonService service;
        final AtomicReference<Throwable> error = new AtomicReference<>();
        Thread caller;
        Fixture(int total) { this(total, mock(Log.class)); }
        Fixture(int total, Log log) {
            PaimonConfig config = new PaimonConfig(); config.setDatabase("default");
            config.setEnableAsyncCommit(false); config.setStopTimeoutSeconds(total);
            service = new PaimonService(config, log, () -> 100L, () -> {},
                    PaimonAsyncCommitScheduler::newDaemonExecutor, nanos::get);
            service.startForTest();
        }
        void start() { caller = new Thread(() -> { try { service.close(); } catch (Throwable failure) { error.set(failure); } }); caller.setDaemon(true); caller.start(); }
        void advance(long seconds) { nanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds)); }
        PaimonStopController control() throws Exception { return (PaimonStopController) get(service, "stopController"); }
        PaimonStopResources resources() throws Exception { return (PaimonStopResources) get(service, "stopResources"); }
        Thread worker() throws Exception { return control().worker; }
        void awaitPhase(String phase) throws Exception { PaimonStopController c = control(); awaitCondition(() -> c.progress.phase.equals(phase)); }
        void joinFailedRetained() throws Exception {
            caller.join(3000); assertFalse(caller.isAlive()); assertNotNull(error.get()); assertTrue(control().isRetained());
        }
        @SuppressWarnings("unchecked") Table table() throws Exception {
            Table t = new Table();
            PaimonStopResources.Scope scope = resources().scope("test writer", control());
            scope.reserve("test context").bind(t.context); t.context.attachStopScope(scope);
            ((Map<String, PaimonTableWriteContext>) get(service, "tableWriteContexts")).put("default.a", t.context);
            return t;
        }
    }
    private static class Table {
        final PaimonBucketWriterStrategy writer = mock(PaimonBucketWriterStrategy.class);
        final PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        final IOManager io = mock(IOManager.class);
        final PaimonCompactionLifecycle lifecycle = PaimonCompactionLifecycle.forTable("default.a");
        final PaimonTableWriteContext context;
        Table() throws Exception {
            when(writer.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
            when(writer.prepareCommit(anyLong())).thenReturn(Collections.emptyList());
            context = new PaimonTableWriteContext("default.a", "a", "user", writer, committer, io,
                    Collections.emptyList(), 0, PaimonTableWriteContext.CommitStateStore.NOOP, lifecycle);
        }
    }
}

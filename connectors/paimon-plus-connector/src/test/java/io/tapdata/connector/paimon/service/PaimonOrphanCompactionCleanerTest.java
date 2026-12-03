package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.commit.PaimonAsyncCommitScheduler;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.connector.paimon.util.SpillTestSupport;
import io.tapdata.connector.paimon.write.PaimonCompactionLifecycle;
import io.tapdata.connector.paimon.write.PaimonTableCommitter;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.entity.logger.Log;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.disk.IOManager;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Field;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

class PaimonOrphanCompactionCleanerTest {
    @ParameterizedTest
    @EnumSource(ClosePool.class)
    void workRetriesAfterSaturationWhileTheOtherClosePoolKeepsProgressing(ClosePool pool) throws Exception {
        ThreadPoolExecutor executor = pool.executor();
        int slots = executor.getMaximumPoolSize();
        assertTrue(slots >= 2);
        assertEquals(slots, executor.getCorePoolSize());
        assertTrue(executor.allowsCoreThreadTimeOut());

        CountDownLatch entered = new CountDownLatch(slots);
        CountDownLatch exited = new CountDownLatch(slots);
        CountDownLatch releaseOne = new CountDownLatch(1);
        CountDownLatch releaseRemaining = new CountDownLatch(1);
        CountDownLatch rejectedByObserver = new CountDownLatch(1);
        CountDownLatch retried = new CountDownLatch(1);
        CountDownLatch otherPoolProgress = new CountDownLatch(1);
        AtomicInteger runs = new AtomicInteger();
        try {
            for (int slot = 0; slot < slots; slot++) {
                CountDownLatch release = slot == 0 ? releaseOne : releaseRemaining;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!pool.submit(() -> holdSlot(entered, release, exited))) {
                    assertTrue(System.nanoTime() < deadline, "a close slot did not become available");
                    Thread.sleep(10);
                }
            }
            assertTrue(entered.await(3, TimeUnit.SECONDS), "all close workers must run independently");

            PaimonOrphanCompactionCleaner.watch(() -> {
                boolean accepted = pool.submit(() -> {
                    runs.incrementAndGet();
                    retried.countDown();
                });
                if (!accepted) { rejectedByObserver.countDown(); }
                return accepted;
            });
            assertTrue(rejectedByObserver.await(3, TimeUnit.SECONDS));
            assertFalse(retried.await(100, TimeUnit.MILLISECONDS));
            assertTrue(pool.other().submit(otherPoolProgress::countDown));
            assertTrue(otherPoolProgress.await(3, TimeUnit.SECONDS));

            releaseOne.countDown();
            assertTrue(retried.await(3, TimeUnit.SECONDS));
            assertEquals(1, runs.get());
            assertEquals(slots - 1, exited.getCount());
        } finally {
            releaseOne.countDown();
            releaseRemaining.countDown();
            assertTrue(exited.await(3, TimeUnit.SECONDS));
        }
    }

    @Test
    void lateSpillReleaseFailureMustRetainTheScopeAndItsOsLock(@TempDir Path tempDir) throws Exception {
        PaimonConfig config = new PaimonConfig();
        config.setStopTimeoutSeconds(1);
        config.setEnableAsyncCommit(false);
        AtomicLong nanos = new AtomicLong();
        PaimonService service = new PaimonService(config, mock(Log.class), () -> 100L, () -> { },
                PaimonAsyncCommitScheduler::newDaemonExecutor, nanos::get);
        service.startForTest();
        PaimonStopController controller = serviceField(service, "stopController", PaimonStopController.class);
        PaimonStopResources ledger = serviceField(service, "stopResources", PaimonStopResources.class);
        Catalog catalog = mock(Catalog.class);
        Field catalogField = PaimonService.class.getDeclaredField("catalog");
        catalogField.setAccessible(true);
        catalogField.set(service, catalog);

        IOManager io = SpillTestSupport.ownedIOManager(tempDir.toString());
        List<String> spillDirs = SpillTestSupport.spillDirsOf(io);
        Path lock = SpillTestSupport.ownerLockFile(spillDirs.get(0));
        Path originalLock = lock.resolveSibling("test-owner-moved");
        Files.move(lock, originalLock);
        Path obstruction = Files.createFile(Files.createDirectory(lock).resolve("obstruction"));

        String key = "default.late";
        PaimonBucketWriterStrategy writer = mock(PaimonBucketWriterStrategy.class);
        PaimonTableCommitter committer = mock(PaimonTableCommitter.class);
        PaimonTableWriteContext context = new PaimonTableWriteContext(key, "late", "writer", writer,
                committer, io, spillDirs, 0L, PaimonTableWriteContext.CommitStateStore.NOOP,
                PaimonCompactionLifecycle.withoutCompactionExecutor());
        PaimonStopResources.Scope scope = ledger.scope(key, controller);
        scope.reserve("writer context").bind(context);
        context.attachStopScope(scope);
        contexts(service).put(key, context);

        CountDownLatch writerClosing = new CountDownLatch(1);
        CountDownLatch releaseWriter = new CountDownLatch(1);
        doAnswer(invocation -> {
            writerClosing.countDown();
            assertTrue(releaseWriter.await(10, TimeUnit.SECONDS));
            return null;
        }).when(writer).close();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread caller = new Thread(() -> {
            try { service.close(); }
            catch (Throwable outcome) { failure.set(outcome); }
        });
        caller.setDaemon(true);
        Map<?, ?> failedCleanup = failedCleanupScopes();
        caller.start();
        try {
            assertTrue(writerClosing.await(3, TimeUnit.SECONDS));
            verify(committer, timeout(3000)).close();
            Object cleanup = serviceField(service, "stopCleanup", Object.class);
            Field tablesField = cleanup.getClass().getDeclaredField("tables");
            tablesField.setAccessible(true);
            Object tableCleanup = ((Map<?, ?>) tablesField.get(cleanup)).get(key);
            Field releaseProof = tableCleanup.getClass().getDeclaredField("ownerHandled");
            releaseProof.setAccessible(true);
            await(() -> readBoolean(tableCleanup, releaseProof));
            await(() -> controller.businessDrained);
            nanos.set(TimeUnit.SECONDS.toNanos(1));
            caller.join(3000);
            assertFalse(caller.isAlive());
            assertNull(failure.get());
            PaimonStopController.Terminal stopped = controller.terminal();
            assertFalse(stopped.retained);
            releaseWriter.countDown();

            await(() -> failedCleanup.containsKey(scope));
            await(() -> PaimonStopResources.retainedRoot(controller) == service);
            assertInstanceOf(DirectoryNotEmptyException.class, failedCleanup.get(scope));
            assertTrue(scope.hasResources());
            assertFalse(context.cleanupComplete());
            verify(catalog, never()).close();
            assertSame(stopped, controller.terminal());
            service.close();

            Files.delete(obstruction);
            Files.delete(lock);
            Files.move(originalLock, lock);
            assertTrue(SpillTestSupport.ownerRegistered(spillDirs.get(0)));
            assertTrue(SpillTestSupport.ownerLockHeld(spillDirs.get(0)));
        } finally {
            releaseWriter.countDown();
            if (Files.exists(originalLock)) {
                Files.deleteIfExists(obstruction);
                Files.deleteIfExists(lock);
                Files.move(originalLock, lock);
            }
            io.close();
            PaimonSpillDirCleaner.releaseAfterClose(spillDirs, true);
            failedCleanup.remove(scope);
            PaimonStopResources.releaseRetained(controller);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, PaimonTableWriteContext> contexts(PaimonService service)
            throws ReflectiveOperationException {
        Field field = PaimonService.class.getDeclaredField("tableWriteContexts");
        field.setAccessible(true);
        return (Map<String, PaimonTableWriteContext>) field.get(service);
    }

    private static Map<?, ?> failedCleanupScopes() throws ReflectiveOperationException {
        Field field = PaimonStopResources.class.getDeclaredField("FAILED_CLEANUP");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(null);
    }

    private static <T> T serviceField(PaimonService service, String name, Class<T> type)
            throws ReflectiveOperationException {
        Field field = PaimonService.class.getDeclaredField(name);
        field.setAccessible(true);
        return type.cast(field.get(service));
    }

    private static boolean readBoolean(Object instance, Field field) {
        try {
            return field.getBoolean(instance);
        } catch (IllegalAccessException failure) {
            throw new AssertionError(failure);
        }
    }

    private static void await(BooleanSupplier ready) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!ready.getAsBoolean() && System.nanoTime() < deadline) { Thread.sleep(10); }
        assertTrue(ready.getAsBoolean());
    }

    private static void holdSlot(CountDownLatch entered, CountDownLatch release, CountDownLatch exited) {
        entered.countDown();
        try {
            release.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            exited.countDown();
        }
    }

    private enum ClosePool {
        COMMITTERS,
        LOCAL;

        ClosePool other() { return this == COMMITTERS ? LOCAL : COMMITTERS; }

        boolean submit(Runnable task) {
            return this == COMMITTERS
                    ? PaimonOrphanCompactionCleaner.closeCommitter(task)
                    : PaimonOrphanCompactionCleaner.closeLocal(task);
        }

        ThreadPoolExecutor executor() throws ReflectiveOperationException {
            Field field = PaimonOrphanCompactionCleaner.class.getDeclaredField(name());
            field.setAccessible(true);
            return (ThreadPoolExecutor) field.get(null);
        }
    }
}

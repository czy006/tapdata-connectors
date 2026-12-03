package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.commit.PaimonAsyncCommitScheduler;
import io.tapdata.connector.paimon.commit.PaimonServiceLifecycle;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.fs.PaimonGuardedFileIO;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.connector.paimon.util.SpillTestSupport;
import io.tapdata.connector.paimon.write.PaimonCompactionLifecycle;
import io.tapdata.connector.paimon.write.PaimonNativeWriteAccess;
import io.tapdata.connector.paimon.write.PaimonStreamTableCommitter;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyFactory;
import io.tapdata.entity.logger.Log;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.compact.CompactResult;
import org.apache.paimon.compact.CompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.BufferFileReader;
import org.apache.paimon.disk.BufferFileWriter;
import org.apache.paimon.disk.FileIOChannel;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.AsyncPositionOutputStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.RETURNS_DEFAULTS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Paimon 1.3.2 的真实文件表、Spill 用户和原生 Changelog 恢复。 */
class PaimonServiceSyncStopIntegrationTest {
    private static final String TABLE_NAME = "service_sync_stop";
    private static final String TABLE_KEY = "default." + TABLE_NAME;
    private static final Identifier IDENTIFIER = Identifier.create("default", TABLE_NAME);

    @TempDir
    java.nio.file.Path tempDir;

    @Test
    void realSpillOutlivesDetachedStopAndRetiresOnlyAfterItsNativeUserExits() throws Exception {
        try (Fixture fixture = new Fixture(true, false)) {
            fixture.seedAndStartRealCompaction();
            long businessSnapshot = latestSnapshot(fixture.table).id();
            assertSecondOwnerRejected(fixture.contender, fixture.table);

            fixture.startClose();
            awaitStopping(fixture.service, fixture.closeReturned);
            awaitCondition(fixture.context::compactionCancellationRequested);
            awaitCondition(() -> tryRegisterOwner(fixture.contender, fixture.table));
            assertFalse(fixture.compaction.compactionExecutor().isTerminated());
            assertEquals(0, fixture.io.closeCount.get());
            assertSpillProtectionPresent(fixture.spillDirectories);
            assertEquals(0, SpillTestSupport.runStartupCleanup(fixture.spillDirectories,
                    (dir, bytes) -> { throw new AssertionError("活跃 Spill 被 stale cleaner 删除：" + dir); }));

            fixture.stopClock.addAndGet(TimeUnit.SECONDS.toNanos(60));
            fixture.awaitClose();
            awaitCondition(() -> fixture.hasStopEvent("outcome=SUCCESS_COMPACTION_DETACHED"));
            assertDoesNotThrow(fixture.service::close);
            assertFalse(fixture.context.cleanupComplete());
            assertEquals(0, fixture.io.closeCount.get());
            assertSpillProtectionPresent(fixture.spillDirectories);
            assertEquals(businessSnapshot, latestSnapshot(fixture.table).id());

            fixture.io.releaseSpill.countDown();
            PaimonServiceLifecycle lifecycle = serviceLifecycle(fixture.service);
            awaitCondition(() -> lifecycle.state() == PaimonServiceLifecycle.State.CLOSED);
            assertCompletedSnapshotAndCleanup(fixture, businessSnapshot);
            assertEquals(1L, normalExitCount(fixture.infos));
        }
    }

    @Test
    void nativeAsyncAbortExitsAndKeepsDropAndCatalogFencedUntilTheRawWriteExits() throws Exception {
        try (Fixture fixture = new Fixture(false, false);
                Catalog dropCatalog = fixture.openCatalog()) {
            Catalog oldCatalog = spy(fixture.catalog);
            setField(fixture.service, "catalog", oldCatalog);
            fixture.contender.startForTest();
            setField(fixture.contender, "catalog", dropCatalog);

            CountDownLatch rawWriteEntered = new CountDownLatch(1);
            CountDownLatch releaseRawWrite = new CountDownLatch(1);
            Path path = new Path(fixture.table.location(), "interrupted-native-output");
            FileIO guarded = fixture.table.fileIO();
            FileIO raw = (FileIO) field(guarded, "delegate").get(guarded);
            PositionOutputStream rawOutput = spy(raw.newOutputStream(path, false));
            doAnswer(invocation -> {
                rawWriteEntered.countDown();
                if (!releaseRawWrite.await(10, TimeUnit.SECONDS)) {
                    throw new AssertionError("Test did not release the native asynchronous output");
                }
                return invocation.callRealMethod();
            }).when(rawOutput).write(any(byte[].class), anyInt(), anyInt());
            FileIO intercepted = spy(raw);
            doReturn(rawOutput).when(intercepted).newOutputStream(path, false);
            setField(guarded, "delegate", intercepted);

            AtomicReference<AsyncPositionOutputStream> nativeOutput = new AtomicReference<>();
            AtomicReference<Throwable> abortFailure = new AtomicReference<>();
            fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                @Override
                protected CompactResult doCompact() throws Exception {
                    AsyncPositionOutputStream output = new AsyncPositionOutputStream(
                            guarded.newOutputStream(path, false));
                    nativeOutput.set(output);
                    output.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 1]);
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException cancellation) {
                        // The native producer's abort runs with the interrupt flag set.
                        Thread.currentThread().interrupt();
                        try {
                            output.close();
                        } catch (RuntimeException failure) {
                            abortFailure.set(failure);
                            throw failure;
                        }
                    }
                    return new CompactResult();
                }
            });
            try {
                assertTrue(rawWriteEntered.await(5, TimeUnit.SECONDS));
                fixture.startClose();
                awaitCondition(fixture.context::compactionTerminated);
                assertInstanceOf(InterruptedException.class, abortFailure.get().getCause());
                awaitCondition(() -> tryRegisterOwner(fixture.contender, fixture.table));

                assertThrows(PaimonJvmTableRegistry.DropDeferredException.class,
                        () -> fixture.contender.dropTable(TABLE_NAME));
                assertNotNull(dropCatalog.getTable(IDENTIFIER));
                verify(rawOutput, never()).close();
                verify(oldCatalog, never()).close();

                releaseRawWrite.countDown();
                Future<?> asyncTask = (Future<?>) field(nativeOutput.get(), "future").get(nativeOutput.get());
                asyncTask.get(3, TimeUnit.SECONDS);
                fixture.awaitClose();
                verify(rawOutput, times(1)).close();
                assertFalse(Files.exists(Paths.get(path.toUri())));
                verify(oldCatalog, times(1)).close();

                fixture.contender.dropTable(TABLE_NAME);
                assertThrows(Catalog.TableNotExistException.class, () -> dropCatalog.getTable(IDENTIFIER));
            } finally {
                releaseRawWrite.countDown();
            }
        }
    }

    @Test
    void cleanupRetiresAnIdleAsyncWriterWithoutACloseRequest() throws Exception {
        try (Fixture fixture = new Fixture(false, false)) {
            Path path = new Path(fixture.table.location(), "idle-native-output");
            AtomicReference<AsyncPositionOutputStream> output = new AtomicReference<>();
            fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                @Override
                protected CompactResult doCompact() throws Exception {
                    output.set(new AsyncPositionOutputStream(fixture.table.fileIO().newOutputStream(path, false)));
                    return new CompactResult();
                }
            }).get(5, TimeUnit.SECONDS);
            Future<?> asyncTask = (Future<?>) field(output.get(), "future").get(output.get());
            assertFalse(asyncTask.isDone());

            fixture.startClose();
            fixture.awaitClose();
            asyncTask.get(3, TimeUnit.SECONDS);
            assertFalse(Files.exists(Paths.get(path.toUri())));
        }
    }

    @Test
    void untrackedCrossSchemeOutputKeepsDropFenceAfterTheWriteOwnerIsReleased() throws Exception {
        try (Fixture fixture = new Fixture(false, false);
                Catalog dropCatalog = fixture.openCatalog()) {
            Catalog oldCatalog = spy(fixture.catalog);
            setField(fixture.service, "catalog", oldCatalog);
            fixture.contender.startForTest();
            setField(fixture.contender, "catalog", dropCatalog);

            FileIO guarded = fixture.table.fileIO();
            FileIO raw = (FileIO) field(guarded, "delegate").get(guarded);
            Path external = new Path("s3a://external-bucket/foreign-output");
            FileIO intercepted = spy(raw);
            PositionOutputStream rawOutput = mock(PositionOutputStream.class);
            doReturn(rawOutput).when(intercepted).newOutputStream(external, false);
            setField(guarded, "delegate", intercepted);

            String hash = (String) ((Map<?, ?>) field(fixture.service, "physicalTableByLogicalTable")
                    .get(fixture.service)).get(TABLE_KEY);
            String generation = (String) ((Map<?, ?>) field(fixture.service, "tableOwnerTokens")
                    .get(fixture.service)).get(TABLE_KEY);
            PaimonStopController controller = (PaimonStopController) field(fixture.service, "stopController")
                    .get(fixture.service);
            try {
                fixture.compaction.compactionExecutor().submit(new CompactTask(null) {
                    @Override
                    protected CompactResult doCompact() throws Exception {
                        try (PositionOutputStream output = guarded.newOutputStream(external, false)) {
                            output.write(1);
                        }
                        return new CompactResult();
                    }
                }).get(5, TimeUnit.SECONDS);
                verify(rawOutput).close();

                fixture.startClose();
                fixture.awaitClose();
                assertTrue(fixture.context.cleanupComplete());
                assertFalse(fixture.context.tableOutputQuiescent());
                assertDoesNotThrow(() -> registerOwner(fixture.contender, fixture.table));
                assertThrows(PaimonJvmTableRegistry.DropDeferredException.class,
                        () -> fixture.contender.dropTable(TABLE_NAME));
                assertNotNull(dropCatalog.getTable(IDENTIFIER));
                verify(oldCatalog, never()).close();
            } finally {
                // Remove only this deliberately unprovable fixture's persistent ownership record.
                PaimonJvmTableRegistry.allowDrop(hash, generation);
                PaimonStopResources.releaseRetained(controller);
            }
        }
    }

    private static Field field(Object target, String name) throws ReflectiveOperationException {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static void setField(Object target, String name, Object value) throws ReflectiveOperationException {
        field(target, name).set(target, value);
    }

    @ParameterizedTest
    @EnumSource(value = CoreOptions.ChangelogProducer.class, names = {"LOOKUP", "FULL_COMPACTION"})
    void pausePreservesBatchSnapshotAndNativeCompactionRecoversChangelog(
            CoreOptions.ChangelogProducer producer) throws Exception {
        try (Fixture fixture = new Fixture(false, false, producer)) {
            FileStoreTable table = fixture.table;
            StreamWriteBuilder maintenance = table.newStreamWriteBuilder().withCommitUser("external-maintenance");
            try (IOManager io = IOManager.create(Files.createDirectory(tempDir.resolve("baseline-io")).toString());
                    StreamTableWrite writer = maintenance.newWrite();
                    StreamTableCommit committer = maintenance.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(2, BinaryString.fromString("old-update")));
                writer.write(GenericRow.of(3, BinaryString.fromString("old-delete")));
                committer.commit(0, writer.prepareCommit(true, 0));
                writer.compact(BinaryRow.EMPTY_ROW, 0, true);
                committer.commit(1, writer.prepareCommit(true, 1));
            }
            ReadBuilder streamRead = table.copy(Collections.singletonMap("scan.mode", "latest")).newReadBuilder();
            StreamTableScan stream = streamRead.newStreamScan();
            assertTrue(stream.plan().splits().isEmpty());

            fixture.context.write(GenericRow.of(1, BinaryString.fromString("v0")));
            fixture.context.commit();
            fixture.context.write(GenericRow.of(1, BinaryString.fromString("v1")));
            fixture.context.commit();
            fixture.context.write(GenericRow.of(1, BinaryString.fromString("v2")));
            fixture.context.write(GenericRow.of(2, BinaryString.fromString("new-update")));
            fixture.context.write(GenericRow.ofKind(RowKind.DELETE, 3, BinaryString.fromString("old-delete")));
            fixture.context.commit();
            long businessSnapshot = latestSnapshot(table).id();
            fixture.rawWriter.compact(BinaryRow.EMPTY_ROW, 0, true);
            assertTrue(fixture.context.hasSubmittedCompaction());

            fixture.startClose();
            fixture.awaitClose();
            awaitCondition(() -> fixture.hasStopEvent("pendingChangelogTables=[" + TABLE_KEY + "]"));
            assertEquals(businessSnapshot, latestSnapshot(table).id());
            ReadBuilder batchRead = table.newReadBuilder();
            assertEquals(Arrays.asList("INSERT:1:v2", "INSERT:2:new-update"),
                    read(batchRead, batchRead.newScan().plan()));
            assertTrue(stream.plan().splits().isEmpty());

            assertDoesNotThrow(() -> registerOwner(fixture.contender, table));
            // 模拟恢复后的外部维护：由 Paimon 1.3.2 按表模式生产流读变更。
            try (IOManager io = IOManager.create(Files.createDirectory(tempDir.resolve("recovery-io")).toString());
                    StreamTableWrite writer = maintenance.newWrite();
                    StreamTableCommit committer = maintenance.newCommit()) {
                writer.withIOManager(io);
                writer.compact(BinaryRow.EMPTY_ROW, 0, true);
                committer.commit(2, writer.prepareCommit(true, 2));
            }
            assertEquals(Arrays.asList(
                            "DELETE:3:old-delete", "INSERT:1:v2",
                            "UPDATE_AFTER:2:new-update", "UPDATE_BEFORE:2:old-update"),
                    read(streamRead, stream.plan()));
            assertTrue(stream.plan().splits().isEmpty());
            assertEquals(0, fixture.offsetCallbacks.get());
        }
    }

    private static List<String> read(ReadBuilder read, TableScan.Plan plan) throws IOException {
        List<String> rows = new ArrayList<>();
        read.newRead().createReader(plan.splits())
                .forEachRemaining(row -> rows.add(row.getRowKind().name() + ":"
                        + row.getInt(0) + ":" + row.getString(1)));
        Collections.sort(rows);
        return rows;
    }

    private static void awaitCondition(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean());
    }

    @Test
    void runtimeExceptionFromInfoLoggerMustNotBreakSnapshotCommitOrResourceCleanup()
            throws Exception {
        try (Fixture fixture = new Fixture(false, true)) {
            fixture.seedAndStartRealCompaction();
            long businessSnapshot = latestSnapshot(fixture.table).id();
            fixture.startClose();
            fixture.awaitClose();
            awaitCondition(() -> fixture.infoFailures.get() > 0);
            assertCompletedSnapshotAndCleanup(fixture, businessSnapshot);
            assertDoesNotThrow(fixture.service::close);
            assertDoesNotThrow(() -> registerOwner(fixture.contender, fixture.table));
        }
    }

    private static void assertCompletedSnapshotAndCleanup(Fixture fixture, long businessSnapshot)
            throws Exception {
        assertTrue(fixture.compaction.compactionExecutor().isTerminated(),
                "Service 返回前必须取得真实 executor termination");
        assertEquals(businessSnapshot, latestSnapshot(fixture.table).id());
        assertEquals(3, activeFiles(fixture.table));
        assertEquals(1, fixture.io.closeCount.get());
        assertEquals(3L, fixture.savedIdentifier.get());
        assertEquals(0, fixture.offsetCallbacks.get());
        for (String spillDirectory : fixture.spillDirectories) {
            File directory = new File(spillDirectory);
            assertFalse(directory.exists(), "结束后 Spill 目录必须删除：" + directory);
            assertFalse(ownerMarker(directory).exists(), "结束后 owner marker 必须删除");
        }
        assertEquals(PaimonServiceLifecycle.State.CLOSED, serviceLifecycle(fixture.service).state());
    }

    private static void assertSpillProtectionPresent(List<String> directories) {
        assertFalse(directories.isEmpty(), "fixture 必须拥有真实 Spill 目录");
        for (String spillDirectory : directories) {
            File directory = new File(spillDirectory);
            assertTrue(directory.isDirectory(), "真实任务尚未结束：" + directory);
            assertTrue(ownerMarker(directory).isFile(), "等待期间 owner marker 必须保留");
            assertTrue(SpillTestSupport.ownerLockHeld(spillDirectory), "等待期间租约锁必须被持有");
        }
    }

    private static File ownerMarker(File directory) {
        return SpillTestSupport.ownerLockFile(directory);
    }

    private static long normalExitCount(List<String> events) {
        return events.stream().filter(event -> event.contains("正常退出")).count();
    }

    private static int activeFiles(FileStoreTable table) throws Exception {
        int count = 0;
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            count += ((DataSplit) split).dataFiles().size();
        }
        return count;
    }

    private static Snapshot latestSnapshot(FileStoreTable table) {
        return table.latestSnapshot().orElseThrow(() -> new AssertionError("缺少已提交 Snapshot"));
    }

    private static PaimonConfig config() {
        PaimonConfig config = new PaimonConfig();
        config.setDatabase("default");
        config.setBatchAccumulationSize(100);
        config.setCommitIntervalMs(30_000);
        config.setEnableAsyncCommit(false);
        return config;
    }

    private static void awaitStopping(PaimonService service, CountDownLatch returned) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L);
        while (serviceLifecycle(service).state() != PaimonServiceLifecycle.State.STOPPING
                && returned.getCount() != 0L && System.nanoTime() < deadline) {
            Thread.sleep(1L);
        }
        assertEquals(PaimonServiceLifecycle.State.STOPPING, serviceLifecycle(service).state());
    }

    private static PaimonServiceLifecycle serviceLifecycle(PaimonService service) throws Exception {
        Field field = PaimonService.class.getDeclaredField("lifecycle");
        field.setAccessible(true);
        return (PaimonServiceLifecycle) field.get(service);
    }

    private static PaimonStreamTableCommitter commitAdapter(StreamTableCommit rawCommitter)
            throws Exception {
        // 保持生产构造器的包可见性；fixture 使用真实适配器，不复制提交恢复语义。
        Constructor<PaimonStreamTableCommitter> constructor =
                PaimonStreamTableCommitter.class.getDeclaredConstructor(StreamTableCommit.class);
        constructor.setAccessible(true);
        return constructor.newInstance(rawCommitter);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, PaimonTableWriteContext> contexts(PaimonService service) throws Exception {
        Field field = PaimonService.class.getDeclaredField("tableWriteContexts");
        field.setAccessible(true);
        return (Map<String, PaimonTableWriteContext>) field.get(service);
    }

    private static void registerOwner(PaimonService service, FileStoreTable table) throws Exception {
        Method register = PaimonService.class.getDeclaredMethod(
                "registerPhysicalTableOwner", String.class, FileStoreTable.class);
        register.setAccessible(true);
        register.invoke(service, TABLE_KEY, table);
    }

    private static void unregisterOwner(PaimonService service) throws Exception {
        if (service != null) {
            Method unregister = PaimonService.class.getDeclaredMethod(
                    "unregisterPhysicalTableOwner", String.class);
            unregister.setAccessible(true);
            unregister.invoke(service, TABLE_KEY);
        }
    }

    private static boolean tryRegisterOwner(PaimonService contender, FileStoreTable table) {
        try {
            registerOwner(contender, table);
            return true;
        } catch (InvocationTargetException busy) {
            assertInstanceOf(IllegalStateException.class, busy.getCause());
            return false;
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    private static void assertSecondOwnerRejected(PaimonService contender, FileStoreTable table) {
        InvocationTargetException rejected = assertThrows(
                InvocationTargetException.class, () -> registerOwner(contender, table));
        assertInstanceOf(IllegalStateException.class, rejected.getCause());
    }

    private static Thread closeWorker(PaimonService service) throws Exception {
        Field operationField = PaimonService.class.getDeclaredField("closeOperation");
        operationField.setAccessible(true);
        Object operation = operationField.get(service);
        if (operation == null) {
            return null;
        }
        Field workerField = operation.getClass().getDeclaredField("worker");
        workerField.setAccessible(true);
        return (Thread) workerField.get(operation);
    }

    private static void joinAndAssertStopped(Thread thread) throws InterruptedException {
        if (thread != null) {
            thread.join(TimeUnit.SECONDS.toMillis(30L));
            assertFalse(thread.isAlive(), "finally 放行后测试线程仍未结束：" + thread.getName());
        }
    }

    /** 同时接受 Log.info(String) 和 Log.info(String, Object...)，不依赖某个日志格式化实现。 */
    private static String renderedMessage(Object[] arguments) {
        if (arguments.length == 0) {
            return "";
        }
        String message = String.valueOf(arguments[0]);
        List<Object> values = new ArrayList<>();
        for (int i = 1; i < arguments.length; i++) {
            if (arguments[i] instanceof Object[]) {
                Collections.addAll(values, (Object[]) arguments[i]);
            } else {
                values.add(arguments[i]);
            }
        }
        for (Object value : values) {
            int position = message.indexOf("{}");
            if (position < 0) {
                break;
            }
            message = message.substring(0, position) + value + message.substring(position + 2);
        }
        return message;
    }

    private final class Fixture implements AutoCloseable {
        final List<String> infos = new CopyOnWriteArrayList<>();
        final AtomicInteger infoFailures = new AtomicInteger();
        final AtomicInteger offsetCallbacks = new AtomicInteger();
        final AtomicLong savedIdentifier = new AtomicLong(-1L);
        final AtomicLong stopClock = new AtomicLong(System.nanoTime());
        final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        final CountDownLatch closeReturned = new CountDownLatch(1);
        Catalog catalog;
        FileStoreTable table;
        PaimonService service;
        PaimonService contender;
        PaimonCompactionLifecycle compaction;
        BlockingSpillIO io;
        TableWriteImpl<?> rawWriter;
        StreamTableCommit rawCommitter;
        PaimonTableWriteContext context;
        List<String> spillDirectories = Collections.emptyList();
        Thread closer;

        Fixture(boolean blockSpill, boolean throwInfo) throws Exception {
            this(blockSpill, throwInfo, CoreOptions.ChangelogProducer.NONE);
        }

        Fixture(boolean blockSpill, boolean throwInfo, CoreOptions.ChangelogProducer producer) throws Exception {
            try {
                String ioTmpDir = Files.createDirectory(tempDir.resolve("io")).toString();
                catalog = openCatalog();
                catalog.createDatabase("default", true);
                Map<String, String> options = new HashMap<>();
                options.put("bucket", "1");
                options.put(CoreOptions.CHANGELOG_PRODUCER.key(), producer.toString());
                if (producer == CoreOptions.ChangelogProducer.LOOKUP) {
                    // Leave the recent level-0 commits for the explicit compaction in this scenario.
                    options.put(CoreOptions.LOOKUP_COMPACT.key(), "gentle");
                    options.put(CoreOptions.LOOKUP_WAIT.key(), "false");
                }
                options.put("num-levels", "2");
                options.put("num-sorted-run.compaction-trigger", "100");
                options.put("sort-spill-threshold", "2");
                options.put("write-buffer-size", "1mb");
                options.put("snapshot.expire.execution-mode", "SYNC");
                catalog.createTable(IDENTIFIER,
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("value", DataTypes.STRING())
                                .primaryKey("id")
                                .options(options)
                                .build(), false);
                table = (FileStoreTable) catalog.getTable(IDENTIFIER);
                Log log = mock(Log.class, invocation -> {
                    if ("info".equals(invocation.getMethod().getName())) {
                        infos.add(renderedMessage(invocation.getArguments()));
                        if (throwInfo) {
                            infoFailures.incrementAndGet();
                            throw new IllegalStateException("S13 INFO 日志组件故障");
                        }
                    }
                    return RETURNS_DEFAULTS.answer(invocation);
                });
                service = new PaimonService(config(), log, System::currentTimeMillis, () -> { },
                        PaimonAsyncCommitScheduler::newDaemonExecutor, stopClock::get);
                service.setFlushOffsetCallback(ignored -> offsetCallbacks.incrementAndGet());
                service.startForTest();
                contender = new PaimonService(config(), mock(Log.class), System::currentTimeMillis, () -> { });
                compaction = PaimonCompactionLifecycle.forTable(TABLE_KEY);
                io = new BlockingSpillIO(ioTmpDir, blockSpill);
                String commitUser = "service-sync-stop-user";
                StreamWriteBuilder builder = table.newStreamWriteBuilder().withCommitUser(commitUser);
                rawWriter = (TableWriteImpl<?>) builder.newWrite().withIOManager(io);
                rawWriter.withCompactExecutor(compaction.compactionExecutor());
                rawCommitter = builder.newCommit();
                PaimonWriteSemanticContract contract =
                        PaimonWriteSemanticContractResolver.resolve(TABLE_KEY, table);
                PaimonBucketWriterStrategy strategy = PaimonBucketWriterStrategyFactory.create(
                        new PaimonBucketWriterStrategyContext(
                                TABLE_KEY, table, rawWriter, commitUser, io, contract),
                        DefaultPaimonBucketWriterRuntimeFactory.INSTANCE);
                spillDirectories = SpillTestSupport.spillDirsOf(io.delegate);
                context = new PaimonTableWriteContext(
                        TABLE_KEY, TABLE_NAME, commitUser, strategy,
                        commitAdapter(rawCommitter), io, spillDirectories,
                        0L, savedIdentifier::set, compaction,
                        PaimonNativeWriteAccess.of(rawWriter));
                Method track = PaimonTableWriteContext.class.getDeclaredMethod(
                        "trackOutputs", PaimonGuardedFileIO.Outputs.class);
                track.setAccessible(true);
                assertInstanceOf(PaimonGuardedFileIO.class, table.fileIO());
                track.invoke(context, new PaimonGuardedFileIO.Outputs(table.location(), true));
                registerOwner(service, table);
                contexts(service).put(TABLE_KEY, context);
            } catch (Exception failure) {
                try {
                    close();
                } catch (Exception cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        }

        Catalog openCatalog() {
            Options catalogOptions = new Options();
            catalogOptions.set("warehouse", tempDir.toUri().toString());
            return CatalogFactory.createCatalog(PaimonGuardedFileIO.wrapCatalog(
                    catalogOptions, new org.apache.hadoop.conf.Configuration(false)));
        }

        void seedAndStartRealCompaction() throws Exception {
            for (int version = 0; version < 3; version++) {
                context.write(GenericRow.of(1, BinaryString.fromString("v" + version)));
                context.commit();
            }
            assertEquals(3, activeFiles(table), "必须先证明三个真实且已提交的 L0 文件");
            // Paimon 1.3.2 MergeSorter 仅在读入 runs 超过阈值时真正 Spill；显式 full
            // compact 保证此 fixture 不会因为自动 compaction 尚未触发而产生假阳性。
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/mergetree/MergeSorter.java#L104-L173
            rawWriter.compact(BinaryRow.EMPTY_ROW, 0, true);
            assertTrue(io.spillEntered.await(10L, TimeUnit.SECONDS), "没有进入真实 Spill");
            assertNotNull(io.spillStack.get());
            assertTrue(io.spillStack.get().contains("org.apache.paimon.mergetree.MergeSorter.spill"));
            assertTrue(io.spillStack.get().contains("org.apache.paimon.mergetree.compact.MergeTreeCompactTask"));
        }

        void startClose() {
            closer = new Thread(() -> {
                try {
                    service.close();
                } catch (Throwable failure) {
                    closeFailure.set(failure);
                } finally {
                    closeReturned.countDown();
                }
            }, "S03-real-spill-service-close");
            closer.setDaemon(true);
            closer.start();
        }

        void awaitClose() throws Exception {
            assertTrue(closeReturned.await(5, TimeUnit.SECONDS));
            joinAndAssertStopped(closer);
            assertNull(closeFailure.get());
        }

        boolean hasStopEvent(String event) {
            return infos.stream().anyMatch(info -> info.contains(event));
        }

        @Override
        public void close() throws Exception {
            if (io != null) {
                io.releaseSpill.countDown();
            }
            try {
                joinAndAssertStopped(closer);
                if (service != null) {
                    joinAndAssertStopped(closeWorker(service));
                }
            } finally {
                if (compaction != null) {
                    compaction.compactionExecutor().shutdown();
                    assertTrue(compaction.compactionExecutor().awaitTermination(30L, TimeUnit.SECONDS),
                            "fixture 放行后必须证明真实 Compaction executor 终止");
                }
            }
            try {
                if (context != null) {
                    context.close();
                } else {
                    try {
                        if (rawWriter != null) { rawWriter.close(); }
                    } finally {
                        try {
                            if (rawCommitter != null) { rawCommitter.close(); }
                        } finally {
                            if (io != null) { io.close(); }
                            PaimonSpillDirCleaner.releaseAfterClose(spillDirectories, true);
                        }
                    }
                }
            } finally {
                try {
                    unregisterOwner(service);
                    unregisterOwner(contender);
                } finally {
                    if (catalog != null) { catalog.close(); }
                }
            }
        }
    }

    /** 仅阻塞真实 Spill 的文件打开；目录和 channel 仍由原生 IOManagerImpl 管理。 */
    private static final class BlockingSpillIO implements IOManager {
        final IOManagerImpl delegate;
        final CountDownLatch spillEntered = new CountDownLatch(1);
        final CountDownLatch releaseSpill;
        final AtomicReference<String> spillStack = new AtomicReference<>();
        final AtomicInteger closeCount = new AtomicInteger();

        BlockingSpillIO(String tmpDir, boolean blockSpill) {
            delegate = SpillTestSupport.ownedIOManager(tmpDir);
            releaseSpill = new CountDownLatch(blockSpill ? 1 : 0);
        }

        @Override
        public BufferFileWriter createBufferFileWriter(FileIOChannel.ID channel) throws IOException {
            StringBuilder stack = new StringBuilder();
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                stack.append(frame.getClassName()).append('.').append(frame.getMethodName()).append('\n');
            }
            spillStack.compareAndSet(null, stack.toString());
            spillEntered.countDown();
            while (true) {
                try {
                    releaseSpill.await();
                    break;
                } catch (InterruptedException ignored) {
                    // 模拟文件系统不可中断阻塞；cancel 不能被当成实际执行结束。
                }
            }
            return delegate.createBufferFileWriter(channel);
        }

        @Override
        public BufferFileReader createBufferFileReader(FileIOChannel.ID channel) throws IOException {
            return delegate.createBufferFileReader(channel);
        }

        @Override
        public FileIOChannel.ID createChannel() { return delegate.createChannel(); }

        @Override
        public FileIOChannel.ID createChannel(String prefix) { return delegate.createChannel(prefix); }

        @Override
        public String[] tempDirs() { return delegate.tempDirs(); }

        @Override
        public FileIOChannel.Enumerator createChannelEnumerator() { return delegate.createChannelEnumerator(); }

        @Override
        public void close() throws Exception {
            closeCount.incrementAndGet();
            delegate.close();
        }
    }
}

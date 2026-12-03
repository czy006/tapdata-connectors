package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.util.SpillTestSupport;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;
import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContractResolver;
import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategyFactory;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/** 保留原生不安全关闭的 FNF 复现，并验证新协议在真实 Spill 结束后才释放目录。 */
class PaimonCompactionSpillLifecycleIntegrationTest {
    private static final String DATABASE = "default";
    private static final String TABLE = "spill_lifecycle";
    @TempDir java.nio.file.Path tempDir;
    private Catalog catalog;
    private String ioTmpDir;
    private int ownerLocksBefore;

    @BeforeEach
    void setUp() throws Exception {
        ownerLocksBefore = ownerLockCount();
        ioTmpDir = Files.createDirectory(tempDir.resolve("io")).toString();
        catalog = CatalogFactory.createCatalog(CatalogContext.create(new Path(tempDir.toUri())));
        catalog.createDatabase(DATABASE, true);
        Map<String, String> options = new HashMap<>();
        options.put("bucket", "1");
        options.put("num-levels", "2");
        options.put("num-sorted-run.compaction-trigger", "100");
        options.put("sort-spill-threshold", "2");
        options.put("write-buffer-size", "1mb");
        options.put("snapshot.expire.execution-mode", "SYNC");
        catalog.createTable(Identifier.create(DATABASE, TABLE), Schema.newBuilder()
                .column("id", DataTypes.INT()).column("value", DataTypes.STRING())
                .primaryKey("id").options(options).build(), false);
    }

    @AfterEach
    void tearDown() throws Exception {
        assertAll(
                () -> { if (catalog != null) { catalog.close(); } },
                () -> assertEquals(ownerLocksBefore, ownerLockCount(),
                        "删除临时目录不能代替释放 owner 文件锁及通道"));
    }

    private static int ownerLockCount() {
        return SpillTestSupport.ownerRegistrationCount();
    }

    private FileStoreTable table() throws Exception {
        return (FileStoreTable) catalog.getTable(Identifier.create(DATABASE, TABLE));
    }

    private TableWriteImpl<?> writeThreeCommittedVersions(StreamWriteBuilder builder, StreamTableWrite writer)
            throws Exception {
        TableWriteImpl<?> raw = (TableWriteImpl<?>) writer;
        try (StreamTableCommit committer = builder.newCommit()) {
            for (int version = 0; version < 3; version++) {
                raw.write(GenericRow.of(1, BinaryString.fromString("v" + version)));
                committer.commit(version, raw.prepareCommit(false, version));
            }
        }
        return raw;
    }

    private static void assertThreeActiveFilesInBucketZero(FileStoreTable table) throws Exception {
        assertEquals(3, activeFileCount(table), "显式 Compaction 前必须有三个真实 L0 文件");
    }

    private static int activeFileCount(FileStoreTable table) throws Exception {
        int count = 0;
        for (Split split : table.newReadBuilder().newScan().plan().splits()) {
            count += ((DataSplit) split).dataFiles().size();
        }
        return count;
    }

    // 原生机制反例：普通 executor 只观测实际错误，不使用连接器 typedexecutor。
    // Paimon cancel 不等待任务，而 IOManager.close 递归删除目录，二者错误排序会复现 FNF。
    // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/compact/CompactFutureManager.java#L34-L68
    @Test
    void rawPaimonCloseCanReturnBeforeExternalWorkerAndProduceFileNotFound() throws Exception {
        FileStoreTable fileStoreTable = table();
        CountDownLatch spillEntered = new CountDownLatch(1);
        CountDownLatch releaseSpill = new CountDownLatch(1);
        BlockingSpillIOManager ioManager =
                new BlockingSpillIOManager(ioTmpDir, spillEntered, releaseSpill);

        // Future 被取消后只能报告 CancellationException，记录真实任务的异常。
        AtomicReference<Throwable> workerOutcome = new AtomicReference<>();
        CountDownLatch workerFinished = new CountDownLatch(1);
        ExecutorService capturingExecutor =
                Executors.newSingleThreadExecutor(
                        runnable -> {
                            Thread thread = new Thread(runnable, "raw-compaction-worker");
                            thread.setDaemon(true);
                            return thread;
                        });
        ExecutorService recording = new ForwardingExecutor(
                capturingExecutor, t -> workerOutcome.compareAndSet(null, t), workerFinished);
        TableWriteImpl<?> tableWrite = null;
        boolean writerClosed = false;
        try {
            StreamWriteBuilder builder =
                    fileStoreTable.newStreamWriteBuilder().withCommitUser("raw-mechanism-user");
            tableWrite = (TableWriteImpl<?>) builder.newWrite().withIOManager(ioManager);
            tableWrite.withCompactExecutor(recording);
            writeThreeCommittedVersions(builder, tableWrite);
            assertThreeActiveFilesInBucketZero(fileStoreTable);

            tableWrite.compact(tableWrite.getPartition(keyRow()), tableWrite.getBucket(keyRow()), true);
            assertTrue(spillEntered.await(10L, TimeUnit.SECONDS), "spill worker never entered");
            assertRealSpillStack(ioManager);

            // Paimon CompactFutureManager.cancelCompaction 只取消 Future，IOManagerImpl.close
            // 直接删除目录；故意保留旧关闭顺序以复现生产事故，不能用取消状态代替退出证明。
            tableWrite.close();
            writerClosed = true;
            ioManager.close();
            for (File dir : spillingDirsOf(ioManager)) {
                assertFalse(dir.exists(), "IOManager close must have deleted " + dir);
            }

            releaseSpill.countDown();
            assertTrue(workerFinished.await(30L, TimeUnit.SECONDS),
                    "spill worker did not finish after release");
            Throwable workerFailure = workerOutcome.get();
            assertTrue(workerFailure != null, "spill worker must report the deleted directory");
            Throwable root = workerFailure;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            assertEquals(
                    java.io.FileNotFoundException.class,
                    root.getClass(),
                    "expected the incident's FNF at the root, got: " + root);
        } finally {
            // 断言失败也必须放行真实 worker，先证明退出再回收测试资源。
            releaseSpill.countDown();
            capturingExecutor.shutdown();
            assertTrue(capturingExecutor.awaitTermination(30L, TimeUnit.SECONDS),
                    "raw spill worker must terminate during teardown");
            try {
                if (tableWrite != null && !writerClosed) {
                    tableWrite.close();
                }
            } finally {
                if (ioManager.closeCount() == 0) {
                    ioManager.close();
                }
            }
        }
    }

    @Test
    void realNativePrepareCancellationMustUnwindWithoutInlineWriterCloseOrEarlySpillDelete() throws Exception {
        verifyRealNativeCancellation(3, v -> GenericRow.of(1, BinaryString.fromString("v" + v)));
    }

    @Test
    void realHashDynamicPrepareMustUnwindWithoutEarlySpillDeletion() throws Exception {
        catalog.dropTable(Identifier.create(DATABASE, TABLE), false);
        catalog.createTable(Identifier.create(DATABASE, TABLE),
                io.tapdata.connector.paimon.FutureInhouseDateFixture.schema("SYNC"), false);
        assertEquals(org.apache.paimon.table.BucketMode.HASH_DYNAMIC, table().bucketMode());
        // 保留生产 sort-spill-threshold=10/compaction-trigger=20/128mb 参数：
        // 初次 optimization-interval 会立即合并前两个 run（lastFullCompaction=null），
        // 因此写入 12 个版本，等待并提交初次结果后留下 11 个文件，再显式 full compact。
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/mergetree/compact/FullCompactTrigger.java#L64
        verifyRealNativeCancellation(12, io.tapdata.connector.paimon.FutureInhouseDateFixture::row);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {true, false})
    void businessPrepareCanWaitInNativeCompactionAndUnwindOnStop(boolean forceCompact)
            throws Exception {
        FileStoreTable storedTable = table();
        CountDownLatch noWait = new CountDownLatch(0);
        BlockingSpillIOManager seedIO = BlockingSpillIOManager.owned(ioTmpDir, noWait, noWait);
        try (Fixture seed = new Fixture(storedTable, "seed-business-snapshot", seedIO, noWait)) {
            for (int version = 0; version < 3; version++) {
                seed.context.write(GenericRow.of(1, BinaryString.fromString("v" + version)));
                seed.context.commit();
            }
        }
        assertThreeActiveFilesInBucketZero(storedTable);
        long businessSnapshot = storedTable.latestSnapshot().orElseThrow(AssertionError::new).id();
        // Paimon clamps stop-trigger to at least compaction-trigger. Restore three L0 files
        // from the seeded snapshot before enabling the lower threshold on the new writer.
        Map<String, String> options = new HashMap<>();
        if (forceCompact) {
            options.put("commit.force-compact", "true");
        } else {
            options.put("num-sorted-run.compaction-trigger", "2");
            options.put("num-sorted-run.stop-trigger", "2");
        }
        FileStoreTable table = storedTable.copy(options);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BlockingSpillIOManager io = BlockingSpillIOManager.owned(ioTmpDir, entered, release);
        try (Fixture fixture = new Fixture(table, "business-prepare-cancel", io, release)) {
            fixture.writer.compact(fixture.writer.getPartition(keyRow()), fixture.writer.getBucket(keyRow()), true);
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertRealSpillStack(io);
            fixture.context.write(GenericRow.of(1, BinaryString.fromString("unconfirmed")));
            Throwable failure = cancelWaitingPrepare(fixture, fixture.context::commit);
            PaimonTableWriteContext.StopPrepareCancelled stop =
                    assertInstanceOf(PaimonTableWriteContext.StopPrepareCancelled.class, failure);
            assertTrue(fixture.lifecycle.isStopCancellation(stop.getCause()));
            assertFalse(fixture.context.hasPendingCommit(), "压缩等待取消不能制造未确认提交");
            assertFalse(fixture.lifecycle.isTerminated());
            assertEquals(0, io.closeCount());
            for (File directory : spillingDirsOf(io)) {
                assertTrue(SpillTestSupport.ownerLockHeld(directory.getPath()));
            }

            release.countDown();
            fixture.context.close();
            assertEquals(businessSnapshot, table.latestSnapshot().orElseThrow(AssertionError::new).id());
            assertThreeActiveFilesInBucketZero(table);
        }
    }

    private void verifyRealNativeCancellation(int versions,
            java.util.function.IntFunction<GenericRow> rowFactory) throws Exception {
        FileStoreTable table = table();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        BlockingSpillIOManager io = BlockingSpillIOManager.owned(ioTmpDir, entered, release);
        try (Fixture fixture = new Fixture(table, "cancel-real-spill", io, release)) {
            for (int version = 0; version < versions; version++) {
                fixture.context.write(rowFactory.apply(version));
                fixture.context.commit();
                if (version == 1 && versions > 3) {
                    PaimonNativeWriteAccess.of(fixture.writer).syncAll();
                    fixture.context.commit();
                }
            }
            long snapshot = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            int filesBefore = versions > 3 ? versions - 1 : versions;
            assertEquals(filesBefore, activeFileCount(table));
            fixture.writer.compact(fixture.writer.getPartition(rowFactory.apply(0)), 0, true);
            assertTrue(entered.await(10, TimeUnit.SECONDS));
            assertRealSpillStack(io);
            cancelWaitingNativePrepare(fixture);
            fixture.startClose();
            assertTrue(fixture.closePhaseEntered.await(3, TimeUnit.SECONDS));
            assertFalse(fixture.lifecycle.isTerminated(), "Future 已取消，但真实 Spill 仍在 latch 内");
            assertFalse(((org.apache.paimon.operation.AbstractFileStoreWrite<?>) fixture.writer.getWrite()).writers().isEmpty(),
                    "不能把取消吞为空结果后内联关闭/移除 bucket writer");
            assertEquals(0, io.closeCount());
            for (File directory : spillingDirsOf(io)) {
                assertTrue(directory.exists());
                assertTrue(ownerMarker(directory).exists());
                // AC-11：Future 已取消但 spill 仍在运行，租约锁必须仍被持有，其他 JVM 回收不到。
                assertTrue(SpillTestSupport.ownerLockHeld(directory.getPath()));
                assertEquals(0, SpillTestSupport.reclaimInOtherJvm(directory.getPath()));
            }
            release.countDown();
            assertTrue(fixture.closeReturned.await(10, TimeUnit.SECONDS));
            assertNull(fixture.closeFailure.get());
            assertEquals(snapshot, table.latestSnapshot().orElseThrow(AssertionError::new).id());
            assertEquals(filesBefore, activeFileCount(table), "取消压缩不能创建新的快照文件");
        }
    }

    @Test
    void realBucketedAppendPrepareMustUnwindCancelledQueuedTaskWithoutInlineClose() throws Exception {
        catalog.dropTable(Identifier.create(DATABASE, TABLE), false);
        catalog.createTable(Identifier.create(DATABASE, TABLE), Schema.newBuilder()
                .column("id", DataTypes.INT()).column("value", DataTypes.STRING())
                .option("bucket", "1").option("bucket-key", "id").option("compaction.min.file-num", "100")
                .option("compaction.max.file-num", "100")
                .option("snapshot.expire.execution-mode", "SYNC").build(), false);
        FileStoreTable table = table();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        BlockingSpillIOManager io = BlockingSpillIOManager.owned(ioTmpDir, new CountDownLatch(0), new CountDownLatch(0));
        try (Fixture fixture = new Fixture(table, "cancel-append", io, release)) {
            for (int v = 0; v < 3; v++) {
                fixture.context.write(GenericRow.of(v, BinaryString.fromString("v" + v))); fixture.context.commit();
            }
            long snapshot = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            // 把真实 BucketedAppendCompactManager.FullCompactTask 留在队列中；同时保留一个
            // 已进入 Callable 且忽略中断的生产者，验证 prepare 不会因空结果内联 close。
            fixture.lifecycle.compactionExecutor().submit(PaimonCompactionExecutorTest.task(() -> {
                entered.countDown(); while (true) { try { release.await(); break; } catch (InterruptedException ignored) {} }
                return new org.apache.paimon.compact.CompactResult(Collections.emptyList(), Collections.emptyList());
            }));
            assertTrue(entered.await(3, TimeUnit.SECONDS));
            fixture.writer.compact(fixture.writer.getPartition(keyRow()), fixture.writer.getBucket(keyRow()), true);
            assertEquals(2, ((PaimonCompactionExecutor) fixture.lifecycle.compactionExecutor()).outstandingCount());
            cancelWaitingNativePrepare(fixture);
            fixture.startClose();
            assertTrue(fixture.closePhaseEntered.await(3, TimeUnit.SECONDS));
            assertEquals(1, ((PaimonCompactionExecutor) fixture.lifecycle.compactionExecutor()).outstandingCount());
            assertFalse(fixture.lifecycle.isTerminated()); assertEquals(0, io.closeCount());
            assertFalse(((org.apache.paimon.operation.AbstractFileStoreWrite<?>) fixture.writer.getWrite()).writers().isEmpty());
            release.countDown(); assertTrue(fixture.closeReturned.await(10, TimeUnit.SECONDS));
            assertNull(fixture.closeFailure.get());
            assertEquals(snapshot, table.latestSnapshot().orElseThrow(AssertionError::new).id());
        }
    }

    @Test
    void closeMustKeepActiveSpillUntilPhysicalCompactionExit() throws Exception {
        FileStoreTable table = table();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BlockingSpillIOManager io = BlockingSpillIOManager.owned(ioTmpDir, entered, release);
        try (Fixture fixture = new Fixture(table, "wait-spill", io, release)) {
            for (int version = 0; version < 3; version++) {
                fixture.context.write(GenericRow.of(1, BinaryString.fromString("v" + version)));
                fixture.context.commit();
            }
            assertThreeActiveFilesInBucketZero(table);
            long businessSnapshot = table.latestSnapshot().orElseThrow(AssertionError::new).id();
            fixture.writer.compact(fixture.writer.getPartition(keyRow()),
                    fixture.writer.getBucket(keyRow()), true);
            assertTrue(entered.await(10L, TimeUnit.SECONDS));
            assertRealSpillStack(io);
            fixture.startClose();
            assertTrue(fixture.closePhaseEntered.await(5L, TimeUnit.SECONDS));
            assertFalse(fixture.closeReturned.await(250L, TimeUnit.MILLISECONDS),
                    "真实 Spill latch 未放行，close 必须完整等待");
            assertFalse(fixture.context.cleanupComplete());
            assertEquals(0, io.closeCount());
            for (File directory : spillingDirsOf(io)) {
                assertTrue(directory.isDirectory());
                assertTrue(ownerMarker(directory).isFile());
                assertTrue(SpillTestSupport.ownerLockHeld(directory.getPath()), "等待实际终止期间锁必须被持有");
                assertEquals(0, SpillTestSupport.reclaimInOtherJvm(directory.getPath()));
            }

            release.countDown();
            assertTrue(fixture.closeReturned.await(30L, TimeUnit.SECONDS));
            joinAndAssertStopped(fixture.closer);
            assertNull(fixture.closeFailure.get());
            assertTrue(fixture.lifecycle.compactionExecutor().isTerminated());
            assertTrue(fixture.context.cleanupComplete());
            assertEquals(1, io.closeCount());

            assertEquals(businessSnapshot, table.latestSnapshot().orElseThrow(AssertionError::new).id());
            assertEquals(3, activeFileCount(table));
        }
    }

    private static void cancelWaitingNativePrepare(Fixture fixture) throws Exception {
        // Direct native contract probe. The connector itself always prepares with false.
        Throwable failure = cancelWaitingPrepare(fixture, () -> fixture.writer.prepareCommit(true, 100L));
        assertTrue(fixture.lifecycle.isStopCancellation(failure), String.valueOf(failure));
    }

    private static Throwable cancelWaitingPrepare(Fixture fixture,
            org.junit.jupiter.api.function.Executable action) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread prepare = new Thread(() -> {
            try { action.execute(); }
            catch (Throwable caught) { failure.set(caught); }
        }, "real-native-prepare-wait");
        prepare.setDaemon(true);
        prepare.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!fixture.context.hasAwaitingCompaction() && System.nanoTime() < deadline) {
                Thread.sleep(5L);
            }
            assertTrue(fixture.context.hasAwaitingCompaction(), "原生 prepare 必须实际进入压缩等待");
            assertTrue(fixture.context.cancelCompactionForStop());
            prepare.join(3_000L);
            assertFalse(prepare.isAlive(), "受控取消必须解开原生 Future 等待");
            return failure.get();
        } finally {
            if (prepare.isAlive()) {
                fixture.release.countDown();
                joinAndAssertStopped(prepare);
            }
        }
    }

    private static GenericRow keyRow() {
        return GenericRow.of(1, BinaryString.fromString("v"));
    }

    private static void assertRealSpillStack(BlockingSpillIOManager io) {
        String stack = io.firstSpillStack();
        assertNotNull(stack);
        assertTrue(stack.contains("org.apache.paimon.mergetree.MergeSorter.spill"), stack);
        assertTrue(stack.contains("org.apache.paimon.mergetree.compact.MergeTreeCompactTask"), stack);
    }

    private static File[] spillingDirsOf(BlockingSpillIOManager io) {
        return io.spillingDirectories();
    }

    private static File ownerMarker(File directory) {
        return SpillTestSupport.ownerLockFile(directory);
    }

    private static void joinAndAssertStopped(Thread thread) throws InterruptedException {
        if (thread != null) {
            thread.join(TimeUnit.SECONDS.toMillis(30L));
            assertFalse(thread.isAlive(), "放行真实 Spill 后关闭线程必须退出");
        }
    }

    private static final class Fixture implements AutoCloseable {
        final PaimonCompactionLifecycle lifecycle;
        final BlockingSpillIOManager io;
        final CountDownLatch release;
        final CountDownLatch closePhaseEntered = new CountDownLatch(1);
        final CountDownLatch closeReturned = new CountDownLatch(1);
        final AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        TableWriteImpl<?> writer;
        StreamTableCommit rawCommitter;
        PaimonTableWriteContext context;
        List<String> directories = Collections.emptyList();
        Thread closer;

        Fixture(FileStoreTable table, String user, BlockingSpillIOManager io, CountDownLatch release)
                throws Exception {
            this.lifecycle = PaimonCompactionLifecycle.forTable("default." + TABLE);
            this.io = io;
            this.release = release;
            try {
                StreamWriteBuilder builder = table.newStreamWriteBuilder().withCommitUser(user);
                writer = (TableWriteImpl<?>) builder.newWrite().withIOManager(io);
                // 直接提交真实 CompactTask，不在 typedexecutor 前包装成 lambda。
                writer.withCompactExecutor(lifecycle.compactionExecutor());
                rawCommitter = builder.newCommit();
                PaimonWriteSemanticContract contract =
                        PaimonWriteSemanticContractResolver.resolve("default." + TABLE, table);
                PaimonBucketWriterStrategy strategy = PaimonBucketWriterStrategyFactory.create(
                        new PaimonBucketWriterStrategyContext(
                                "default." + TABLE, table, writer, user, io, contract),
                        DefaultPaimonBucketWriterRuntimeFactory.INSTANCE);
                directories = SpillTestSupport.spillDirsOf(io.delegate());
                context = new PaimonTableWriteContext("default." + TABLE, TABLE, user, strategy,
                        new PaimonStreamTableCommitter(rawCommitter), io, directories, 0L,
                        PaimonTableWriteContext.CommitStateStore.NOOP, lifecycle,
                        PaimonNativeWriteAccess.of(writer));
            } catch (Exception failure) {
                try { close(); }
                catch (Exception cleanupFailure) { failure.addSuppressed(cleanupFailure); }
                throw failure;
            }
        }

        void startClose() {
            closer = new Thread(() -> {
                try {
                    closePhaseEntered.countDown();
                    context.close();
                } catch (Throwable failure) {
                    closeFailure.set(failure);
                } finally {
                    closeReturned.countDown();
                }
            }, "real-spill-complete-close");
            closer.setDaemon(true);
            closer.start();
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            try {
                joinAndAssertStopped(closer);
                if (context != null) { context.close(); }
            } finally {
                lifecycle.compactionExecutor().shutdown();
                assertTrue(lifecycle.compactionExecutor().awaitTermination(30L, TimeUnit.SECONDS));
                if (context == null) {
                    try {
                        if (writer != null) { writer.close(); }
                    } finally {
                        try {
                            if (rawCommitter != null) { rawCommitter.close(); }
                        } finally {
                            try { io.close(); }
                            finally { PaimonSpillDirCleaner.releaseAfterClose(directories, true); }
                        }
                    }
                }
            }
            if (context == null) { return; }
            assertTrue(context.cleanupComplete());
            assertEquals(1, io.closeCount(), "最终收尾只能关闭 IOManager 一次");
            for (File directory : spillingDirsOf(io)) {
                assertFalse(directory.exists());
                assertFalse(ownerMarker(directory).exists());
            }
        }
    }

    /** 仅用于原生反例，普通 executor 记录实际任务结果，不适配连接器任务类型。 */
    private static final class ForwardingExecutor extends AbstractExecutorService {
        private final ExecutorService delegate;
        private final java.util.function.Consumer<Throwable> outcomeSink;
        private final CountDownLatch taskFinished;

        ForwardingExecutor(ExecutorService delegate, java.util.function.Consumer<Throwable> outcomeSink,
                CountDownLatch taskFinished) {
            this.delegate = delegate;
            this.outcomeSink = outcomeSink;
            this.taskFinished = taskFinished;
        }

        @Override
        public <T> Future<T> submit(Callable<T> task) {
            return delegate.submit(() -> {
                try { return task.call(); }
                catch (Exception | Error failure) {
                    outcomeSink.accept(failure);
                    throw failure;
                } finally {
                    taskFinished.countDown();
                }
            });
        }

        @Override public void execute(Runnable command) { delegate.execute(command); }
        @Override public void shutdown() { delegate.shutdown(); }
        @Override public List<Runnable> shutdownNow() { return delegate.shutdownNow(); }
        @Override public boolean isShutdown() { return delegate.isShutdown(); }
        @Override public boolean isTerminated() { return delegate.isTerminated(); }
        @Override public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return delegate.awaitTermination(timeout, unit);
        }
    }
}

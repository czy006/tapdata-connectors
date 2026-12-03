package io.tapdata.connector.paimon.write;

import io.tapdata.connector.paimon.util.PaimonFailures;
import io.tapdata.connector.paimon.write.bucket.DefaultPaimonBucketWriterRuntimeFactory;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;

import io.tapdata.connector.paimon.schema.PaimonWriteSemanticContract;

import io.tapdata.connector.paimon.util.PaimonSpillDirCleaner;
import io.tapdata.connector.paimon.service.PaimonStopResources;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.CommitMessage;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Owns the connector transaction state for one physical Paimon table.
 *
 * <p>Bucket-specific routing and raw writer ownership belong exclusively to {@link
 * PaimonBucketWriterStrategy}; raw commit ownership belongs exclusively to {@link
 * PaimonTableCommitter}. This context only coordinates prepare, pending retry and task-state commit
 * identity. {@link #pendingCommits} is deliberately the in-process retry envelope for one table;
 * unlike Paimon's Flink sink it is not operator state and cannot restore CommitMessages after a
 * process crash. Paimon's Flink integration persists those committables as operator state; this
 * connector does not. Source: {@code paimon-flink/paimon-flink-common/src/main/java/org/apache/
 * paimon/flink/sink/RestoreCommittableStateManager.java}, lines 36-87. Baseline: {@code
 * apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e}.
 */
public final class PaimonTableWriteContext implements AutoCloseable {

    private final String tableKey;
    private final String tableName;
    private final String commitUser;
    private final PaimonBucketWriterStrategy writerStrategy;
    private final PaimonTableCommitter tableCommitter;
    private final CommitStateStore commitStateStore;
    private final IOManager ioManager;
    private final List<String> spillDirs;
    private final PaimonCompactionLifecycle compactionLifecycle;
    private final PaimonNativeWriteAccess nativeWriteAccess;
    private PaimonStopResources.Scope stopScope = PaimonStopResources.Scope.standalone("table-context");
    public void attachStopScope(PaimonStopResources.Scope scope) {
        this.stopScope = Objects.requireNonNull(scope);
        if (compactionLifecycle != null) { compactionLifecycle.attachStopController(scope.controller()); }
    }
    private boolean gracefulCloseFinished;
    private Throwable gracefulCloseFailure;
    private volatile boolean cleanupComplete;
    private volatile boolean tableOutputQuiescent;
    private io.tapdata.connector.paimon.fs.PaimonGuardedFileIO.Outputs outputs;

    void trackOutputs(io.tapdata.connector.paimon.fs.PaimonGuardedFileIO.Outputs outputs) {
        this.outputs = outputs;
        compactionLifecycle.trackOutputs(outputs);
    }

    public boolean tableOutputQuiescent() { return tableOutputQuiescent; }

    private <T> T trackOutput(java.util.concurrent.Callable<T> action) throws Exception {
        return outputs == null ? action.call() : outputs.track(action);
    }
    // Keep the exact identifier/message pair before the first commit I/O and across every
    // ambiguous retry. Paimon's filter is a latest-same-user identifier threshold (<= latest), not
    // an exact message lookup, so recovery must reuse the original user/id/messages. Safety
    // requires one owner and forbids any higher same-user identifier while this envelope is
    // pending; recovered task state may be ahead of a retained snapshot but never moves backwards.
    // The deployment contract explicitly excludes cross-JVM writers.
    // Source: paimon-core/src/main/java/org/apache/paimon/operation/
    // FileStoreCommitImpl.java#filterCommitted, lines 260-287; and paimon-core/src/main/java/
    // org/apache/paimon/table/sink/StreamWriteBuilder.java, lines 27-38.
    // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
    private final Map<Long, List<CommitMessage>> pendingCommits = new LinkedHashMap<>();

    private long nextCommitIdentifier;
    private volatile CloseState closeState = CloseState.ACTIVE;
    private volatile boolean failed;

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            Table paimonTable,
            String commitUser,
            String configuredTmpDirs)
            throws Exception {
        return PaimonTableWriteContextFactory.create(
                tableKey, tableName, paimonTable, commitUser, configuredTmpDirs);
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            CommitStateStore commitStateStore)
            throws Exception {
        return PaimonTableWriteContextFactory.create(
                tableKey,
                tableName,
                fileStoreTable,
                commitUser,
                configuredTmpDirs,
                nextCommitIdentifier,
                commitStateStore);
    }

    public static PaimonTableWriteContext create(
            String tableKey,
            String tableName,
            FileStoreTable fileStoreTable,
            String commitUser,
            String configuredTmpDirs,
            long nextCommitIdentifier,
            CommitStateStore commitStateStore,
            PaimonWriteSemanticContract writeSemanticContract)
            throws Exception {
        return PaimonTableWriteContextFactory.create(
                tableKey,
                tableName,
                fileStoreTable,
                commitUser,
                configuredTmpDirs,
                nextCommitIdentifier,
                commitStateStore,
                DefaultPaimonBucketWriterRuntimeFactory.INSTANCE,
                writeSemanticContract);
    }

    public PaimonTableWriteContext(
            String tableKey,
            String tableName,
            String commitUser,
            PaimonBucketWriterStrategy writerStrategy,
            PaimonTableCommitter tableCommitter,
            IOManager ioManager,
            List<String> spillDirs,
            long nextCommitIdentifier) {
        this(
                tableKey,
                tableName,
                commitUser,
                writerStrategy,
                tableCommitter,
                ioManager,
                spillDirs,
                nextCommitIdentifier,
                CommitStateStore.NOOP);
    }

    public PaimonTableWriteContext(
            String tableKey,
            String tableName,
            String commitUser,
            PaimonBucketWriterStrategy writerStrategy,
            PaimonTableCommitter tableCommitter,
            IOManager ioManager,
            List<String> spillDirs,
            long nextCommitIdentifier,
            CommitStateStore commitStateStore) {
        this(
                tableKey,
                tableName,
                commitUser,
                writerStrategy,
                tableCommitter,
                ioManager,
                spillDirs,
                nextCommitIdentifier,
                commitStateStore,
                // Direct construction implies no connector-managed async producers; the Factory
                // always passes its real lifecycle and verified native writer access.
                PaimonCompactionLifecycle.withoutCompactionExecutor());
    }

    public PaimonTableWriteContext(
            String tableKey,
            String tableName,
            String commitUser,
            PaimonBucketWriterStrategy writerStrategy,
            PaimonTableCommitter tableCommitter,
            IOManager ioManager,
            List<String> spillDirs,
            long nextCommitIdentifier,
            CommitStateStore commitStateStore,
            PaimonCompactionLifecycle compactionLifecycle) {
        this(tableKey, tableName, commitUser, writerStrategy, tableCommitter, ioManager, spillDirs,
                nextCommitIdentifier, commitStateStore, compactionLifecycle,
                PaimonNativeWriteAccess.withoutNativeWriters());
    }

    public PaimonTableWriteContext(
            String tableKey, String tableName, String commitUser,
            PaimonBucketWriterStrategy writerStrategy, PaimonTableCommitter tableCommitter,
            IOManager ioManager, List<String> spillDirs, long nextCommitIdentifier,
            CommitStateStore commitStateStore, PaimonCompactionLifecycle compactionLifecycle,
            PaimonNativeWriteAccess nativeWriteAccess) {
        this.tableKey = tableKey;
        this.tableName = tableName;
        this.commitUser = commitUser;
        this.writerStrategy = writerStrategy;
        this.tableCommitter = tableCommitter;
        this.ioManager = ioManager;
        this.spillDirs = spillDirs;
        this.nextCommitIdentifier = nextCommitIdentifier;
        this.commitStateStore = commitStateStore;
        this.compactionLifecycle = compactionLifecycle;
        this.nativeWriteAccess = Objects.requireNonNull(nativeWriteAccess, "nativeWriteAccess");
    }

    public String tableKey() {
        return tableKey;
    }

    public String tableName() {
        return tableName;
    }

    public String commitUser() {
        return commitUser;
    }

    public BucketMode bucketMode() {
        return writerStrategy.bucketMode();
    }

    public PaimonWriteSemanticContract writeSemanticContract() {
        return writerStrategy.writeSemanticContract();
    }

    public void validateRoutingRow(InternalRow row, String operation) {
        writerStrategy.validateRoutingRow(row, operation);
    }

    public synchronized boolean hasPendingCommit() {
        return !pendingCommits.isEmpty();
    }

    public synchronized long commit() throws Exception {
        ensureOpen();
        if (!pendingCommits.isEmpty()) {
            // A previous direct attempt has an unknown outcome. Never issue another direct commit
            // and never prepare new messages until Paimon confirms this exact pending envelope.
            return retryPendingCommit();
        }

        long identifier = nextCommitIdentifier;
        if (identifier == Long.MAX_VALUE) {
            failed = true;
            throw new IllegalStateException(
                    "Paimon commit identifier is exhausted for " + tableKey);
        }

        List<CommitMessage> messages;
        try {
            // All bucket strategies eventually use TableWriteImpl#prepareCommit; the dynamic hash
            // strategy first persists its bucket-assignment delta with the same identifier.
            // Source: paimon-core/src/main/java/org/apache/paimon/table/sink/
            // TableWriteImpl.java#prepareCommit, lines 259-263; and paimon-core/src/main/java/
            // org/apache/paimon/index/HashBucketAssigner.java#prepareCommit, lines 101-124.
            // Baseline: apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
            messages = Objects.requireNonNull(
                    stopScope.call("business prepare", () -> trackOutput(() -> writerStrategy.prepareCommit(identifier))),
                    "Paimon prepareCommit messages for " + tableKey);
            compactionLifecycle.auditControlFailure();
        } catch (Exception | Error e) {
            failed = true;
            if (compactionLifecycle.isTaskStopCancellation(e)) { throw new StopPrepareCancelled(e); }
            throw e;
        }
        try { return commitPrepared(identifier, messages); }
        catch (Error failure) { failed = true; throw failure; }
    }

    private long commitPrepared(long identifier, List<CommitMessage> messages) throws Exception {
        try {
            // Paimon 1.3.2 contract: direct commit is faster because it skips committed-identifier
            // filtering. It is safe here only for this newly prepared, strictly monotonic
            // identifier while the single owner has no older pending envelope.
            // Source: paimon-core/src/main/java/org/apache/paimon/table/sink/
            // StreamTableCommit.java#commit, lines 52-62. Baseline:
            // apache/paimon@5c59e6cb01ed0b29563371f56e14fcade4597a2e.
            stopScope.run("snapshot commit", () -> {
                // Publish the exact envelope after admission and before native I/O.
                pendingCommits.put(identifier, messages);
                tableCommitter.commit(identifier, messages);
            });
        } catch (RuntimeException directFailure) {
            if (pendingCommits.isEmpty()) {
                failed = true;
                throw directFailure;
            }
            try {
                return confirmPendingCommit();
            } catch (Exception recoveryFailure) {
                if (recoveryFailure != directFailure) {
                    PaimonFailures.append(recoveryFailure, directFailure);
                }
                throw recoveryFailure;
            }
        }
        return completeConfirmedPending(new LinkedHashMap<>(pendingCommits));
    }

    public synchronized long retryPendingCommit() throws Exception {
        ensureOpen();
        return confirmPendingCommit();
    }

    private long confirmPendingCommit() throws Exception {
        if (pendingCommits.isEmpty()) {
            return nextCommitIdentifier - 1L;
        }

        Map<Long, List<CommitMessage>> snapshot = new LinkedHashMap<>(pendingCommits);
        int committed = stopScope.call("snapshot filterAndCommit", () -> tableCommitter.filterAndCommit(snapshot));
        if (committed < 0 || committed > snapshot.size()) {
            failed = true;
            throw new IllegalStateException(
                    "Invalid filterAndCommit result "
                            + committed
                            + " for "
                            + snapshot.size()
                            + " pending commits");
        }
        return completeConfirmedPending(snapshot);
    }

    private long completeConfirmedPending(Map<Long, List<CommitMessage>> confirmed) throws Exception {
        long lastIdentifier =
                confirmed.keySet().stream().mapToLong(Long::longValue).max().orElse(-1L);
        if (lastIdentifier == Long.MAX_VALUE) {
            failed = true;
            throw new IllegalStateException(
                    "Paimon commit identifier is exhausted for " + tableKey);
        }
        // The native commit or filter has positively confirmed this exact envelope.
        // Record the proof in memory even if the task-state save is no longer admissible.
        long confirmedNext = Math.max(nextCommitIdentifier, lastIdentifier + 1L);
        pendingCommits.clear();
        nextCommitIdentifier = confirmedNext;
        try {
            stopScope.run("save commit identity", () -> commitStateStore.save(confirmedNext));
            stopScope.check("publish confirmed pending");
        } catch (Exception | Error failure) {
            failed = true;
            throw failure;
        }
        return lastIdentifier;
    }

    public static final class StopPrepareCancelled extends Exception {
        private StopPrepareCancelled(Throwable cause) { super("Paimon STOP cancelled business prepare", cause); }
    }

    public boolean hasAwaitingCompaction() {
        return compactionLifecycle != null && compactionLifecycle.hasAwaitingBusiness();
    }

    public boolean cancelCompactionForStop() {
        return compactionLifecycle != null && compactionLifecycle.cancelForStop();
    }

    public void cancelCompactionForTableClose() {
        if (compactionLifecycle != null) { compactionLifecycle.cancelForTableClose(); }
    }

    public boolean compactionCancellationRequested() {
        return compactionLifecycle != null && compactionLifecycle.cancellationRequested();
    }

    public boolean hasSubmittedCompaction() {
        return compactionLifecycle != null && compactionLifecycle.hasSubmittedCompaction();
    }

    public boolean compactionTerminated() {
        return compactionLifecycle != null && compactionLifecycle.isTerminated();
    }

    public void stopMaintenance() {
        if (tableCommitter instanceof PaimonStreamTableCommitter) {
            ((PaimonStreamTableCommitter) tableCommitter).stopMaintenance();
        }
    }

    public boolean maintenanceTerminated() {
        return !(tableCommitter instanceof PaimonStreamTableCommitter)
                || ((PaimonStreamTableCommitter) tableCommitter).maintenanceTerminated();
    }

    public void closeStoppedCommitter() throws Exception {
        if (tableCommitter instanceof PaimonStreamTableCommitter) {
            ((PaimonStreamTableCommitter) tableCommitter).closeAfterMaintenance();
        } else {
            tableCommitter.close();
        }
    }

    public synchronized void auditStoppedCompaction() throws Exception {
        if (!compactionTerminated()) {
            throw new IllegalStateException("Paimon Compaction has not terminated for " + tableKey);
        }
        throwIfPresent(auditTerminatedCompaction(null));
    }

    public synchronized void closeStoppedWriter() throws Exception {
        if (cleanupComplete) { return; }
        if (!compactionTerminated()) {
            throw new IllegalStateException("Paimon Compaction has not terminated for " + tableKey);
        }
        closeState = CloseState.CLOSING;
        try {
            stopScope.teardown(() -> {
                writerStrategy.close();
                closeSpill();
            });
            cleanupComplete = true;
            closeState = CloseState.CLOSED;
            tableOutputQuiescent = closeResidualOutputs();
            stopScope.completed();
        } catch (Exception | Error failure) {
            stopScope.retainCleanupFailure(failure);
            throw failure;
        }
    }

    public boolean cleanupComplete() { return cleanupComplete; }

    private static Throwable appendFailure(Throwable first, Throwable next) {
        return PaimonFailures.append(first, next);
    }

    private static void throwIfPresent(Throwable failure) throws Exception {
        if (failure instanceof Error) { throw (Error) failure; }
        if (failure != null) { throw (Exception) failure; }
    }

    public void write(InternalRow row) throws Exception {
        ensureWritable();
        try {
            // 原生 assigner 与 TableWriteImpl.write 各自准入，Context 不重复登记整行。
            // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/table/sink/TableWriteImpl.java#L163
            trackOutput(() -> { writerStrategy.write(row); return null; });
        } catch (Exception | Error e) {
            failed = true;
            throw e;
        }
    }

    /** 创建时缓存的 canonical Spill 路径；日志不得重新触发 IOManager 的懒初始化。 */
    public List<String> spillDirs() { return spillDirs; }

    /** DDL and standalone close run after the caller has drained users of this table. */
    @Override
    public synchronized void close() throws Exception {
        if (gracefulCloseFinished) {
            throwIfPresent(gracefulCloseFailure);
            return;
        }
        if (cleanupComplete) { return; }
        Throwable failure = null;
        closeState = CloseState.CLOSING;
        try {
            if (compactionLifecycle == null) {
                throw new IllegalStateException("Paimon spill barrier is missing for table " + tableKey);
            }
            cancelCompactionForTableClose();
            while (!compactionTerminated()) {
                stopScope.check("await compaction termination");
                compactionLifecycle.awaitTermination(java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50));
            }
            failure = auditTerminatedCompaction(stopScope);
            stopScope.run("close writer", writerStrategy::close);
            stopScope.run("close committer", tableCommitter::close);
            closeSpill();
            stopScope.check("publish table cleanup proof");
            cleanupComplete = true;
            tableOutputQuiescent = closeResidualOutputs();
            stopScope.completed();
        } catch (Exception | Error caught) {
            if (caught instanceof InterruptedException) { Thread.currentThread().interrupt(); }
            failure = appendFailure(failure, caught);
            if (!cleanupComplete) { stopScope.retain(failure); }
            else { stopScope.retainCleanupFailure(failure); }
        } finally {
            gracefulCloseFailure = failure;
            gracefulCloseFinished = true;
            closeState = CloseState.CLOSED;
        }
        throwIfPresent(failure);
    }

    private Throwable auditTerminatedCompaction(PaimonStopResources.Scope scope) {
        Throwable failure = null;
        for (Throwable caught : nativeWriteAccess.syncAll(scope)) {
            if (!compactionLifecycle.isStopCancellation(caught)) {
                failure = appendFailure(failure, caught);
            }
        }
        try { compactionLifecycle.auditControlFailure(); }
        catch (RuntimeException caught) { failure = appendFailure(failure, caught); }
        return failure;
    }

    private void closeSpill() throws Exception {
        if (ioManager == null) { return; }
        stopScope.run("close IOManager", ioManager::close);
        PaimonSpillDirCleaner.ReleaseResult release = stopScope.call("release spill owner",
                () -> PaimonSpillDirCleaner.releaseAfterClose(spillDirs, true));
        throwIfPresent(release.failure());
        if (!release.complete()) { throw new IllegalStateException("Spill owner release incomplete"); }
    }

    private boolean closeResidualOutputs() throws java.io.IOException {
        return outputs == null ? !hasSubmittedCompaction() : outputs.closeResidualStreams();
    }

    private void ensureOpen() {
        stopScope.check("table access");
        if (closeState != CloseState.ACTIVE) {
            throw new IllegalStateException(
                    "Paimon table write context is closing or closed: " + tableKey);
        }
        if (failed) {
            throw new IllegalStateException(
                    "Paimon table write context has failed and must be rebuilt: " + tableKey);
        }
    }

    private void ensureWritable() {
        ensureOpen();
        if (!pendingCommits.isEmpty()) {
            throw new IllegalStateException(
                    "Cannot write while a Paimon commit outcome is pending for table " + tableKey);
        }
    }

    private enum CloseState { ACTIVE, CLOSING, CLOSED }

    @FunctionalInterface
    public interface CommitStateStore {
        CommitStateStore NOOP = nextCommitIdentifier -> { };

        void save(long nextCommitIdentifier) throws Exception;
    }
}

package io.tapdata.connector.paimon.write;

import org.apache.paimon.compact.CompactTask;
import io.tapdata.connector.paimon.fs.PaimonGuardedFileIO;
import io.tapdata.connector.paimon.service.PaimonStopController;

import java.io.InterruptedIOException;
import java.net.SocketTimeoutException;
import java.nio.channels.ClosedByInterruptException;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/** Paimon 1.3.2 Compaction 的唯一执行器：任务结果由原生 Future 消费，控制失败保存首个证据。 */
public final class PaimonCompactionExecutor extends AbstractExecutorService {
    private static final ThreadGroup THREAD_GROUP = stableThreadGroup();
    private static final ThreadPoolExecutor INTERRUPTS = interruptPool();
    private final ThreadPoolExecutor delegate;
    private final AtomicInteger waiting = new AtomicInteger();
    private enum CancellationOrigin { TASK_STOP, TABLE_CLOSE }

    private volatile CancellationOrigin cancellationOrigin;
    private volatile boolean submittedCompaction;
    private PaimonGuardedFileIO.Outputs outputs;

    void trackOutputs(PaimonGuardedFileIO.Outputs outputs) {
        this.outputs = outputs;
    }
    private final Object controlLock = new Object();
    private Throwable controlFailure;
    private final Set<GuardedFuture<?>> outstanding = Collections.newSetFromMap(new IdentityHashMap<>());
    private volatile PaimonStopController stopController;
    void attachStopController(PaimonStopController controller) {
        synchronized (controlLock) {
            if (stopController != null && stopController != controller) { throw new IllegalStateException("Compaction controller cannot change"); }
            stopController = controller;
        }
    }

    public boolean hasAwaitingBusiness() { return waiting.get() != 0; }

    public boolean stopCancellationRequested() { return cancellationOrigin != null; }

    public boolean hasSubmittedCompaction() { return submittedCompaction; }

    public boolean cancelForStop() {
        return cancel(CancellationOrigin.TASK_STOP);
    }

    boolean cancelForTableClose() {
        return cancel(CancellationOrigin.TABLE_CLOSE);
    }

    boolean isTaskStopCancellation(Throwable failure) {
        return cancellationOrigin == CancellationOrigin.TASK_STOP && isStopCancellation(failure);
    }

    private boolean cancel(CancellationOrigin origin) {
        Thread running = null;
        boolean discarded;
        synchronized (controlLock) {
            if (cancellationOrigin != null) { return false; }
            cancellationOrigin = origin;
            discarded = !outstanding.isEmpty();
            for (GuardedFuture<?> future : outstanding) {
                Thread runner = future.cancelWithoutInterrupt(this);
                if (runner != null) { running = runner; }
            }
            for (Runnable queued : delegate.getQueue().toArray(new Runnable[0])) {
                if (delegate.remove(queued)) { outstanding.remove(queued); }
            }
            delegate.shutdown();
        }
        if (running != null) {
            // Thread.interrupt may invoke a NIO interrupt handler synchronously.
            Thread worker = running;
            INTERRUPTS.execute(worker::interrupt);
        }
        return discarded;
    }

    public boolean isStopCancellation(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        while (failure != null && seen.add(failure)) {
            if (failure.getSuppressed().length != 0) { return false; }
            if (failure instanceof StopCompactionCancelled) {
                return ((StopCompactionCancelled) failure).attempt == this;
            }
            if (failure instanceof StopSubmissionRejected) {
                return ((StopSubmissionRejected) failure).attempt == this;
            }
            if (!(failure instanceof ExecutionException) && failure.getClass() != RuntimeException.class) {
                return false;
            }
            failure = failure.getCause();
        }
        return false;
    }

    public int outstandingCount() { synchronized (controlLock) { return outstanding.size(); } }


    public PaimonCompactionExecutor(String tableKey) {
        ClassLoader contextLoader = Thread.currentThread().getContextClassLoader();
        delegate = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(), runnable -> {
                    Thread thread = new Thread(THREAD_GROUP, runnable,
                            "paimon-compaction-" + tableKey.replaceAll("[^A-Za-z0-9._-]", "_"));
                    thread.setContextClassLoader(contextLoader);
                    thread.setDaemon(true);
                    return thread;
                });
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
        // Paimon 1.3.2 的 MergeTree / bucketed append 均提交 CompactTask 子类。
        // 仅标记 callable 执行异常，不改变内核选取、调度或应用 Compaction 结果的行为。
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/compact/CompactTask.java#L34
        // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/append/BucketedAppendCompactManager.java#L115
        synchronized (controlLock) {
            if (cancellationOrigin != null) { throw new StopSubmissionRejected(this); }
            if (stopController != null) { stopController.checkAction("submit compaction task"); }
            if (!(task instanceof CompactTask)) {
                IllegalArgumentException failure = new IllegalArgumentException(
                        "Unverified Paimon Compaction task: " + (task == null ? "null" : task.getClass().getName()));
                recordControlFailure(failure);
                throw failure;
            }
            TaskState state = new TaskState();
            GuardedFuture<T> future = new GuardedFuture<>(() -> {
                try {
                    T result = outputs == null ? task.call() : outputs.track(task);
                    if (Thread.currentThread().isInterrupted() && state.cancelOwner == null) {
                        throw new InterruptedException("Paimon Compaction worker interrupted");
                    }
                    return result;
                } catch (Exception | Error failure) {
                    synchronized (controlLock) {
                        if (state.cancelOwner != null) {
                            // FutureTask would hide the callable's own exception after cancellation.
                            if (!onlyExpectedInterruption(failure)) { recordControlFailure(failure); }
                            throw failure;
                        }
                        if (controlCause(failure) != null || Thread.currentThread().isInterrupted()) {
                            recordControlFailure(failure);
                            throw failure;
                        }
                        // FutureTask will publish this exception after the callable returns. Stop
                        // may cancel in that gap, so preserve it if the stop wins the Future race.
                        state.nativeFailure = failure;
                        throw new NativeCompactionFailure(failure);
                    }
                }
            }, state);
            outstanding.add(future);
            try {
                delegate.execute(future);
                submittedCompaction = true;
            } catch (RejectedExecutionException failure) {
                outstanding.remove(future);
                recordControlFailure(failure);
                throw failure;
            }
            return future;
        }
    }

    public void audit() {
        synchronized (controlLock) {
            if (controlFailure != null) {
                throw new IllegalStateException("Paimon Compaction control failure", controlFailure);
            }
        }
    }

    private void recordControlFailure(Throwable failure) {
        synchronized (controlLock) {
            if (controlFailure == null) { controlFailure = failure; }
        }
    }

    public static boolean isNativeCompactionFailure(Throwable failure) {
        return failure instanceof ExecutionException
                && failure.getCause() instanceof NativeCompactionFailure
                && controlCause(failure) == null;
    }

    private static Throwable controlCause(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        ArrayDeque<Throwable> pending = new ArrayDeque<>();
        if (failure != null) { pending.add(failure); }
        while (!pending.isEmpty()) {
            Throwable cause = pending.removeFirst();
            if (!seen.add(cause)) { continue; }
            if (cause instanceof Error || cause instanceof InterruptedException
                    || cause instanceof InterruptedIOException || cause instanceof ClosedByInterruptException
                    || cause instanceof CancellationException || cause instanceof RejectedExecutionException) {
                return cause;
            }
            if (cause.getCause() != null) { pending.add(cause.getCause()); }
            Collections.addAll(pending, cause.getSuppressed());
        }
        return null;
    }

    private static boolean onlyExpectedInterruption(Throwable failure) {
        Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        ArrayDeque<Throwable> pending = new ArrayDeque<>(); pending.add(failure);
        boolean interrupted = false;
        while (!pending.isEmpty()) {
            Throwable next = pending.removeFirst();
            if (!seen.add(next)) { continue; }
            if (next instanceof Error || next instanceof SocketTimeoutException) { return false; }
            boolean interrupt = next instanceof InterruptedException
                    || next instanceof InterruptedIOException || next instanceof ClosedByInterruptException;
            if (!interrupt && (!(next instanceof RuntimeException) || next.getCause() == null)) {
                return false;
            }
            interrupted |= interrupt;
            if (next.getCause() != null) { pending.add(next.getCause()); }
            Collections.addAll(pending, next.getSuppressed());
        }
        return interrupted;
    }

    private static final class TaskState {
        volatile Object cancelOwner;
        volatile Thread runner;
        Throwable nativeFailure; // guarded by controlLock
    }

    private final class GuardedFuture<T> extends FutureTask<T> {
        private final TaskState state;
        private GuardedFuture(Callable<T> callable, TaskState state) { super(callable); this.state = state; }
        @Override public void run() {
            state.runner = Thread.currentThread();
            try { super.run(); }
            finally {
                synchronized (state) { state.runner = null; }
                synchronized (controlLock) { outstanding.remove(this); }
            }
        }
        private Thread cancelWithoutInterrupt(Object owner) {
            if (isDone()) { return null; }
            Thread runner = state.runner;
            if (runner != null && runner.isInterrupted()) {
                recordControlFailure(new InterruptedException("Worker was interrupted before controlled cancellation"));
            }
            state.cancelOwner = owner;
            if (super.cancel(false)) {
                if (state.nativeFailure != null) { recordControlFailure(state.nativeFailure); }
                return runner;
            }
            state.cancelOwner = null;
            return null;
        }

        @Override public boolean cancel(boolean mayInterruptIfRunning) {
            synchronized (controlLock) {
                if (!super.cancel(false)) { return false; }
                recordControlFailure(new CancellationException("Paimon Compaction cancelled externally"));
            }
            if (mayInterruptIfRunning) {
                // Keep the worker on this task until the signal is sent. Never wait for a
                // channel interrupt handler while holding the executor's cancellation gate.
                synchronized (state) {
                    if (state.runner != null) { state.runner.interrupt(); }
                }
            }
            return true;
        }
        private ExecutionException cancelled(CancellationException original) {
            synchronized (controlLock) {
                // Paimon 1.3.2 只吞 CancellationException；空结果可能触发 prepare 内联 writer.close。
                // 此 Future 仅供已验证 CompactTask 使用，刻意转换通用 Future.get 的取消异常。
                // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/compact/CompactFutureManager.java#L47
                // https://github.com/apache/paimon/blob/c05f7d1f1b1e5d37e64edab0f2978124d90b64f7/paimon-core/src/main/java/org/apache/paimon/operation/AbstractFileStoreWrite.java#L238
                return new ExecutionException(state.cancelOwner == null
                        ? new IllegalStateException("Uncontrolled native cancellation", original)
                        : new StopCompactionCancelled(state.cancelOwner));
            }
        }
        @Override public T get() throws InterruptedException, ExecutionException {
            boolean waits = !isDone();
            if (waits) { waiting.incrementAndGet(); }
            try { return super.get(); }
            catch (CancellationException failure) { throw cancelled(failure); }
            catch (InterruptedException failure) { recordControlFailure(failure); throw failure; }
            finally { if (waits) { waiting.decrementAndGet(); } }
        }
        @Override public T get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            boolean waits = !isDone();
            if (waits) { waiting.incrementAndGet(); }
            try { return super.get(timeout, unit); }
            catch (CancellationException failure) { throw cancelled(failure); }
            catch (InterruptedException failure) { recordControlFailure(failure); throw failure; }
            finally { if (waits) { waiting.decrementAndGet(); } }
        }
    }

    private static final class StopCompactionCancelled extends Exception {
        final Object attempt;
        StopCompactionCancelled(Object attempt) { super("STOP cancelled Compaction"); this.attempt = attempt; }
    }
    private static final class StopSubmissionRejected extends RejectedExecutionException {
        final Object attempt;
        StopSubmissionRejected(Object attempt) { super("STOP sealed Compaction"); this.attempt = attempt; }
    }

    private static final class NativeCompactionFailure extends Exception {
        private NativeCompactionFailure(Throwable cause) { super("Native Paimon Compaction failed", cause); }
    }

    @Override
    public void execute(Runnable command) {
        IllegalArgumentException failure = new IllegalArgumentException("Only verified CompactTask submission is supported");
        recordControlFailure(failure);
        throw failure;
    }

    @Override
    public void shutdown() { delegate.shutdown(); }

    @Override
    public List<Runnable> shutdownNow() {
        // 公共强制终止入口没有 STOP token，保存硬失败；仅 cancelForStop 能受控取消任务。
        recordControlFailure(new IllegalStateException("Compaction requires graceful shutdown"));
        shutdown();
        return Collections.emptyList();
    }

    @Override
    public boolean isShutdown() { return delegate.isShutdown(); }
    @Override
    public boolean isTerminated() { return delegate.isTerminated(); }
    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return delegate.awaitTermination(timeout, unit);
    }

    private static ThreadPoolExecutor interruptPool() {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(4, 4, 60, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), runnable -> {
                    Thread thread = new Thread(THREAD_GROUP, runnable, "paimon-compaction-interrupt");
                    thread.setDaemon(true);
                    thread.setContextClassLoader(PaimonCompactionExecutor.class.getClassLoader());
                    return thread;
                });
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    private static ThreadGroup stableThreadGroup() {
        ThreadGroup root = Thread.currentThread().getThreadGroup();
        while (root.getParent() != null) { root = root.getParent(); }
        return new ThreadGroup(root, "paimon-compaction-workers");
    }
}

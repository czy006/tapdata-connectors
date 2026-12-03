package io.tapdata.connector.paimon.service;

import io.tapdata.connector.paimon.util.PaimonFailures;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/** 单次停止的短控制门禁。锁内不调用 Paimon、Lifecycle、executor 或日志后端。 */
public final class PaimonStopController {
    private final Object gate = new Object();
    private final LongSupplier nanoClock;
    private final String owner;
    private final long totalNanos;
    private final Map<Long, String> actions = new LinkedHashMap<>();
    private long actionSequence;
    private volatile boolean started;
    private volatile boolean frozen;
    private volatile boolean finished;
    private Throwable failure;
    private StopTimeoutException timeout;
    volatile boolean workerInterrupted;
    private volatile Object resourceRoot;
    public void attachResourceRoot(Object root) { resourceRoot = Objects.requireNonNull(root); }
    volatile long startedNanos;
    final AtomicLong lastProgressLog = new AtomicLong();
    volatile Progress progress;
    final CountDownLatch completed = new CountDownLatch(1);
    volatile Thread worker;
    final java.util.concurrent.atomic.AtomicInteger discardedTables = new java.util.concurrent.atomic.AtomicInteger();
    volatile boolean startLogged;
    volatile boolean businessDrained;
    final java.util.concurrent.atomic.AtomicBoolean terminalLogged = new java.util.concurrent.atomic.AtomicBoolean();
    private volatile Terminal terminal;
    public Terminal terminal() { return terminal; }

    final AtomicBoolean compactionCancellationRequested = new AtomicBoolean();
    volatile boolean compactionTerminated;
    volatile boolean detached;
    volatile java.util.Set<String> replayRequiredTables = java.util.Collections.emptySet();
    volatile java.util.Set<String> pendingChangelogTables = java.util.Collections.emptySet();

    public PaimonStopController(String owner, long totalSeconds) {
        this(owner, totalSeconds, System::nanoTime);
    }

    PaimonStopController(String owner, long totalSeconds, LongSupplier nanoClock) {
        this.owner = Objects.requireNonNull(owner);
        this.totalNanos = seconds(totalSeconds);
        this.nanoClock = Objects.requireNonNull(nanoClock);
        this.progress = new Progress("<service>", "DRAIN", nanoClock.getAsLong());
    }

    private static long seconds(long value) {
        if (value <= 0 || value > Long.MAX_VALUE / 4 / 1_000_000_000L) {
            throw new IllegalArgumentException("STOP seconds must be positive and safely convertible to nanos");
        }
        return value * 1_000_000_000L;
    }

    public void start() {
        synchronized (gate) {
            if (started) { return; }
            startedNanos = nanoClock.getAsLong();
            lastProgressLog.set(startedNanos);
            progress = new Progress("<service>", "DRAIN", startedNanos);
            started = true;
        }
    }

    public long now() { return nanoClock.getAsLong(); }
    public boolean isStarted() { return started; }
    public boolean isRetained() { return frozen; }
    public boolean isFinished() { return finished; }
    public String owner() { return owner; }

    public long remainingNanos() {
        return started ? Math.max(0, totalNanos - (now() - startedNanos)) : totalNanos;
    }

    public boolean expired() {
        synchronized (gate) {
            return expiredLocked();
        }
    }

    private boolean expiredLocked() {
        return started && remainingNanos() == 0;
    }

    /** 仅短准入，已取得许可的外部调用可迟到返回；后续动作必须重新准入。 */
    public void checkAction(String action) {
        // RUNNING 的纯状态检查不登记动作；实际外部调用仍由 call/run 在锁内重新准入。
        if (!started && !frozen && !finished) { return; }
        synchronized (gate) { checkLocked(action); }
    }

    private void checkLocked(String action) {
        if (!frozen && !finished && expiredLocked()) { throw timeoutFailure(); }
        if (frozen || finished) {
            throw new FrozenException("Paimon STOP rejects " + action + " owner=" + owner, failure);
        }
    }

    public <T> T call(String action, CheckedSupplier<T> body) throws Exception {
        long id;
        synchronized (gate) {
            checkLocked(action);
            id = ++actionSequence;
            actions.put(id, action);
        }
        try { return body.get(); }
        finally { synchronized (gate) { actions.remove(id); } }
    }

    public void run(String action, CheckedRunnable body) throws Exception {
        call(action, () -> { body.run(); return null; });
    }

    /** 调用者已持有自己的状态锁；这里只运行不取其他锁、不做 IO 的内存发布。 */
    public <T> T publish(String action, java.util.function.Supplier<T> mutation) {
        synchronized (gate) { checkLocked(action); return mutation.get(); }
    }

    public boolean hasInFlightActions() {
        synchronized (gate) { return !actions.isEmpty(); }
    }

    public String inFlightActions() {
        synchronized (gate) { return actions.values().toString(); }
    }

    public void recordFailure(Throwable next) {
        synchronized (gate) {
            if (!finished && next != null) {
                failure = PaimonFailures.append(failure, next);
            }
        }
    }

    public Throwable failure() { synchronized (gate) { return failure; } }

    public StopTimeoutException timeoutFailure() {
        synchronized (gate) {
            if (timeout == null) {
                Progress p = progress;
                timeout = new StopTimeoutException("Paimon STOP timeout; phase=" + p.phase + " table=" + p.tableKey
                        + " owner=" + owner + " elapsedMs=" + TimeUnit.NANOSECONDS.toMillis(now() - startedNanos)
                        + " totalBudgetMs=" + TimeUnit.NANOSECONDS.toMillis(totalNanos)
                        + "; unproven resources remain fenced");
            }
            return timeout;
        }
    }

    public void retain(Throwable cause, Object resourceRoot) {
        synchronized (gate) {
            if (finished) { return; }
            if (!started) { start(); }
            frozen = true;
            if (failure == null) { failure = Objects.requireNonNull(cause); }
            else if (cause instanceof StopTimeoutException) { failure = PaimonFailures.append(failure, cause); }
            PaimonStopResources.retain(this, this.resourceRoot == null ? resourceRoot : this.resourceRoot);
            terminal = new Terminal(progress, failure, true, now() - startedNanos, discardedTables.get(),
                    actions.values().toString(), diagnosticsLocked(), timeout != null);
            finished = true;
        }
        completed.countDown();
    }

    public void complete(Throwable cause) {
        synchronized (gate) {
            if (finished || frozen) { return; }
            if (failure == null) { failure = cause; }
            terminal = new Terminal(progress, failure, false, now() - startedNanos, discardedTables.get(), actions.values().toString(), diagnosticsLocked(), timeout != null);
            finished = true;
        }
        completed.countDown();
    }

    /** 终态字段一次发布；迟到 worker 不能把 FAILED_RETAINED 改写为正常退出。 */
    public static final class Terminal {
        public final String table, phase, inFlight, diagnostics;
        public final boolean timedOut;
        public final Throwable failure;
        public final boolean retained;
        public final long elapsedNanos;
        public final int discardedTables;
        private Terminal(Progress progress, Throwable failure, boolean retained, long elapsedNanos,
                int discardedTables, String inFlight, String diagnostics, boolean timedOut) {
            this.table = progress.tableKey; this.phase = progress.phase; this.failure = failure;
            this.retained = retained; this.elapsedNanos = elapsedNanos;
            this.discardedTables = discardedTables; this.inFlight = inFlight;
            this.diagnostics = diagnostics; this.timedOut = timedOut;
        }
    }

    public String diagnostics() {
        synchronized (gate) { return diagnosticsLocked(); }
    }

    private String diagnosticsLocked() {
        boolean cancellationRequested = compactionCancellationRequested.get();
        return " remainingMs=" + TimeUnit.NANOSECONDS.toMillis(remainingNanos())
                + " cancelRequested=" + cancellationRequested
                + " executorTerminated=" + (cancellationRequested ? String.valueOf(compactionTerminated) : "unknown")
                + " replayRequiredTables=" + replayRequiredTables
                + " pendingChangelogTables=" + pendingChangelogTables
                + " inFlightAction=" + actions.values();
    }

    static final class Progress {
        final String tableKey; final String phase; final long startedNanos;
        Progress(String tableKey, String phase, long startedNanos) {
            this.tableKey = tableKey; this.phase = phase; this.startedNanos = startedNanos;
        }
    }
    public static class FrozenException extends IllegalStateException {
        FrozenException(String message, Throwable cause) { super(message, cause); }
    }
    public static final class StopTimeoutException extends FrozenException {
        StopTimeoutException(String message) { super(message, null); }
    }
    @FunctionalInterface public interface CheckedSupplier<T> { T get() throws Exception; }
    @FunctionalInterface public interface CheckedRunnable { void run() throws Exception; }
}

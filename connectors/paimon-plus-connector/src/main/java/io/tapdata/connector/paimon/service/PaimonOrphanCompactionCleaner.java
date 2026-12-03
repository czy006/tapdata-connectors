package io.tapdata.connector.paimon.service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Observes stalled stops without spending a close slot waiting for a still-running dependency. */
final class PaimonOrphanCompactionCleaner {
    private static final Set<BooleanSupplier> WORK = ConcurrentHashMap.newKeySet();
    private static final ThreadPoolExecutor OBSERVATION = new ThreadPoolExecutor(1, 1, 60,
            TimeUnit.SECONDS, new LinkedBlockingQueue<>(), task -> worker("observer", task));
    private static final ThreadPoolExecutor COMMITTERS = closePool("committer");
    private static final ThreadPoolExecutor LOCAL = closePool("local");
    private static final ThreadPoolExecutor DRAIN = closePool("drain");
    private static final ThreadPoolExecutor DDL = closePool("ddl");
    private static final Object OBSERVER_LOCK = new Object();
    private static boolean observing;

    static { OBSERVATION.allowCoreThreadTimeOut(true); }

    private PaimonOrphanCompactionCleaner() {}

    static void watch(BooleanSupplier progress) {
        WORK.add(progress);
        synchronized (OBSERVER_LOCK) {
            if (observing) { return; }
            observing = true;
            OBSERVATION.execute(PaimonOrphanCompactionCleaner::observe);
        }
    }

    static boolean closeCommitter(Runnable action) {
        return submit(COMMITTERS, action);
    }

    static boolean closeLocal(Runnable action) {
        return submit(LOCAL, action);
    }

    static boolean drain(Runnable action) { return submit(DRAIN, action); }

    static boolean runDdl(Runnable action) { return submit(DDL, action); }

    private static void observe() {
        for (;;) {
            for (BooleanSupplier operation : WORK) {
                if (operation.getAsBoolean()) { WORK.remove(operation); }
            }
            synchronized (OBSERVER_LOCK) {
                if (WORK.isEmpty()) {
                    observing = false;
                    return;
                }
            }
            java.util.concurrent.locks.LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(25));
        }
    }

    private static boolean submit(ThreadPoolExecutor pool, Runnable action) {
        try {
            pool.execute(action);
            return true;
        } catch (RejectedExecutionException full) {
            return false;
        }
    }

    private static ThreadPoolExecutor closePool(String name) {
        ThreadPoolExecutor pool = new ThreadPoolExecutor(4, 4, 60, TimeUnit.SECONDS,
                new SynchronousQueue<>(), task -> worker(name, task));
        pool.allowCoreThreadTimeOut(true);
        return pool;
    }

    private static Thread worker(String name, Runnable action) {
        Thread thread = new io.tapdata.connector.paimon.util.PaimonBackgroundThreads(
                "paimon-stop-" + name).newThread(action);
        thread.setContextClassLoader(PaimonOrphanCompactionCleaner.class.getClassLoader());
        return thread;
    }
}

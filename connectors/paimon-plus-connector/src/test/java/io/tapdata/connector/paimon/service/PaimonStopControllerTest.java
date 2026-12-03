package io.tapdata.connector.paimon.service;

import org.junit.jupiter.api.Test;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

class PaimonStopControllerTest {
    @Test void workerDeadlineMustReportSameTimeoutWithBudgetsAndDeduplicateObservations() {
        AtomicLong now = new AtomicLong();
        PaimonStopController stop = new PaimonStopController("deadline", 1, now::get);
        stop.start(); now.set(TimeUnit.SECONDS.toNanos(1));
        PaimonStopController.StopTimeoutException timeout = assertThrows(
                PaimonStopController.StopTimeoutException.class, () -> stop.checkAction("worker poll"));
        stop.recordFailure(timeout); stop.recordFailure(timeout);
        stop.retain(stop.timeoutFailure(), new Object());
        assertSame(timeout, stop.failure()); assertEquals(0, timeout.getSuppressed().length);
        assertTrue(timeout.getMessage().contains("totalBudgetMs=1000"));
        assertTrue(stop.terminal().timedOut);
        assertTrue(stop.terminal().diagnostics.contains("remainingMs=0"));
    }

    @Test void repeatedSecondaryFailureMustBeSuppressedOnceAndPreserveBusinessCause() {
        PaimonStopController stop = new PaimonStopController("failure", 1);
        Exception business = new Exception("business"), cleanup = new Exception("cleanup");
        stop.recordFailure(business); stop.recordFailure(cleanup); stop.recordFailure(cleanup);
        assertSame(business, stop.failure());
        assertArrayEquals(new Throwable[] {cleanup}, business.getSuppressed());
    }

    @Test void diagnosticsDistinguishCancellationFromPhysicalTermination() {
        PaimonStopController stop = new PaimonStopController("observed", 60);
        stop.start();
        assertTrue(stop.diagnostics().contains("cancelRequested=false"));
        assertTrue(stop.diagnostics().contains("executorTerminated=unknown"));
        stop.compactionCancellationRequested.set(true);
        assertTrue(stop.diagnostics().contains("cancelRequested=true"));
        assertTrue(stop.diagnostics().contains("executorTerminated=false"));
        stop.compactionTerminated = true;
        assertTrue(stop.diagnostics().contains("executorTerminated=true"));
    }

    @Test void totalBudgetIsNotResetAndRetainedOutcomeCannotBecomeSuccess() {
        AtomicLong now = new AtomicLong();
        PaimonStopController stop = new PaimonStopController("owner", 180, now::get);
        stop.start();
        now.set(TimeUnit.SECONDS.toNanos(100));
        stop.start();
        assertEquals(80, TimeUnit.NANOSECONDS.toSeconds(stop.remainingNanos()));
        now.set(TimeUnit.SECONDS.toNanos(180));
        Object resources = new Object();
        stop.retain(stop.timeoutFailure(), resources);
        Throwable terminal = stop.failure();
        stop.complete(null);
        assertSame(terminal, stop.failure());
        assertTrue(stop.isFinished());
        assertTrue(stop.isRetained());
        assertThrows(PaimonStopController.FrozenException.class, () -> stop.checkAction("late commit"));
        assertSame(resources, PaimonStopResources.retainedRoot(stop));
    }

    @Test void frozenStatePublicationMustBeRejectedAfterWaitingForApplicationLock() throws Exception {
        AtomicLong now = new AtomicLong();
        PaimonStopController stop = new PaimonStopController("publish", 1, now::get);
        Object stateLock = new Object();
        java.util.concurrent.CountDownLatch entered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger published = new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<Throwable> error = new java.util.concurrent.atomic.AtomicReference<>();
        Thread worker;
        synchronized (stateLock) {
            worker = new Thread(() -> { entered.countDown(); synchronized (stateLock) {
                try { stop.publish("publish pending", published::incrementAndGet); } catch (Throwable e) { error.set(e); }
            } });
            worker.start(); assertTrue(entered.await(3, TimeUnit.SECONDS));
            stop.start(); now.set(TimeUnit.SECONDS.toNanos(1));
            stop.retain(stop.timeoutFailure(), stateLock);
            assertTrue(stop.isFinished(), "终态不能等待应用持有的长锁");
        }
        worker.join(3000); assertEquals(0, published.get());
        assertInstanceOf(PaimonStopController.FrozenException.class, error.get());
    }

    @Test void retainedRootMustKeepLateBoundScopeAliveAcrossGcAndRepeatedCompletion() throws Exception {
        AtomicLong now = new AtomicLong();
        PaimonStopController stop = new PaimonStopController("gc", 1, now::get);
        PaimonStopResources ledger = new PaimonStopResources(); stop.attachResourceRoot(ledger);
        PaimonStopResources.Scope scope = ledger.scope("IOManager allocation", stop);
        PaimonStopResources.Slot slot = scope.reserve("raw IOManager");
        stop.start(); now.set(TimeUnit.SECONDS.toNanos(1)); stop.retain(stop.timeoutFailure(), ledger);
        Object resource = new byte[1024 * 1024];
        java.lang.ref.WeakReference<Object> reference = new java.lang.ref.WeakReference<>(resource);
        slot.bind(resource); resource = null; slot = null; scope = null; ledger = null;
        PaimonStopController.Terminal terminal = stop.terminal();
        for (int i = 0; i < 3; i++) { System.gc(); Thread.sleep(10); }
        assertNotNull(reference.get()); assertNotNull(PaimonStopResources.retainedRoot(stop));
        stop.complete(null); stop.retain(new Exception("late"), new Object());
        assertSame(terminal, stop.terminal());
    }

}

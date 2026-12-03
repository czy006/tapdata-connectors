package io.tapdata.connector.paimon.service;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/** Holds allocated resources until close is proven, including handles bound after a timeout. */
public final class PaimonStopResources {
    private static final Map<PaimonStopController, Object> RETAINED = new ConcurrentHashMap<>();
    private static final Map<Scope, Throwable> FAILED_CLEANUP = new ConcurrentHashMap<>();
    private final Map<Slot, Object> allocated = new IdentityHashMap<>();
    private static final Object CONSTRUCTING = new Object();

    static void retain(PaimonStopController controller, Object root) { RETAINED.putIfAbsent(controller, root); }
    static void releaseRetained(PaimonStopController controller) { RETAINED.remove(controller); }
    static Object retainedRoot(PaimonStopController controller) { return RETAINED.get(controller); }
    public static int retainedCount() { return RETAINED.size(); }

    public synchronized Slot reserve(String name) {
        Slot slot = new Slot(this, name);
        allocated.put(slot, CONSTRUCTING);
        return slot;
    }
    public synchronized boolean isEmpty() { return allocated.isEmpty(); }
    public synchronized int size() { return allocated.size(); }

    public Scope scope(String name, PaimonStopController controller) {
        Slot slot = reserve(name);
        return slot.bind(new Scope(slot, controller));
    }

    /** 一个构造/读取生命周期的强引用集合；成功关闭后才从 Service ledger 脱离。 */
    public static final class Scope {
        private final Slot registration;
        private final PaimonStopController controller;
        private final PaimonStopResources handles = new PaimonStopResources();
        private volatile boolean completed;
        public boolean hasResources() { return !completed && !handles.isEmpty(); }
        private Scope(Slot registration, PaimonStopController controller) {
            this.registration = registration;
            this.controller = controller;
        }
        public static Scope standalone(String name) {
            return new PaimonStopResources().scope(name,
                    new PaimonStopController(name, 60));
        }
        public PaimonStopController controller() { return controller; }
        public Slot reserve(String name) { return handles.reserve(name); }
        public <T> T create(String name, PaimonStopController.CheckedSupplier<T> factory) throws Exception {
            T result = allocateForRollback(name, factory);
            controller.checkAction("publish " + name);
            return result;
        }

        /** The caller owns rollback of the returned handle and must check before publishing it. */
        public <T> T allocateForRollback(String name, PaimonStopController.CheckedSupplier<T> factory) throws Exception {
            Slot slot = reserve(name);
            boolean bound = false;
            try {
                T result = controller.call(name, factory);
                slot.bind(result);
                bound = true;
                return result;
            } finally {
                if (!bound) { slot.released(); }
            }
        }

        public boolean hasRetainedFailure() { return FAILED_CLEANUP.containsKey(this); }

        public <T> T call(String name, PaimonStopController.CheckedSupplier<T> action) throws Exception {
            return closing.get() == null ? controller.call(name, action) : action.get();
        }
        public void run(String name, PaimonStopController.CheckedRunnable action) throws Exception {
            if (closing.get() == null) { controller.run(name, action); }
            else { action.run(); }
        }
        public void check(String name) { if (closing.get() == null) { controller.checkAction(name); } }
        public void retainCleanupFailure(Throwable failure) {
            FAILED_CLEANUP.putIfAbsent(this, failure);
        }

        private final ThreadLocal<Boolean> closing = new ThreadLocal<>();

        /** A resource owner calls this only after it has sealed ingress and observed its users exit. */
        public void teardown(PaimonStopController.CheckedRunnable action) throws Exception {
            closing.set(Boolean.TRUE);
            try { action.run(); }
            finally { closing.remove(); }
        }

        /** 整个 scope 的资源全部取得实际关闭证明后使用，不能在失败 finally 中调用。 */
        public void completed() {
            completed = true;
            registration.released();
            FAILED_CLEANUP.remove(this);
        }

        public void retain(Throwable failure) {
            retainCleanupFailure(failure);
            controller.retain(failure, this);
        }
    }

    public static final class Slot {
        private final PaimonStopResources owner;
        private final String name;
        private boolean released;
        private Slot(PaimonStopResources owner, String name) { this.owner = owner; this.name = name; }
        public <T> T bind(T value) {
            synchronized (owner) {
                if (released || value == null || owner.allocated.get(this) != CONSTRUCTING) {
                    throw new IllegalStateException("Invalid resource binding: " + name);
                }
                owner.allocated.put(this, value);
            }
            return value;
        }
        /** 仅在分配未发生，或资源实际关闭之后调用；不能放在无条件 finally 中。 */
        public void released() {
            synchronized (owner) {
                released = true;
                owner.allocated.remove(this);
            }
        }
    }
}

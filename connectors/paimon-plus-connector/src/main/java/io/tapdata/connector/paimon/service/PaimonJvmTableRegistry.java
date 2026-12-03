package io.tapdata.connector.paimon.service;

import java.util.Properties;

/** Shares physical owner tokens across connector class loaders without retaining plugin objects. */
final class PaimonJvmTableRegistry {
    private static final String OWNER = "io.tapdata.paimon.table-registry.v1.writeOwner.";
    private static final String DROP = "io.tapdata.paimon.table-registry.v1.dropFences.";

    private PaimonJvmTableRegistry() {}

    static String acquire(String physicalHash, String owner) {
        return (String) System.getProperties().putIfAbsent(OWNER + physicalHash, owner);
    }

    static void release(String physicalHash, String owner) {
        System.getProperties().remove(OWNER + physicalHash, owner);
    }

    static void protectDrop(String physicalHash, String owner) {
        // A token contains two UUIDs separated by a colon. Delimit tokens with spaces so
        // multiple old writers can retain fences without removing a different generation.
        String token = " " + owner + " ";
        System.getProperties().compute(DROP + physicalHash, (key, value) -> {
            if (value == null) { return token; }
            String fences = (String) value;
            return fences.contains(token) ? fences : fences + token;
        });
    }

    static void allowDrop(String physicalHash, String owner) {
        String token = " " + owner + " ";
        System.getProperties().computeIfPresent(DROP + physicalHash, (key, value) -> {
            String remaining = ((String) value).replace(token, "");
            return remaining.isEmpty() ? null : remaining;
        });
    }

    static void checkDrop(String physicalHash, String owner) {
        Properties properties = System.getProperties();
        synchronized (properties) {
            if (!owner.equals(properties.getProperty(OWNER + physicalHash))) {
                throw new IllegalStateException("Paimon DROP requires the physical write owner");
            }
            if (properties.containsKey(DROP + physicalHash)) {
                throw new DropDeferredException();
            }
        }
    }

    static final class DropDeferredException extends IllegalStateException {
        DropDeferredException() {
            super("Paimon DROP is blocked by an earlier writer's unconfirmed table output");
        }
    }
}

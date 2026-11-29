package io.tapdata.connector.paimon.config;

import java.util.Locale;

/**
 * Policy governing Paimon target schema evolution when an incoming DDL event violates Paimon 1.3.2
 * or connector physical/routing invariants.
 */
public enum PaimonIncompatibleDdlPolicy {
    /** Abort the task (fail-fast) so physical schema mismatch cannot silently corrupt data. */
    FAIL,
    /** Log a structured warning and skip the incompatible DDL change while keeping the task alive. */
    SKIP;

    public static final String CONFIG_KEY = "incompatibleDdlPolicy";

    /**
     * Parses a configured policy value. Null or blank inputs default to {@link #FAIL}; any unknown
     * token is rejected immediately.
     */
    public static PaimonIncompatibleDdlPolicy parse(String raw) {
        if (raw == null || raw.trim().isEmpty()) {
            return FAIL;
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        if ("FAIL".equals(normalized)) {
            return FAIL;
        }
        if ("SKIP".equals(normalized)) {
            return SKIP;
        }
        throw new IllegalArgumentException(
                CONFIG_KEY + " must be one of FAIL or SKIP, got: " + raw);
    }

    /** Parses an untrusted raw object value from a node or per-table configuration map. */
    public static PaimonIncompatibleDdlPolicy parseObject(Object raw) {
        if (raw == null) {
            return FAIL;
        }
        if (!(raw instanceof String)) {
            throw new IllegalArgumentException(
                    CONFIG_KEY + " must be a string (FAIL or SKIP), got: " + raw.getClass().getSimpleName());
        }
        return parse((String) raw);
    }
}

package io.tapdata.connector.paimon.ddl;

import java.util.Objects;

/**
 * Fatal exception raised when a target DDL event violates Paimon 1.3.2 or connector physical /
 * routing invariants under the {@code FAIL} incompatible-DDL policy.
 *
 * <p>Messages carry only structured metadata (reason code, table key, field name, policy reason)
 * and never include source row values or credentials.
 */
public final class PaimonSchemaEvolutionException extends IllegalStateException {

    private static final long serialVersionUID = 1L;

    private final String reasonCode;
    private final String tableKey;
    private final String fieldName;

    public PaimonSchemaEvolutionException(
            String reasonCode, String tableKey, String fieldName, String reason) {
        this(reasonCode, tableKey, fieldName, reason, null);
    }

    public PaimonSchemaEvolutionException(
            String reasonCode,
            String tableKey,
            String fieldName,
            String reason,
            Throwable cause) {
        super(formatMessage(reasonCode, tableKey, fieldName, reason), cause);
        this.reasonCode = Objects.requireNonNull(reasonCode, "reasonCode");
        this.tableKey = Objects.requireNonNull(tableKey, "tableKey");
        this.fieldName = fieldName;
    }

    public String reasonCode() {
        return reasonCode;
    }

    public String tableKey() {
        return tableKey;
    }

    public String fieldName() {
        return fieldName;
    }

    private static String formatMessage(
            String reasonCode, String tableKey, String fieldName, String reason) {
        StringBuilder builder = new StringBuilder();
        builder.append(Objects.requireNonNull(reasonCode, "reasonCode"));
        builder.append(" table=").append(Objects.requireNonNull(tableKey, "tableKey"));
        if (fieldName != null && !fieldName.isEmpty()) {
            builder.append(", field=").append(fieldName);
        }
        if (reason != null && !reason.isEmpty()) {
            builder.append(", reason=").append(reason);
        }
        return builder.toString();
    }
}

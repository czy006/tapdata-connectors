package io.tapdata.connector.paimon.ddl;

import org.apache.paimon.schema.SchemaChange;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Immutable plan produced by {@code PaimonSchemaEvolutionPlanner} before any table drain or
 * {@code Catalog#alterTable} call is attempted.
 */
public final class PaimonSchemaEvolutionPlan {

    private static final PaimonSchemaEvolutionPlan EMPTY =
            new PaimonSchemaEvolutionPlan(
                    Collections.emptyList(), Collections.emptyList(), Collections.emptyList());

    private final List<SchemaChange> changes;
    private final List<DdlWarning> warnings;
    private final List<DdlViolation> violations;

    private PaimonSchemaEvolutionPlan(
            List<SchemaChange> changes,
            List<DdlWarning> warnings,
            List<DdlViolation> violations) {
        this.changes = Collections.unmodifiableList(new ArrayList<>(changes));
        this.warnings = Collections.unmodifiableList(new ArrayList<>(warnings));
        this.violations = Collections.unmodifiableList(new ArrayList<>(violations));
    }

    public static PaimonSchemaEvolutionPlan empty() {
        return EMPTY;
    }

    public static Builder builder() {
        return new Builder();
    }

    public List<SchemaChange> changes() {
        return changes;
    }

    public List<DdlWarning> warnings() {
        return warnings;
    }

    public List<DdlViolation> violations() {
        return violations;
    }

    public boolean hasViolations() {
        return !violations.isEmpty();
    }

    /**
     * Returns {@code true} only when the plan has zero violations and at least one concrete Paimon
     * {@link SchemaChange} to commit.
     */
    public boolean requiresCatalogAlter() {
        return violations.isEmpty() && !changes.isEmpty();
    }

    public static final class Builder {
        private final List<SchemaChange> changes = new ArrayList<>();
        private final List<DdlWarning> warnings = new ArrayList<>();
        private final List<DdlViolation> violations = new ArrayList<>();

        private Builder() {}

        public Builder addChange(SchemaChange change) {
            changes.add(Objects.requireNonNull(change, "change"));
            return this;
        }

        public Builder addWarning(String reasonCode, String fieldName, String message) {
            warnings.add(new DdlWarning(reasonCode, fieldName, message));
            return this;
        }

        public Builder addViolation(String reasonCode, String fieldName, String message) {
            violations.add(new DdlViolation(reasonCode, fieldName, message));
            return this;
        }

        public PaimonSchemaEvolutionPlan build() {
            if (changes.isEmpty() && warnings.isEmpty() && violations.isEmpty()) {
                return EMPTY;
            }
            if (!violations.isEmpty()) {
                // Enforce all-or-nothing atomicity: a plan carrying FAIL violations never exposes
                // partial SchemaChanges for execution.
                return new PaimonSchemaEvolutionPlan(
                        Collections.emptyList(), warnings, violations);
            }
            return new PaimonSchemaEvolutionPlan(changes, warnings, violations);
        }
    }

    public static final class DdlWarning {
        private final String reasonCode;
        private final String fieldName;
        private final String message;

        public DdlWarning(String reasonCode, String fieldName, String message) {
            this.reasonCode = Objects.requireNonNull(reasonCode, "reasonCode");
            this.fieldName = fieldName;
            this.message = Objects.requireNonNull(message, "message");
        }

        public String reasonCode() {
            return reasonCode;
        }

        public String fieldName() {
            return fieldName;
        }

        public String message() {
            return message;
        }
    }

    public static final class DdlViolation {
        private final String reasonCode;
        private final String fieldName;
        private final String message;

        public DdlViolation(String reasonCode, String fieldName, String message) {
            this.reasonCode = Objects.requireNonNull(reasonCode, "reasonCode");
            this.fieldName = fieldName;
            this.message = Objects.requireNonNull(message, "message");
        }

        public String reasonCode() {
            return reasonCode;
        }

        public String fieldName() {
            return fieldName;
        }

        public String message() {
            return message;
        }
    }
}

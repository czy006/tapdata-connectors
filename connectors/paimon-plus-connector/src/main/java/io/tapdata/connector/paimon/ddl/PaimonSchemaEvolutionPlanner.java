package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.connector.paimon.exception.PaimonFatalWriteException;
import io.tapdata.connector.paimon.schema.PaimonDataTypeConverter;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Pure, side-effect-free planner that translates TapData target field DDL events into an atomic
 * {@link PaimonSchemaEvolutionPlan} against a live Paimon 1.3.2 {@link TableSchema}.
 */
public final class PaimonSchemaEvolutionPlanner {

    private PaimonSchemaEvolutionPlanner() {}

    public static PaimonSchemaEvolutionPlan planNewFields(
            TapNewFieldEvent event,
            TableSchema liveSchema,
            PaimonTableKeyRoles keyRoles,
            PaimonIncompatibleDdlPolicy policy) {
        Objects.requireNonNull(liveSchema, "liveSchema");
        Objects.requireNonNull(keyRoles, "keyRoles");
        Objects.requireNonNull(policy, "policy");

        if (event == null || event.getNewFields() == null || event.getNewFields().isEmpty()) {
            return PaimonSchemaEvolutionPlan.empty();
        }

        boolean disableExplicit =
                CoreOptions.fromMap(liveSchema.options()).disableExplicitTypeCasting();
        Map<String, DataField> existingFields = indexFields(liveSchema.fields());
        Map<String, DataType> plannedFields = new LinkedHashMap<>();
        PaimonSchemaEvolutionPlan.Builder builder = PaimonSchemaEvolutionPlan.builder();

        for (TapField field : event.getNewFields()) {
            if (field == null || isBlank(field.getName())) {
                recordIncompatible(
                        builder,
                        policy,
                        "INVALID_FIELD_NAME",
                        null,
                        "TapNewFieldEvent contains a null or blank field name");
                continue;
            }
            String fieldName = field.getName();
            if (PaimonTableKeyRoles.isReservedColumnName(fieldName)) {
                recordIncompatible(
                        builder,
                        policy,
                        "RESERVED_FIELD_NAME",
                        fieldName,
                        "Column name conflicts with Paimon system field or connector _hash_key");
                continue;
            }

            if (isBlank(field.getDataType())) {
                recordIncompatible(
                        builder,
                        policy,
                        "INVALID_DATA_TYPE",
                        fieldName,
                        "TapNewFieldEvent field is missing dataType");
                continue;
            }

            DataType rawType;
            try {
                boolean requestedNullable = !Boolean.FALSE.equals(field.getNullable());
                rawType =
                        PaimonDataTypeConverter.toPaimonDataType(field).copy(requestedNullable);
            } catch (PaimonFatalWriteException invalidType) {
                recordIncompatible(
                        builder,
                        policy,
                        "INVALID_DATA_TYPE",
                        fieldName,
                        invalidType.getMessage());
                continue;
            }

            // Paimon 1.3.2 SchemaManager#generateTableSchema (lines 319-323) strictly requires
            // every AddColumn DataType to be nullable because historical data files contain no
            // values for newly added columns.
            DataType nullableType = rawType;
            if (!rawType.isNullable()) {
                nullableType = rawType.copy(true);
            }

            // Check replay / duplicate BEFORE emitting add-only warnings so an already-existing
            // column does not log misleading "adding as regular column" messages.
            DataType existingType =
                    existingFields.containsKey(fieldName)
                            ? existingFields.get(fieldName).type()
                            : plannedFields.get(fieldName);
            if (existingType != null) {
                if (PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        existingType, nullableType, disableExplicit)) {
                    builder.addWarning(
                            "ADD_COLUMN_ALREADY_EXISTS_IDEMPOTENT_SKIP",
                            fieldName,
                            "Column already exists with compatible Paimon type "
                                    + existingType.asSQLString()
                                    + " (requested "
                                    + nullableType.asSQLString()
                                    + "); skipping as idempotent replay");
                } else {
                    recordIncompatible(
                            builder,
                            policy,
                            "ADD_COLUMN_TYPE_CONFLICT",
                            fieldName,
                            "Column already exists with incompatible Paimon type "
                                    + existingType.asSQLString()
                                    + " vs requested "
                                    + nullableType.asSQLString());
                }
                continue;
            }

            if (!rawType.isNullable()) {
                builder.addWarning(
                        "NEW_FIELD_NOT_NULL_RELAXED",
                        fieldName,
                        "Paimon 1.3.2 forbids NOT NULL on ADD COLUMN; relaxed to nullable");
            }
            if (Boolean.TRUE.equals(field.getPrimaryKey())
                    || (field.getPrimaryKeyPos() != null && field.getPrimaryKeyPos() > 0)) {
                builder.addWarning(
                        "NEW_FIELD_PRIMARY_KEY_IGNORED",
                        fieldName,
                        "Paimon 1.3.2 does not support altering primary keys via ADD COLUMN; adding as regular nullable column");
            }
            if (field.getDefaultValue() != null) {
                builder.addWarning(
                        "NEW_FIELD_DEFAULT_VALUE_IGNORED",
                        fieldName,
                        "Ignoring defaultValue on ADD COLUMN (Paimon 1.3.2 does not backfill historical reads and DefaultValueRow conflicts with Deduplicate explicit-null checks)");
            }

            builder.addChange(SchemaChange.addColumn(fieldName, nullableType, field.getComment()));
            plannedFields.put(fieldName, nullableType);
        }

        return builder.build();
    }

    public static PaimonSchemaEvolutionPlan planRenameField(
            TapAlterFieldNameEvent event,
            TapTable tapTable,
            TableSchema liveSchema,
            PaimonTableKeyRoles keyRoles,
            PaimonIncompatibleDdlPolicy policy) {
        Objects.requireNonNull(liveSchema, "liveSchema");
        Objects.requireNonNull(keyRoles, "keyRoles");
        Objects.requireNonNull(policy, "policy");

        PaimonSchemaEvolutionPlan.Builder builder = PaimonSchemaEvolutionPlan.builder();
        if (event == null || event.getNameChange() == null) {
            recordIncompatible(
                    builder,
                    policy,
                    "INVALID_RENAME_EVENT",
                    null,
                    "TapAlterFieldNameEvent is missing nameChange");
            return builder.build();
        }

        ValueChange<String> change = event.getNameChange();
        String before = change.getBefore();
        String after = change.getAfter();
        if (isBlank(before) || isBlank(after)) {
            recordIncompatible(
                    builder,
                    policy,
                    "INVALID_RENAME_EVENT",
                    before,
                    "TapAlterFieldNameEvent requires non-blank before and after field names");
            return builder.build();
        }
        if (before.equals(after)) {
            return PaimonSchemaEvolutionPlan.empty();
        }
        if (PaimonTableKeyRoles.isReservedColumnName(after)) {
            recordIncompatible(
                    builder,
                    policy,
                    "RESERVED_FIELD_NAME",
                    after,
                    "Target rename column conflicts with Paimon system field or connector _hash_key");
            return builder.build();
        }

        Map<String, DataField> existingFields = indexFields(liveSchema.fields());
        DataField oldField = existingFields.get(before);
        DataField newField = existingFields.get(after);

        // Branch A: standard rename
        if (oldField != null && newField == null) {
            Optional<PaimonTableKeyRoles.Restriction> restriction =
                    keyRoles.renameRestriction(before, after);
            if (restriction.isPresent()) {
                recordIncompatible(
                        builder,
                        policy,
                        restriction.get().reasonCode(),
                        before,
                        restriction.get().message());
                return builder.build();
            }
            builder.addChange(SchemaChange.renameColumn(before, after));
            return builder.build();
        }

        // Branch B: controlled idempotent replay (old absent, new already present)
        if (oldField == null && newField != null) {
            boolean disableExplicit =
                    CoreOptions.fromMap(liveSchema.options()).disableExplicitTypeCasting();
            TapField expectedAfter = lookupTapField(tapTable, after);
            if (expectedAfter != null && !isBlank(expectedAfter.getDataType())) {
                try {
                    DataType expectedType = PaimonDataTypeConverter.toPaimonDataType(expectedAfter);
                    if (!PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                            newField.type(), expectedType, disableExplicit)) {
                        recordIncompatible(
                                builder,
                                policy,
                                "RENAME_REPLAY_TYPE_CONFLICT",
                                after,
                                "Source column '"
                                        + before
                                        + "' is absent and existing target column '"
                                        + after
                                        + "' has incompatible type "
                                        + newField.type().asSQLString()
                                        + " vs expected "
                                        + expectedType.asSQLString());
                        return builder.build();
                    }
                } catch (PaimonFatalWriteException invalidType) {
                    recordIncompatible(
                            builder,
                            policy,
                            "INVALID_DATA_TYPE",
                            after,
                            invalidType.getMessage());
                    return builder.build();
                }
            }
            builder.addWarning(
                    "RENAME_ALREADY_APPLIED_IDEMPOTENT_SKIP",
                    after,
                    "Source column '"
                            + before
                            + "' is absent and target column '"
                            + after
                            + "' already exists; skipping as already-applied replay");
            return builder.build();
        }

        // Branch C: both exist -> collision
        if (oldField != null) {
            recordIncompatible(
                    builder,
                    policy,
                    "RENAME_TARGET_ALREADY_EXISTS",
                    after,
                    "Cannot rename '" + before + "' to '" + after + "' because target column already exists");
            return builder.build();
        }

        // Branch D: neither exists -> missing source column
        recordIncompatible(
                builder,
                policy,
                "RENAME_SOURCE_NOT_FOUND",
                before,
                "Neither source column '" + before + "' nor target column '" + after + "' exists in Paimon schema");
        return builder.build();
    }

    public static boolean isPrimaryKeyChangeOnly(TapAlterFieldAttributesEvent event) {
        if (event == null || event.getPrimaryChange() == null) {
            return false;
        }
        return event.getDataTypeChange() == null
                && event.getNullableChange() == null
                && event.getCommentChange() == null
                && event.getDefaultChange() == null
                && event.getCheckChange() == null
                && event.getConstraintChange() == null;
    }

    public static boolean hasNoAttributeChanges(TapAlterFieldAttributesEvent event) {
        if (event == null) {
            return true;
        }
        return event.getDataTypeChange() == null
                && event.getNullableChange() == null
                && event.getCommentChange() == null
                && event.getDefaultChange() == null
                && event.getPrimaryChange() == null
                && event.getCheckChange() == null
                && event.getConstraintChange() == null;
    }

    public static PaimonSchemaEvolutionPlan planAlterFieldAttributes(
            TapAlterFieldAttributesEvent event,
            TableSchema liveSchema,
            PaimonTableKeyRoles keyRoles,
            PaimonIncompatibleDdlPolicy policy) {
        Objects.requireNonNull(liveSchema, "liveSchema");
        Objects.requireNonNull(keyRoles, "keyRoles");
        Objects.requireNonNull(policy, "policy");

        PaimonSchemaEvolutionPlan.Builder builder = PaimonSchemaEvolutionPlan.builder();
        if (event == null || isBlank(event.getFieldName())) {
            recordIncompatible(
                    builder,
                    policy,
                    "INVALID_FIELD_NAME",
                    null,
                    "TapAlterFieldAttributesEvent is missing fieldName");
            return builder.build();
        }
        if (hasNoAttributeChanges(event)) {
            return PaimonSchemaEvolutionPlan.empty();
        }

        String fieldName = event.getFieldName();
        if (isPrimaryKeyChangeOnly(event)) {
            builder.addWarning(
                    "ALTER_PRIMARY_KEY_UNSUPPORTED",
                    fieldName,
                    "Paimon 1.3.2 does not support altering primary key definitions; ignoring primaryChange");
            return builder.build();
        }

        Map<String, DataField> existingFields = indexFields(liveSchema.fields());
        DataField currentField = existingFields.get(fieldName);
        if (currentField == null) {
            recordIncompatible(
                    builder,
                    policy,
                    "ALTER_FIELD_NOT_FOUND",
                    fieldName,
                    "Target column does not exist in live Paimon schema");
            return builder.build();
        }

        // (1)-(4) Unsupported metadata & primary-key changes: always warn and skip regardless of policy.
        if (event.getPrimaryChange() != null) {
            builder.addWarning(
                    "ALTER_PRIMARY_KEY_UNSUPPORTED",
                    fieldName,
                    "Paimon 1.3.2 does not support altering primary key definitions; ignoring primaryChange");
        }
        if (event.getCheckChange() != null) {
            builder.addWarning(
                    "ALTER_CHECK_CONSTRAINT_IGNORED",
                    fieldName,
                    "Paimon 1.3.2 has no column CHECK constraint; ignoring checkChange");
        }
        if (event.getConstraintChange() != null) {
            builder.addWarning(
                    "ALTER_CONSTRAINT_IGNORED",
                    fieldName,
                    "Paimon 1.3.2 has no generic column constraint DDL; ignoring constraintChange");
        }
        if (event.getDefaultChange() != null) {
            builder.addWarning(
                    "ALTER_DEFAULT_VALUE_IGNORED",
                    fieldName,
                    "Ignoring defaultChange (Paimon 1.3.2 does not backfill historical reads and DefaultValueRow conflicts with Deduplicate explicit-null checks)");
        }

        // (5) dataTypeChange: ignore dataTypeChange.before (engine only rewrites after to Paimon type;
        // HazelcastTargetPdkDataNode.java:948-952). Compare strictly against live Paimon column type.
        ValueChange<String> dataTypeChange = event.getDataTypeChange();
        if (dataTypeChange != null && !isBlank(dataTypeChange.getAfter())) {
            boolean disableExplicit =
                    CoreOptions.fromMap(liveSchema.options()).disableExplicitTypeCasting();
            DataType targetType = null;
            try {
                targetType =
                        PaimonDataTypeConverter.toPaimonDataType(
                                new TapField(fieldName, dataTypeChange.getAfter()));
            } catch (PaimonFatalWriteException invalidType) {
                recordIncompatible(
                        builder,
                        policy,
                        "INVALID_DATA_TYPE",
                        fieldName,
                        invalidType.getMessage());
            }
            if (targetType != null) {
                PaimonTypeEvolutionCompatibility.Result compat =
                        PaimonTypeEvolutionCompatibility.analyze(
                                currentField.type(), targetType, disableExplicit);
                switch (compat.decision()) {
                    case IDENTICAL:
                        break;
                    case SUPERSET_NOOP:
                        builder.addWarning("ALTER_TYPE_SUPERSET_NOOP", fieldName, compat.reason());
                        break;
                    case COMPATIBLE_WIDEN:
                        Optional<PaimonTableKeyRoles.Restriction> restriction =
                                keyRoles.typeUpdateRestriction(fieldName, targetType);
                        if (restriction.isPresent()) {
                            recordIncompatible(
                                    builder,
                                    policy,
                                    restriction.get().reasonCode(),
                                    fieldName,
                                    restriction.get().message());
                        } else {
                            // Keep current nullability decoupled via keepNullability=true
                            // (Paimon 1.3.2 SchemaManager.java:429-437).
                            builder.addChange(
                                    SchemaChange.updateColumnType(
                                            fieldName,
                                            targetType.copy(currentField.type().isNullable()),
                                            true));
                        }
                        break;
                    case INCOMPATIBLE:
                    default:
                        recordIncompatible(
                                builder,
                                policy,
                                "INCOMPATIBLE_TYPE_CHANGE",
                                fieldName,
                                compat.reason());
                        break;
                }
            }
        }

        // (6) nullableChange: tightening NULL->NOT NULL and relaxing PK nullability always warn & skip.
        ValueChange<Boolean> nullableChange = event.getNullableChange();
        if (nullableChange != null && nullableChange.getAfter() != null) {
            boolean currentNullable = currentField.type().isNullable();
            boolean targetNullable = nullableChange.getAfter();
            if (currentNullable != targetNullable) {
                if (!targetNullable) {
                    builder.addWarning(
                            "ALTER_NULL_TO_NOT_NULL_SKIPPED",
                            fieldName,
                            "Paimon 1.3.2 disables NULL -> NOT NULL by default (CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL); skipping");
                } else if (keyRoles.isPrimaryKeyOrHashKey(fieldName)) {
                    builder.addWarning(
                            "ALTER_PRIMARY_KEY_NULLABILITY_SKIPPED",
                            fieldName,
                            "Paimon 1.3.2 forbids changing primary key column nullability (SchemaManager.java:462-465); skipping");
                } else {
                    builder.addChange(SchemaChange.updateColumnNullability(fieldName, true));
                }
            }
        }

        // (7) commentChange: natively supported on any existing column (SchemaManager.java:491-503).
        ValueChange<String> commentChange = event.getCommentChange();
        if (commentChange != null
                && !Objects.equals(currentField.description(), commentChange.getAfter())) {
            builder.addChange(SchemaChange.updateColumnComment(fieldName, commentChange.getAfter()));
        }

        return builder.build();
    }

    static void recordIncompatible(
            PaimonSchemaEvolutionPlan.Builder builder,
            PaimonIncompatibleDdlPolicy policy,
            String reasonCode,
            String fieldName,
            String message) {
        if (policy == PaimonIncompatibleDdlPolicy.SKIP) {
            builder.addWarning(reasonCode, fieldName, message);
        } else {
            builder.addViolation(reasonCode, fieldName, message);
        }
    }

    static Map<String, DataField> indexFields(List<DataField> fields) {
        Map<String, DataField> byName = new LinkedHashMap<>();
        if (fields != null) {
            for (DataField field : fields) {
                byName.put(field.name(), field);
            }
        }
        return byName;
    }

    static TapField lookupTapField(TapTable tapTable, String fieldName) {
        if (tapTable == null || tapTable.getNameFieldMap() == null || fieldName == null) {
            return null;
        }
        return tapTable.getNameFieldMap().get(fieldName);
    }

    static boolean isBlank(String value) {
        return value == null || value.trim().isEmpty();
    }
}

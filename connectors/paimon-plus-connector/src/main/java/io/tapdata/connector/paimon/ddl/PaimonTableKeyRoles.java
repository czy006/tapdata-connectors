package io.tapdata.connector.paimon.ddl;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.TimestampType;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Classifies protected column roles on a live Paimon 1.3.2 {@link TableSchema}.
 *
 * <p>Sources (apache/paimon@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7):
 * <ul>
 *   <li>{@code TableSchema.java} lines 165-236 (primary keys, partition keys, bucket keys)</li>
 *   <li>{@code SchemaManager.java} lines 375, 419-420, 699-800 (rename/type guards and option
 *       rewrites — notably {@code UpdateColumnType} does not guard append {@code bucket-key}, and
 *       {@code applyRenameColumnsToOptions} does not rewrite {@code rowkind.field} or
 *       {@code record-level.time-field})</li>
 *   <li>{@code SchemaValidation.java} lines 165-178, 195-217, 227-233 ({@code SYSTEM_FIELD_NAMES},
 *       {@code _KEY_}, {@code record-level.time-field}, {@code rowkind.field})</li>
 *   <li>{@code SpecialFields.java} lines 63-97</li>
 * </ul>
 */
public final class PaimonTableKeyRoles {

    public static final String HASH_KEY_COLUMN = "_hash_key";
    public static final String HASH_KEY_VERSION_OPTION = "tapdata.hash-key.encoding-version";
    private static final int HASH_KEY_PRIMARY_KEY_THRESHOLD = 5;

    private final Set<String> primaryKeys;
    private final Set<String> partitionKeys;
    private final Set<String> bucketKeys;
    private final boolean syntheticHashKeyTable;
    private final Set<String> hashKeySourcePrimaryKeys;
    private final String rowKindField;
    private final Set<String> sequenceFields;
    private final String recordLevelTimeField;
    private final Set<String> fileIndexFields;

    private PaimonTableKeyRoles(
            Set<String> primaryKeys,
            Set<String> partitionKeys,
            Set<String> bucketKeys,
            boolean syntheticHashKeyTable,
            Set<String> hashKeySourcePrimaryKeys,
            String rowKindField,
            Set<String> sequenceFields,
            String recordLevelTimeField,
            Set<String> fileIndexFields) {
        this.primaryKeys = Collections.unmodifiableSet(new LinkedHashSet<>(primaryKeys));
        this.partitionKeys = Collections.unmodifiableSet(new LinkedHashSet<>(partitionKeys));
        this.bucketKeys = Collections.unmodifiableSet(new LinkedHashSet<>(bucketKeys));
        this.syntheticHashKeyTable = syntheticHashKeyTable;
        this.hashKeySourcePrimaryKeys =
                Collections.unmodifiableSet(new LinkedHashSet<>(hashKeySourcePrimaryKeys));
        this.rowKindField = rowKindField;
        this.sequenceFields = Collections.unmodifiableSet(new LinkedHashSet<>(sequenceFields));
        this.recordLevelTimeField = recordLevelTimeField;
        this.fileIndexFields = Collections.unmodifiableSet(new LinkedHashSet<>(fileIndexFields));
    }

    public static PaimonTableKeyRoles from(
            TableSchema tableSchema, TapTable tapTable, boolean hashKeyEnabled) {
        return from(tableSchema, tapTable, Collections.emptyList(), hashKeyEnabled);
    }

    public static PaimonTableKeyRoles from(
            TableSchema tableSchema,
            TapTable tapTable,
            Collection<String> cachedSourcePrimaryKeys,
            boolean hashKeyEnabled) {
        Objects.requireNonNull(tableSchema, "tableSchema");
        CoreOptions options = CoreOptions.fromMap(tableSchema.options());

        Set<String> primaryKeys = new LinkedHashSet<>(tableSchema.primaryKeys());
        Set<String> partitionKeys = new LinkedHashSet<>(tableSchema.partitionKeys());
        Set<String> bucketKeys = new LinkedHashSet<>(tableSchema.bucketKeys());
        String rawBucketKey = tableSchema.options().get(CoreOptions.BUCKET_KEY.key());
        if (rawBucketKey != null && !rawBucketKey.trim().isEmpty()) {
            for (String part : rawBucketKey.split(",")) {
                String trimmed = part.trim();
                if (!trimmed.isEmpty()) {
                    bucketKeys.add(trimmed);
                }
            }
        }

        boolean schemaIndicatesSyntheticKey =
                primaryKeys.contains(HASH_KEY_COLUMN)
                        || tableSchema.options().containsKey(HASH_KEY_VERSION_OPTION);
        Set<String> combinedSourcePks = new LinkedHashSet<>();
        if (schemaIndicatesSyntheticKey || hashKeyEnabled) {
            if (cachedSourcePrimaryKeys != null) {
                for (String key : cachedSourcePrimaryKeys) {
                    if (key != null && !key.trim().isEmpty()) {
                        combinedSourcePks.add(key);
                    }
                }
            }
            combinedSourcePks.addAll(extractSourcePrimaryKeys(tapTable));
        }
        boolean syntheticHashKeyTable =
                schemaIndicatesSyntheticKey
                        || (hashKeyEnabled
                                && combinedSourcePks.size() > HASH_KEY_PRIMARY_KEY_THRESHOLD);
        Set<String> hashKeySourcePrimaryKeys = new LinkedHashSet<>();
        if (syntheticHashKeyTable) {
            hashKeySourcePrimaryKeys.addAll(combinedSourcePks);
        }

        String rowKindField = options.rowkindField().orElse(null);
        Set<String> sequenceFields = new LinkedHashSet<>(options.sequenceField());
        String recordLevelTimeField = options.recordLevelTimeField();
        Set<String> fileIndexFields = extractFileIndexFields(options);

        return new PaimonTableKeyRoles(
                primaryKeys,
                partitionKeys,
                bucketKeys,
                syntheticHashKeyTable,
                hashKeySourcePrimaryKeys,
                rowKindField,
                sequenceFields,
                recordLevelTimeField,
                fileIndexFields);
    }

    public static boolean isReservedColumnName(String fieldName) {
        if (fieldName == null || fieldName.trim().isEmpty()) {
            return false;
        }
        return HASH_KEY_COLUMN.equals(fieldName) || SpecialFields.isSystemField(fieldName);
    }

    public boolean isPrimaryKey(String fieldName) {
        return fieldName != null && primaryKeys.contains(fieldName);
    }

    public boolean isPartitionKey(String fieldName) {
        return fieldName != null && partitionKeys.contains(fieldName);
    }

    public boolean isBucketKey(String fieldName) {
        return fieldName != null && bucketKeys.contains(fieldName);
    }

    public boolean isSyntheticHashKeyTable() {
        return syntheticHashKeyTable;
    }

    public boolean isHashKeySourcePrimaryKey(String fieldName) {
        return fieldName != null && hashKeySourcePrimaryKeys.contains(fieldName);
    }

    public boolean isPrimaryKeyOrHashKey(String fieldName) {
        return isPrimaryKey(fieldName)
                || HASH_KEY_COLUMN.equals(fieldName)
                || isHashKeySourcePrimaryKey(fieldName);
    }

    public boolean isRowKindField(String fieldName) {
        return fieldName != null && fieldName.equals(rowKindField);
    }

    public boolean isSequenceField(String fieldName) {
        return fieldName != null && sequenceFields.contains(fieldName);
    }

    public boolean isRecordLevelTimeField(String fieldName) {
        return fieldName != null && fieldName.equals(recordLevelTimeField);
    }

    public boolean isFileIndexField(String fieldName) {
        return fieldName != null && fileIndexFields.contains(fieldName);
    }

    public Optional<Restriction> renameRestriction(String fieldName) {
        return renameRestriction(fieldName, null);
    }

    /**
     * Checks rename restrictions for {@code before -> after}.
     *
     * <p>TapData Engine mutates {@code tapTable} in memory BEFORE calling target
     * {@code alterFieldName} ({@code HazelcastTargetPdkBaseNode.java:1124},
     * {@code DDLSchemaHandler.java:89-100}), so a renamed source PK in a {@code _hash_key} table
     * may already appear under {@code after} rather than {@code before}. Checking both
     * {@code before} and {@code after} against {@code hashKeySourcePrimaryKeys} — and failing
     * closed when a synthetic-key table has unknown source PK metadata — closes that bypass.
     */
    public Optional<Restriction> renameRestriction(String before, String after) {
        if (isPartitionKey(before)) {
            return Optional.of(
                    new Restriction(
                            "RENAME_PARTITION_KEY_UNSUPPORTED",
                            "Paimon 1.3.2 forbids renaming partition key column: " + before));
        }
        if (HASH_KEY_COLUMN.equals(before)
                || isHashKeySourcePrimaryKey(before)
                || isHashKeySourcePrimaryKey(after)) {
            return Optional.of(
                    new Restriction(
                            "RENAME_HASH_KEY_SOURCE_UNSUPPORTED",
                            "Renaming synthetic _hash_key or its source primary-key column breaks deterministic hash ordering: "
                                    + before));
        }
        if (syntheticHashKeyTable && hashKeySourcePrimaryKeys.isEmpty()) {
            return Optional.of(
                    new Restriction(
                            "RENAME_HASH_KEY_SOURCE_UNKNOWN",
                            "Cannot safely rename column '"
                                    + before
                                    + "' on synthetic _hash_key table without source primary-key metadata"));
        }
        if (isPrimaryKey(before)) {
            return Optional.of(
                    new Restriction(
                            "RENAME_PRIMARY_KEY_UNSUPPORTED",
                            "Renaming physical primary-key column is blocked to preserve routing and merge identity: "
                                    + before));
        }
        if (isBucketKey(before)) {
            return Optional.of(
                    new Restriction(
                            "RENAME_BUCKET_KEY_UNSUPPORTED",
                            "Renaming bucket-key column is blocked to preserve bucket routing: "
                                    + before));
        }
        if (isRowKindField(before) || isRecordLevelTimeField(before) || isFileIndexField(before)) {
            return Optional.of(
                    new Restriction(
                            "RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED",
                            "Paimon 1.3.2 SchemaManager#applyRenameColumnsToOptions does not rewrite rowkind.field, record-level.time-field, or file-index.*.columns: "
                                    + before));
        }
        return Optional.empty();
    }

    public Optional<Restriction> typeUpdateRestriction(String fieldName, DataType targetType) {
        Objects.requireNonNull(targetType, "targetType");
        if (isPartitionKey(fieldName)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_PARTITION_KEY_TYPE_UNSUPPORTED",
                            "Paimon 1.3.2 forbids changing partition key column type: " + fieldName));
        }
        if (HASH_KEY_COLUMN.equals(fieldName) || isHashKeySourcePrimaryKey(fieldName)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_HASH_KEY_SOURCE_TYPE_UNSUPPORTED",
                            "Changing synthetic _hash_key or source primary-key column type can break encoded key identity: "
                                    + fieldName));
        }
        if (syntheticHashKeyTable && hashKeySourcePrimaryKeys.isEmpty()) {
            return Optional.of(
                    new Restriction(
                            "ALTER_HASH_KEY_SOURCE_UNKNOWN",
                            "Cannot safely alter column type '"
                                    + fieldName
                                    + "' on synthetic _hash_key table without source primary-key metadata"));
        }
        if (isPrimaryKey(fieldName)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_PRIMARY_KEY_TYPE_UNSUPPORTED",
                            "Paimon 1.3.2 forbids changing primary key column type: " + fieldName));
        }
        if (isBucketKey(fieldName)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_BUCKET_KEY_TYPE_UNSUPPORTED",
                            "Changing bucket-key column type alters binary hash routing: "
                                    + fieldName));
        }
        if (isSequenceField(fieldName) && targetType.is(DataTypeFamily.CHARACTER_STRING)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_SEQUENCE_FIELD_TYPE_UNSUPPORTED",
                            "Converting sequence.field to character string breaks numeric/temporal merge ordering: "
                                    + fieldName));
        }
        if (isRowKindField(fieldName) && !targetType.is(DataTypeFamily.CHARACTER_STRING)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_ROWKIND_FIELD_TYPE_UNSUPPORTED",
                            "rowkind.field must remain a character-string type: " + fieldName));
        }
        if (isRecordLevelTimeField(fieldName) && !isValidRecordLevelTimeType(targetType)) {
            return Optional.of(
                    new Restriction(
                            "ALTER_RECORD_LEVEL_TIME_FIELD_TYPE_UNSUPPORTED",
                            "record-level.time-field must remain INT, BIGINT, TIMESTAMP, or TIMESTAMP_LTZ: "
                                    + fieldName));
        }
        return Optional.empty();
    }

    private static Set<String> extractFileIndexFields(CoreOptions options) {
        Set<String> indexed = new LinkedHashSet<>();
        try {
            FileIndexOptions fileIndexOptions = options.indexColumnsOptions();
            for (Map.Entry<FileIndexOptions.Column, Map<String, Options>> entry :
                    fileIndexOptions.entrySet()) {
                String columnName = entry.getKey().getColumnName();
                if (columnName != null && !columnName.trim().isEmpty()) {
                    indexed.add(columnName.trim());
                }
            }
        } catch (RuntimeException ignored) {
            // Fall back to direct scan of file-index.<type>.columns if any custom option is malformed.
            String prefix = FileIndexOptions.FILE_INDEX + ".";
            String suffix = "." + FileIndexOptions.COLUMNS;
            for (Map.Entry<String, String> entry : options.toMap().entrySet()) {
                String key = entry.getKey();
                if (key.startsWith(prefix) && key.endsWith(suffix) && entry.getValue() != null) {
                    for (String part : entry.getValue().split(",")) {
                        String trimmed = part.trim();
                        if (!trimmed.isEmpty()) {
                            int nested = trimmed.indexOf('[');
                            indexed.add(nested > 0 ? trimmed.substring(0, nested) : trimmed);
                        }
                    }
                }
            }
        }
        return indexed;
    }

    private static boolean isValidRecordLevelTimeType(DataType dataType) {
        return dataType instanceof IntType
                || dataType instanceof BigIntType
                || dataType instanceof TimestampType
                || dataType instanceof LocalZonedTimestampType;
    }

    private static Collection<String> extractSourcePrimaryKeys(TapTable tapTable) {
        if (tapTable == null) {
            return Collections.emptyList();
        }
        try {
            Collection<String> keys = tapTable.primaryKeys(true);
            if (keys != null) {
                return keys;
            }
        } catch (NullPointerException ignored) {
            // TapTable#primaryKeys inserts into a TreeMap keyed by primaryKeyPos
            // (tapdata-api TapTable.java:226-232) and throws NPE when a field sets
            // primaryKey=true without primaryKeyPos. Fall back to a null-safe scan.
        }
        if (tapTable.getNameFieldMap() == null) {
            return Collections.emptyList();
        }
        Set<String> fallback = new LinkedHashSet<>();
        for (Map.Entry<String, TapField> entry : tapTable.getNameFieldMap().entrySet()) {
            TapField field = entry.getValue();
            if (field != null
                    && (Boolean.TRUE.equals(field.getPrimaryKey())
                            || (field.getPrimaryKeyPos() != null && field.getPrimaryKeyPos() > 0))) {
                fallback.add(field.getName() != null ? field.getName() : entry.getKey());
            }
        }
        return fallback;
    }

    public static final class Restriction {
        private final String reasonCode;
        private final String message;

        public Restriction(String reasonCode, String message) {
            this.reasonCode = Objects.requireNonNull(reasonCode, "reasonCode");
            this.message = Objects.requireNonNull(message, "message");
        }

        public String reasonCode() {
            return reasonCode;
        }

        public String message() {
            return message;
        }
    }
}

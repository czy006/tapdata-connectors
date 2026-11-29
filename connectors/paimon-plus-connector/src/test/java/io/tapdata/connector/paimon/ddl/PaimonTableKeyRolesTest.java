package io.tapdata.connector.paimon.ddl;

import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonTableKeyRolesTest {

    @Test
    void mustRecognizePrimaryPartitionAndBucketKeyRestrictions() {
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.STRING().notNull())
                        .column("id", DataTypes.BIGINT().notNull())
                        .column("payload", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("pt", "id")
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .build();
        TableSchema tableSchema = TableSchema.create(0L, schema);
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, null, false);

        assertTrue(roles.isPartitionKey("pt"));
        assertTrue(roles.isPrimaryKey("id"));
        assertTrue(roles.isBucketKey("id"));
        assertFalse(roles.isPrimaryKey("payload"));

        assertEquals(
                "RENAME_PARTITION_KEY_UNSUPPORTED",
                roles.renameRestriction("pt").orElseThrow(AssertionError::new).reasonCode());
        assertEquals(
                "RENAME_PRIMARY_KEY_UNSUPPORTED",
                roles.renameRestriction("id").orElseThrow(AssertionError::new).reasonCode());
        assertFalse(roles.renameRestriction("payload").isPresent());

        assertEquals(
                "ALTER_PARTITION_KEY_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("pt", DataTypes.STRING())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertEquals(
                "ALTER_PRIMARY_KEY_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("id", DataTypes.STRING())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertFalse(roles.typeUpdateRestriction("payload", DataTypes.STRING()).isPresent());
    }

    @Test
    void mustProtectBucketKeysOnAppendOnlyFixedBucketTable() {
        Schema schema =
                Schema.newBuilder()
                        .column("user_id", DataTypes.INT())
                        .column("note", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.BUCKET_KEY.key(), "user_id")
                        .build();
        TableSchema tableSchema = TableSchema.create(0L, schema);
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, null, false);

        assertTrue(roles.isBucketKey("user_id"));
        assertEquals(
                "RENAME_BUCKET_KEY_UNSUPPORTED",
                roles.renameRestriction("user_id").orElseThrow(AssertionError::new).reasonCode());
        assertEquals(
                "ALTER_BUCKET_KEY_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("user_id", DataTypes.BIGINT())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertFalse(roles.renameRestriction("note").isPresent());
        assertFalse(roles.typeUpdateRestriction("note", DataTypes.STRING()).isPresent());
    }

    @Test
    void mustProtectSyntheticHashKeyAndAllSourcePrimaryKeyDependencies() {
        Schema.Builder builder = Schema.newBuilder().column("_hash_key", DataTypes.VARCHAR(32).notNull());
        TapTable tapTable = new TapTable("wide_pk");
        for (int i = 1; i <= 6; i++) {
            String pk = "k" + i;
            builder.column(pk, DataTypes.INT());
            TapField field = new TapField(pk, "INT");
            field.setPrimaryKey(true);
            field.setPrimaryKeyPos(i);
            tapTable.add(field);
        }
        builder.column("val", DataTypes.STRING());
        tapTable.add(new TapField("val", "STRING"));
        builder.primaryKey("_hash_key");
        builder.option("tapdata.hash-key.encoding-version", "2");

        TableSchema tableSchema = TableSchema.create(0L, builder.build());
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, tapTable, true);

        assertTrue(roles.isSyntheticHashKeyTable());
        assertTrue(roles.isPrimaryKeyOrHashKey("_hash_key"));
        assertTrue(roles.isHashKeySourcePrimaryKey("k1"));
        assertTrue(roles.isHashKeySourcePrimaryKey("k6"));
        assertFalse(roles.isHashKeySourcePrimaryKey("val"));

        assertEquals(
                "RENAME_HASH_KEY_SOURCE_UNSUPPORTED",
                roles.renameRestriction("k3").orElseThrow(AssertionError::new).reasonCode());
        assertEquals(
                "ALTER_HASH_KEY_SOURCE_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("k3", DataTypes.BIGINT())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertFalse(roles.renameRestriction("val").isPresent());
    }

    @Test
    void mustProtectRowKindFieldAndRecordLevelTimeFieldAndSystemReservedNames() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("op_kind", DataTypes.STRING())
                        .column("event_ts", DataTypes.BIGINT())
                        .primaryKey("id")
                        .option(CoreOptions.ROWKIND_FIELD.key(), "op_kind")
                        .option(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "event_ts")
                        .option(CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(), "1h")
                        .build();
        TableSchema tableSchema = TableSchema.create(0L, schema);
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, null, false);

        assertEquals(
                "RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED",
                roles.renameRestriction("op_kind").orElseThrow(AssertionError::new).reasonCode());
        assertEquals(
                "RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED",
                roles.renameRestriction("event_ts").orElseThrow(AssertionError::new).reasonCode());

        assertFalse(roles.typeUpdateRestriction("op_kind", DataTypes.VARCHAR(16)).isPresent());
        assertEquals(
                "ALTER_ROWKIND_FIELD_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("op_kind", DataTypes.INT())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());

        assertFalse(roles.typeUpdateRestriction("event_ts", DataTypes.TIMESTAMP(6)).isPresent());
        assertEquals(
                "ALTER_RECORD_LEVEL_TIME_FIELD_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("event_ts", DataTypes.STRING())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());

        for (String reserved :
                Arrays.asList(
                        "_SEQUENCE_NUMBER",
                        "_VALUE_KIND",
                        "_LEVEL",
                        "rowkind",
                        "_ROW_ID",
                        "_KEY_id",
                        "_hash_key")) {
            assertTrue(
                    PaimonTableKeyRoles.isReservedColumnName(reserved),
                    "Expected reserved name: " + reserved);
        }
        assertFalse(PaimonTableKeyRoles.isReservedColumnName("normal_col"));
    }

    @Test
    void planAndExceptionMustPreserveImmutabilityAndStructuredMetadataOnly() {
        PaimonSchemaEvolutionPlan okPlan =
                PaimonSchemaEvolutionPlan.builder()
                        .addChange(SchemaChange.addColumn("c1", DataTypes.INT()))
                        .addWarning("WARN_CODE", "c1", "relaxed nullability")
                        .build();
        assertTrue(okPlan.requiresCatalogAlter());
        assertFalse(okPlan.hasViolations());
        assertEquals(1, okPlan.changes().size());
        assertEquals(1, okPlan.warnings().size());

        PaimonSchemaEvolutionPlan failedPlan =
                PaimonSchemaEvolutionPlan.builder()
                        .addChange(SchemaChange.updateColumnComment("c1", "comment"))
                        .addViolation("INCOMPATIBLE_TYPE_CHANGE", "c1", "STRING -> INT")
                        .build();
        assertTrue(failedPlan.hasViolations());
        assertFalse(failedPlan.requiresCatalogAlter());

        PaimonSchemaEvolutionException exception =
                new PaimonSchemaEvolutionException(
                        "INCOMPATIBLE_TYPE_CHANGE",
                        "default.orders",
                        "amount",
                        "lossy cast rejected");
        assertEquals("INCOMPATIBLE_TYPE_CHANGE", exception.reasonCode());
        assertEquals("default.orders", exception.tableKey());
        assertEquals("amount", exception.fieldName());
        assertTrue(exception.getMessage().contains("INCOMPATIBLE_TYPE_CHANGE"));
        assertTrue(exception.getMessage().contains("default.orders"));
        assertTrue(exception.getMessage().contains("amount"));

        assertFalse(PaimonSchemaEvolutionPlan.empty().requiresCatalogAlter());
        assertEquals(Collections.emptyList(), PaimonSchemaEvolutionPlan.empty().changes());
    }

    @Test
    void mustSurviveTapFieldWithPrimaryKeyTrueAndNullPrimaryKeyPos() {
        Schema.Builder builder = Schema.newBuilder().column("_hash_key", DataTypes.VARCHAR(32).notNull());
        TapTable tapTable = new TapTable("null_pk_pos");
        for (int i = 1; i <= 6; i++) {
            String pk = "k" + i;
            builder.column(pk, DataTypes.INT());
            TapField field = new TapField(pk, "INT");
            field.setPrimaryKey(true);
            tapTable.add(field);
        }
        builder.primaryKey("_hash_key");
        builder.option("tapdata.hash-key.encoding-version", "2");

        TableSchema tableSchema = TableSchema.create(0L, builder.build());
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, tapTable, true);

        assertTrue(roles.isSyntheticHashKeyTable());
        assertTrue(roles.isHashKeySourcePrimaryKey("k1"));
        assertTrue(roles.isHashKeySourcePrimaryKey("k6"));
    }

    @Test
    void mustDetectPostRenameTapTableAndCachedSourcePksAndFailClosedWhenUnknown() {
        Schema.Builder builder = Schema.newBuilder().column("_hash_key", DataTypes.VARCHAR(32).notNull());
        for (int i = 1; i <= 6; i++) {
            builder.column("k" + i, DataTypes.INT());
        }
        builder.column("note", DataTypes.STRING());
        builder.primaryKey("_hash_key");
        builder.option("tapdata.hash-key.encoding-version", "2");
        TableSchema tableSchema = TableSchema.create(0L, builder.build());

        // Simulate real TapData Engine order: tapTable ALREADY renamed k3 -> z3 before alterFieldName
        TapTable postRenameTable = new TapTable("wide_pk");
        for (int i = 1; i <= 6; i++) {
            String name = (i == 3) ? "z3" : "k" + i;
            postRenameTable.add(new TapField(name, "INT").primaryKeyPos(i));
        }
        postRenameTable.add(new TapField("note", "STRING"));

        PaimonTableKeyRoles postRenameRoles =
                PaimonTableKeyRoles.from(tableSchema, postRenameTable, true);
        assertEquals(
                "RENAME_HASH_KEY_SOURCE_UNSUPPORTED",
                postRenameRoles
                        .renameRestriction("k3", "z3")
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertFalse(postRenameRoles.renameRestriction("note", "memo").isPresent());

        // Cached pre-DDL source PKs protect k3 even when tapTable is absent
        PaimonTableKeyRoles cachedRoles =
                PaimonTableKeyRoles.from(
                        tableSchema,
                        null,
                        Arrays.asList("k1", "k2", "k3", "k4", "k5", "k6"),
                        true);
        assertEquals(
                "RENAME_HASH_KEY_SOURCE_UNSUPPORTED",
                cachedRoles
                        .renameRestriction("k3", "z3")
                        .orElseThrow(AssertionError::new)
                        .reasonCode());

        // Fail closed when synthetic _hash_key table has neither cached nor TapTable source PK metadata
        PaimonTableKeyRoles unknownRoles = PaimonTableKeyRoles.from(tableSchema, null, true);
        assertEquals(
                "RENAME_HASH_KEY_SOURCE_UNKNOWN",
                unknownRoles
                        .renameRestriction("k3", "z3")
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
        assertEquals(
                "ALTER_HASH_KEY_SOURCE_UNKNOWN",
                unknownRoles
                        .typeUpdateRestriction("k3", DataTypes.BIGINT())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
    }

    @Test
    void mustProtectSequenceFieldOrderAndFileIndexColumns() {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("seq_no", DataTypes.INT())
                        .column("code", DataTypes.STRING())
                        .primaryKey("id")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "seq_no")
                        .option("file-index.bloom-filter.columns", "code")
                        .build();
        TableSchema tableSchema = TableSchema.create(0L, schema);
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(tableSchema, null, false);

        assertTrue(roles.isSequenceField("seq_no"));
        assertTrue(roles.isFileIndexField("code"));

        // Numeric widening on sequence.field preserves numeric ordering -> allowed
        assertFalse(roles.typeUpdateRestriction("seq_no", DataTypes.BIGINT()).isPresent());
        // Converting sequence.field to STRING breaks numeric ordering ("10" < "9") -> blocked
        assertEquals(
                "ALTER_SEQUENCE_FIELD_TYPE_UNSUPPORTED",
                roles.typeUpdateRestriction("seq_no", DataTypes.STRING())
                        .orElseThrow(AssertionError::new)
                        .reasonCode());

        // Renaming file-index column would crash SchemaValidation -> blocked cleanly
        assertEquals(
                "RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED",
                roles.renameRestriction("code", "code_v2")
                        .orElseThrow(AssertionError::new)
                        .reasonCode());
    }
}

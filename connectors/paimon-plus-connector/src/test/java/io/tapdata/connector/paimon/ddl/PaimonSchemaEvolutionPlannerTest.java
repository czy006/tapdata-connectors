package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonSchemaEvolutionPlannerTest {

    private static TableSchema baseSchema() {
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.STRING().notNull())
                        .column("id", DataTypes.INT().notNull())
                        .column("name", DataTypes.VARCHAR(50))
                        .column("amount", DataTypes.BIGINT())
                        .partitionKeys("pt")
                        .primaryKey("pt", "id")
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .build();
        return TableSchema.create(0L, schema);
    }

    @Test
    void planNewFieldsMustRelaxNotNullWarnOnDefaultAndPkAndKeepComment() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapField col1 = new TapField("age", "INT");
        col1.setNullable(false);
        col1.setComment("user age");
        col1.setDefaultValue(0);
        col1.setPrimaryKey(true);

        TapField col2 = new TapField("bio", "STRING");
        col2.setNullable(true);

        TapNewFieldEvent event = new TapNewFieldEvent().field(col1).field(col2);
        event.setTableId("users");

        PaimonSchemaEvolutionPlan plan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        event, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);

        assertTrue(plan.requiresCatalogAlter());
        assertFalse(plan.hasViolations());
        assertEquals(2, plan.changes().size());

        SchemaChange.AddColumn add1 = (SchemaChange.AddColumn) plan.changes().get(0);
        assertEquals("age", add1.fieldNames()[0]);
        assertTrue(add1.dataType().isNullable(), "Paimon 1.3.2 AddColumn requires nullable");
        assertEquals(DataTypes.INT(), add1.dataType());
        assertEquals("user age", add1.description());
        assertNull(add1.move());

        SchemaChange.AddColumn add2 = (SchemaChange.AddColumn) plan.changes().get(1);
        assertEquals("bio", add2.fieldNames()[0]);
        assertEquals(DataTypes.STRING(), add2.dataType());

        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "NEW_FIELD_NOT_NULL_RELAXED".equals(w.reasonCode())));
        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "NEW_FIELD_DEFAULT_VALUE_IGNORED".equals(w.reasonCode())));
        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "NEW_FIELD_PRIMARY_KEY_IGNORED".equals(w.reasonCode())));
    }

    @Test
    void planNewFieldsMustIdempotentlySkipCompatibleReplayAndRejectTypeConflict() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        // Replay of ADD amount INT when table already widened amount to BIGINT -> compatible skip
        TapNewFieldEvent replayEvent =
                new TapNewFieldEvent()
                        .field(new TapField("amount", "INT"))
                        .field(new TapField("name", "VARCHAR(20)"));
        PaimonSchemaEvolutionPlan replayPlan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        replayEvent, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);

        assertFalse(replayPlan.requiresCatalogAlter());
        assertFalse(replayPlan.hasViolations());
        assertEquals(2, replayPlan.warnings().size());
        assertTrue(
                replayPlan.warnings().stream()
                        .allMatch(w -> "ADD_COLUMN_ALREADY_EXISTS_IDEMPOTENT_SKIP".equals(w.reasonCode())));

        // Type conflict in multi-field ADD: FAIL rejects entire event atomically; SKIP keeps valid col
        TapNewFieldEvent conflictEvent =
                new TapNewFieldEvent()
                        .field(new TapField("extra", "STRING"))
                        .field(new TapField("amount", "STRING"));

        PaimonSchemaEvolutionPlan failPlan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        conflictEvent, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPlan.hasViolations());
        assertFalse(failPlan.requiresCatalogAlter());
        assertTrue(failPlan.changes().isEmpty());
        assertEquals("ADD_COLUMN_TYPE_CONFLICT", failPlan.violations().get(0).reasonCode());

        PaimonSchemaEvolutionPlan skipPlan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        conflictEvent, schema, roles, PaimonIncompatibleDdlPolicy.SKIP);
        assertFalse(skipPlan.hasViolations());
        assertTrue(skipPlan.requiresCatalogAlter());
        assertEquals(1, skipPlan.changes().size());
        assertEquals(
                "extra", ((SchemaChange.AddColumn) skipPlan.changes().get(0)).fieldNames()[0]);
        assertTrue(
                skipPlan.warnings().stream()
                        .anyMatch(w -> "ADD_COLUMN_TYPE_CONFLICT".equals(w.reasonCode())));
    }

    @Test
    void planNewFieldsMustRejectReservedSystemNamesAndHashKey() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapNewFieldEvent event =
                new TapNewFieldEvent()
                        .field(new TapField("_KEY_id", "INT"))
                        .field(new TapField("_hash_key", "STRING"));

        PaimonSchemaEvolutionPlan failPlan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        event, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPlan.hasViolations());
        assertEquals(2, failPlan.violations().size());
        assertTrue(
                failPlan.violations().stream()
                        .allMatch(v -> "RESERVED_FIELD_NAME".equals(v.reasonCode())));
    }

    @Test
    void planRenameFieldMustMapRegularColumnAndBlockProtectedRoles() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapAlterFieldNameEvent validRename =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "full_name"));
        PaimonSchemaEvolutionPlan validPlan =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        validRename, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(validPlan.requiresCatalogAlter());
        assertEquals(1, validPlan.changes().size());
        SchemaChange.RenameColumn rename = (SchemaChange.RenameColumn) validPlan.changes().get(0);
        assertEquals("name", rename.fieldNames()[0]);
        assertEquals("full_name", rename.newName());

        // Partition key rename blocked under FAIL, warned under SKIP
        TapAlterFieldNameEvent partitionRename =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("pt", "pt_new"));
        PaimonSchemaEvolutionPlan failPartition =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        partitionRename, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPartition.hasViolations());
        assertEquals(
                "RENAME_PARTITION_KEY_UNSUPPORTED", failPartition.violations().get(0).reasonCode());

        PaimonSchemaEvolutionPlan skipPartition =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        partitionRename, null, schema, roles, PaimonIncompatibleDdlPolicy.SKIP);
        assertFalse(skipPartition.hasViolations());
        assertFalse(skipPartition.requiresCatalogAlter());
        assertEquals(
                "RENAME_PARTITION_KEY_UNSUPPORTED", skipPartition.warnings().get(0).reasonCode());

        // Primary key rename blocked
        TapAlterFieldNameEvent pkRename =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("id", "user_id"));
        PaimonSchemaEvolutionPlan failPk =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        pkRename, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPk.hasViolations());
        assertEquals("RENAME_PRIMARY_KEY_UNSUPPORTED", failPk.violations().get(0).reasonCode());
    }

    @Test
    void planRenameFieldMustHandleReplayCollisionAndMissingBranches() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        // Same name -> silent no-op
        TapAlterFieldNameEvent sameName =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "name"));
        assertFalse(
                PaimonSchemaEvolutionPlanner.planRenameField(
                                sameName, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL)
                        .requiresCatalogAlter());

        // Replay: old_name absent, name present and compatible in TapTable -> warn & skip
        TapTable tapTable = new TapTable("users");
        tapTable.add(new TapField("name", "VARCHAR(50)"));
        TapAlterFieldNameEvent replay =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("old_name", "name"));
        PaimonSchemaEvolutionPlan replayPlan =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        replay, tapTable, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(replayPlan.hasViolations());
        assertFalse(replayPlan.requiresCatalogAlter());
        assertEquals(
                "RENAME_ALREADY_APPLIED_IDEMPOTENT_SKIP",
                replayPlan.warnings().get(0).reasonCode());

        // Replay type conflict: old_name absent, amount (BIGINT) present, but TapTable expects STRING
        TapTable conflictTable = new TapTable("users");
        conflictTable.add(new TapField("amount", "STRING"));
        TapAlterFieldNameEvent conflictReplay =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("old_amt", "amount"));
        PaimonSchemaEvolutionPlan conflictReplayPlan =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        conflictReplay,
                        conflictTable,
                        schema,
                        roles,
                        PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(conflictReplayPlan.hasViolations());
        assertEquals(
                "RENAME_REPLAY_TYPE_CONFLICT", conflictReplayPlan.violations().get(0).reasonCode());

        // Both exist -> target collision
        TapAlterFieldNameEvent collision =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "amount"));
        PaimonSchemaEvolutionPlan collisionPlan =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        collision, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(collisionPlan.hasViolations());
        assertEquals(
                "RENAME_TARGET_ALREADY_EXISTS", collisionPlan.violations().get(0).reasonCode());

        // Neither exists -> source missing
        TapAlterFieldNameEvent missing =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("ghost1", "ghost2"));
        PaimonSchemaEvolutionPlan missingPlan =
                PaimonSchemaEvolutionPlanner.planRenameField(
                        missing, null, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(missingPlan.hasViolations());
        assertEquals("RENAME_SOURCE_NOT_FOUND", missingPlan.violations().get(0).reasonCode());
    }

    @Test
    void planNewFieldsMustRejectNullOrBlankDataTypeAndHandleInEventDuplicatesCleanly() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapNewFieldEvent missingTypes =
                new TapNewFieldEvent()
                        .field(new TapField("col_null", null))
                        .field(new TapField("col_blank", "   "));
        PaimonSchemaEvolutionPlan failMissing =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        missingTypes, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failMissing.hasViolations());
        assertEquals(2, failMissing.violations().size());
        assertTrue(
                failMissing.violations().stream()
                        .allMatch(v -> "INVALID_DATA_TYPE".equals(v.reasonCode())));

        // Duplicate identical column within one event -> add once, skip second cleanly
        TapNewFieldEvent dupIdentical =
                new TapNewFieldEvent()
                        .field(new TapField("dup_col", "INT"))
                        .field(new TapField("dup_col", "INT"));
        PaimonSchemaEvolutionPlan dupOk =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        dupIdentical, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(dupOk.hasViolations());
        assertEquals(1, dupOk.changes().size());
        assertEquals(
                "ADD_COLUMN_ALREADY_EXISTS_IDEMPOTENT_SKIP",
                dupOk.warnings().get(0).reasonCode());

        // Duplicate conflicting column within one event -> FAIL rejects whole event
        TapNewFieldEvent dupConflict =
                new TapNewFieldEvent()
                        .field(new TapField("dup_col", "INT"))
                        .field(new TapField("dup_col", "STRING"));
        PaimonSchemaEvolutionPlan dupBad =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        dupConflict, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(dupBad.hasViolations());
        assertTrue(dupBad.changes().isEmpty());
        assertEquals("ADD_COLUMN_TYPE_CONFLICT", dupBad.violations().get(0).reasonCode());

        // Replay of NOT NULL + defaultValue column must NOT emit misleading add-only warnings
        TapField replayNotNull = new TapField("amount", "INT");
        replayNotNull.setNullable(false);
        replayNotNull.setDefaultValue(0);
        replayNotNull.setPrimaryKey(true);
        PaimonSchemaEvolutionPlan replayPlan =
                PaimonSchemaEvolutionPlanner.planNewFields(
                        new TapNewFieldEvent().field(replayNotNull),
                        schema,
                        roles,
                        PaimonIncompatibleDdlPolicy.FAIL);
        assertEquals(1, replayPlan.warnings().size());
        assertEquals(
                "ADD_COLUMN_ALREADY_EXISTS_IDEMPOTENT_SKIP",
                replayPlan.warnings().get(0).reasonCode());
    }
}

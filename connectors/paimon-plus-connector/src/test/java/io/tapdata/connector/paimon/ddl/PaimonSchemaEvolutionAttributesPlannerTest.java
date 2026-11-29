package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonSchemaEvolutionAttributesPlannerTest {

    private static TableSchema baseSchema() {
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.STRING().notNull())
                        .column("id", DataTypes.INT().notNull())
                        .column("qty", DataTypes.INT().notNull(), "old qty")
                        .column("note", DataTypes.VARCHAR(50), "old note")
                        .column("raw_text", DataTypes.STRING())
                        .partitionKeys("pt")
                        .primaryKey("pt", "id")
                        .option(CoreOptions.BUCKET.key(), "4")
                        .option(CoreOptions.BUCKET_KEY.key(), "id")
                        .build();
        return TableSchema.create(0L, schema);
    }

    @Test
    void compoundAlterMustEmitKeepNullabilityTypeRelaxNullabilityCommentAndWarnMetadata() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        // Intentionally set dataTypeChange.before to a raw MySQL string to verify it is ignored.
        TapAlterFieldAttributesEvent event =
                new TapAlterFieldAttributesEvent()
                        .fieldName("qty")
                        .dataType(new ValueChange<>("int(11) unsigned", "BIGINT"))
                        .nullable(new ValueChange<>(false, true))
                        .comment(new ValueChange<>("old qty", "quantity in units"))
                        .defaultChange(new ValueChange<>(null, 0))
                        .primaryChange(new ValueChange<>(null, 2))
                        .check(new ValueChange<>(null, "qty >= 0"))
                        .constraint(new ValueChange<>(null, "chk_qty"));

        PaimonSchemaEvolutionPlan plan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        event, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);

        assertFalse(plan.hasViolations());
        assertTrue(plan.requiresCatalogAlter());
        assertEquals(3, plan.changes().size());

        SchemaChange.UpdateColumnType typeChange =
                (SchemaChange.UpdateColumnType) plan.changes().get(0);
        assertEquals("qty", typeChange.fieldNames()[0]);
        assertEquals(DataTypes.BIGINT().notNull(), typeChange.newDataType());
        assertTrue(typeChange.keepNullability(), "UpdateColumnType must set keepNullability=true");

        SchemaChange.UpdateColumnNullability nullChange =
                (SchemaChange.UpdateColumnNullability) plan.changes().get(1);
        assertEquals("qty", nullChange.fieldNames()[0]);
        assertTrue(nullChange.newNullability());

        SchemaChange.UpdateColumnComment commentChange =
                (SchemaChange.UpdateColumnComment) plan.changes().get(2);
        assertEquals("qty", commentChange.fieldNames()[0]);
        assertEquals("quantity in units", commentChange.newDescription());

        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "ALTER_PRIMARY_KEY_UNSUPPORTED".equals(w.reasonCode())));
        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "ALTER_DEFAULT_VALUE_IGNORED".equals(w.reasonCode())));
        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "ALTER_CHECK_CONSTRAINT_IGNORED".equals(w.reasonCode())));
        assertTrue(
                plan.warnings().stream()
                        .anyMatch(w -> "ALTER_CONSTRAINT_IGNORED".equals(w.reasonCode())));
    }

    @Test
    void primaryKeyChangeAndNullTighteningMustAlwaysWarnAndSkipEvenUnderFailPolicy() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapAlterFieldAttributesEvent pkOnly =
                new TapAlterFieldAttributesEvent()
                        .fieldName("qty")
                        .primaryChange(new ValueChange<>(null, 1));
        assertTrue(PaimonSchemaEvolutionPlanner.isPrimaryKeyChangeOnly(pkOnly));
        PaimonSchemaEvolutionPlan pkPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        pkOnly, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(pkPlan.hasViolations());
        assertFalse(pkPlan.requiresCatalogAlter());
        assertEquals("ALTER_PRIMARY_KEY_UNSUPPORTED", pkPlan.warnings().get(0).reasonCode());

        // Tightening NULL -> NOT NULL on non-PK column always warns & skips
        TapAlterFieldAttributesEvent tightenNull =
                new TapAlterFieldAttributesEvent()
                        .fieldName("note")
                        .nullable(new ValueChange<>(true, false));
        PaimonSchemaEvolutionPlan tightenPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        tightenNull, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(tightenPlan.hasViolations());
        assertFalse(tightenPlan.requiresCatalogAlter());
        assertEquals("ALTER_NULL_TO_NOT_NULL_SKIPPED", tightenPlan.warnings().get(0).reasonCode());

        // Relaxing NOT NULL -> NULL on PK column always warns & skips
        TapAlterFieldAttributesEvent pkNullable =
                new TapAlterFieldAttributesEvent()
                        .fieldName("id")
                        .nullable(new ValueChange<>(false, true));
        PaimonSchemaEvolutionPlan pkNullPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        pkNullable, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(pkNullPlan.hasViolations());
        assertFalse(pkNullPlan.requiresCatalogAlter());
        assertEquals(
                "ALTER_PRIMARY_KEY_NULLABILITY_SKIPPED", pkNullPlan.warnings().get(0).reasonCode());
    }

    @Test
    void identicalAndSupersetTypeChangesMustNoopEvenOnPrimaryOrPartitionKey() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        // Partition key pt is STRING; VARCHAR(20) is covered by superset STRING -> no-op
        TapAlterFieldAttributesEvent ptSuperset =
                new TapAlterFieldAttributesEvent()
                        .fieldName("pt")
                        .dataType(new ValueChange<>("varchar(50)", "VARCHAR(20)"));
        PaimonSchemaEvolutionPlan ptPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        ptSuperset, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(ptPlan.hasViolations());
        assertFalse(ptPlan.requiresCatalogAlter());
        assertEquals("ALTER_TYPE_SUPERSET_NOOP", ptPlan.warnings().get(0).reasonCode());

        // PK id is INT; identical INT with comment update -> only comment update emitted
        TapAlterFieldAttributesEvent pkComment =
                new TapAlterFieldAttributesEvent()
                        .fieldName("id")
                        .dataType(new ValueChange<>("int", "INT"))
                        .comment(new ValueChange<>(null, "primary id"));
        PaimonSchemaEvolutionPlan pkCommentPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        pkComment, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(pkCommentPlan.hasViolations());
        assertTrue(pkCommentPlan.requiresCatalogAlter());
        assertEquals(1, pkCommentPlan.changes().size());
        assertTrue(pkCommentPlan.changes().get(0) instanceof SchemaChange.UpdateColumnComment);
    }

    @Test
    void compoundEventWithIncompatibleTypeMustBeAtomicUnderFailAndKeepSafeSubChangesUnderSkip() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapAlterFieldAttributesEvent compound =
                new TapAlterFieldAttributesEvent()
                        .fieldName("raw_text")
                        .dataType(new ValueChange<>("varchar(100)", "INT"))
                        .comment(new ValueChange<>(null, "parsed int"));

        PaimonSchemaEvolutionPlan failPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        compound, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPlan.hasViolations());
        assertFalse(failPlan.requiresCatalogAlter());
        assertTrue(
                failPlan.changes().isEmpty(),
                "FAIL policy must reject entire compound event without partial comment update");
        assertEquals("INCOMPATIBLE_TYPE_CHANGE", failPlan.violations().get(0).reasonCode());

        PaimonSchemaEvolutionPlan skipPlan =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        compound, schema, roles, PaimonIncompatibleDdlPolicy.SKIP);
        assertFalse(skipPlan.hasViolations());
        assertTrue(skipPlan.requiresCatalogAlter());
        assertEquals(1, skipPlan.changes().size());
        SchemaChange.UpdateColumnComment comment =
                (SchemaChange.UpdateColumnComment) skipPlan.changes().get(0);
        assertEquals("parsed int", comment.newDescription());
        assertTrue(
                skipPlan.warnings().stream()
                        .anyMatch(w -> "INCOMPATIBLE_TYPE_CHANGE".equals(w.reasonCode())));
    }

    @Test
    void wideningPrimaryKeyTypeOrAlteringMissingFieldMustRespectPolicy() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapAlterFieldAttributesEvent pkWiden =
                new TapAlterFieldAttributesEvent()
                        .fieldName("id")
                        .dataType(new ValueChange<>("int", "BIGINT"));
        PaimonSchemaEvolutionPlan failPkWiden =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        pkWiden, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failPkWiden.hasViolations());
        assertEquals(
                "ALTER_PRIMARY_KEY_TYPE_UNSUPPORTED", failPkWiden.violations().get(0).reasonCode());

        TapAlterFieldAttributesEvent missing =
                new TapAlterFieldAttributesEvent()
                        .fieldName("no_such_col")
                        .comment(new ValueChange<>(null, "x"));
        PaimonSchemaEvolutionPlan failMissing =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        missing, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertTrue(failMissing.hasViolations());
        assertEquals("ALTER_FIELD_NOT_FOUND", failMissing.violations().get(0).reasonCode());

        PaimonSchemaEvolutionPlan skipMissing =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        missing, schema, roles, PaimonIncompatibleDdlPolicy.SKIP);
        assertFalse(skipMissing.hasViolations());
        assertFalse(skipMissing.requiresCatalogAlter());
        assertEquals("ALTER_FIELD_NOT_FOUND", skipMissing.warnings().get(0).reasonCode());
    }

    @Test
    void commentClearingAndBlankDataTypeAfterMustBeHandledCleanly() {
        TableSchema schema = baseSchema();
        PaimonTableKeyRoles roles = PaimonTableKeyRoles.from(schema, null, false);

        TapAlterFieldAttributesEvent clearCommentNull =
                new TapAlterFieldAttributesEvent()
                        .fieldName("note")
                        .comment(new ValueChange<>("old note", null))
                        .dataType(new ValueChange<>("varchar(50)", "   "));
        PaimonSchemaEvolutionPlan planNull =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        clearCommentNull, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertFalse(planNull.hasViolations());
        assertEquals(1, planNull.changes().size());
        SchemaChange.UpdateColumnComment cleared =
                (SchemaChange.UpdateColumnComment) planNull.changes().get(0);
        assertEquals(null, cleared.newDescription());

        TapAlterFieldAttributesEvent clearCommentEmpty =
                new TapAlterFieldAttributesEvent()
                        .fieldName("note")
                        .comment(new ValueChange<>("old note", ""));
        PaimonSchemaEvolutionPlan planEmpty =
                PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                        clearCommentEmpty, schema, roles, PaimonIncompatibleDdlPolicy.FAIL);
        assertEquals(1, planEmpty.changes().size());
        assertEquals(
                "", ((SchemaChange.UpdateColumnComment) planEmpty.changes().get(0)).newDescription());
    }
}

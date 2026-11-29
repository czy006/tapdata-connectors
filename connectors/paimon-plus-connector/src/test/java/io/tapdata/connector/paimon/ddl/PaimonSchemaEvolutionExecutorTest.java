package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonSchemaEvolutionExecutorTest {

    private static TableSchema baseSchema() {
        return TableSchema.create(
                0L,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("name", DataTypes.VARCHAR(50))
                        .column("qty", DataTypes.INT())
                        .primaryKey("id")
                        .build());
    }

    @Test
    void primaryKeyOnlyAlterAndEmptyNewFieldsMustShortCircuitBeforeHost() throws Exception {
        PaimonTableDdlHost host = mock(PaimonTableDdlHost.class);
        when(host.database()).thenReturn("default");
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor executor = new PaimonSchemaEvolutionExecutor(host, log);

        // Empty newFields
        TapNewFieldEvent emptyAdd = new TapNewFieldEvent();
        emptyAdd.setTableId("orders");
        executor.executeNewField(ctx, emptyAdd);

        // Same-name rename
        TapAlterFieldNameEvent noopRename =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "name"));
        noopRename.setTableId("orders");
        executor.executeAlterFieldName(ctx, noopRename);

        // Primary-key-only alter
        TapAlterFieldAttributesEvent pkOnly =
                new TapAlterFieldAttributesEvent()
                        .fieldName("qty")
                        .primaryChange(new ValueChange<>(null, 1));
        pkOnly.setTableId("orders");
        executor.executeAlterFieldAttributes(ctx, pkOnly);

        verify(host, never()).executeSchemaEvolution(anyString(), any());
        verify(log, atLeastOnce()).warn(contains("[paimon-ddl]"), any(), any(), any(), any(), any(), any());
    }

    @Test
    void skipPolicyMustLogWarningAndAvoidDrainOrAlter() throws Exception {
        RecordingHost host =
                new RecordingHost("default", baseSchema(), PaimonIncompatibleDdlPolicy.SKIP, false);
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor executor = new PaimonSchemaEvolutionExecutor(host, log);

        TapAlterFieldAttributesEvent incompatible =
                new TapAlterFieldAttributesEvent()
                        .fieldName("name")
                        .dataType(new ValueChange<>("varchar(50)", "INT"));
        incompatible.setTableId("orders");

        executor.executeAlterFieldAttributes(ctx, incompatible);

        assertEquals(0, host.drainCount.get(), "SKIP must not drain or close active writer");
        assertTrue(host.appliedChanges.isEmpty());
        assertFalse(host.stickyFailed);
        verify(log, atLeastOnce()).warn(contains("[paimon-ddl]"), any(), any(), any(), any(), any(), any());
    }

    @Test
    void failPolicyMustThrowSchemaEvolutionExceptionWithoutDrainOrAlter() {
        RecordingHost host =
                new RecordingHost("default", baseSchema(), PaimonIncompatibleDdlPolicy.FAIL, false);
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor executor = new PaimonSchemaEvolutionExecutor(host, log);

        TapAlterFieldNameEvent pkRename =
                new TapAlterFieldNameEvent().nameChange(new ValueChange<>("id", "order_id"));
        pkRename.setTableId("orders");

        PaimonSchemaEvolutionException thrown =
                assertThrows(
                        PaimonSchemaEvolutionException.class,
                        () -> executor.executeAlterFieldName(ctx, pkRename));

        assertEquals("RENAME_PRIMARY_KEY_UNSUPPORTED", thrown.reasonCode());
        assertEquals("default.orders", thrown.tableKey());
        assertEquals("id", thrown.fieldName());
        assertEquals(0, host.drainCount.get());
        assertTrue(host.appliedChanges.isEmpty());
        assertTrue(host.stickyFailed);
    }

    @Test
    void missingTableMustRespectIncompatibleDdlPolicy() throws Exception {
        RecordingHost failHost =
                new RecordingHost("default", null, PaimonIncompatibleDdlPolicy.FAIL, false);
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor failExecutor =
                new PaimonSchemaEvolutionExecutor(failHost, log);

        TapNewFieldEvent add = new TapNewFieldEvent().field(new TapField("age", "INT"));
        add.setTableId("missing_tbl");

        PaimonSchemaEvolutionException thrown =
                assertThrows(
                        PaimonSchemaEvolutionException.class,
                        () -> failExecutor.executeNewField(ctx, add));
        assertEquals("TABLE_NOT_EXISTS", thrown.reasonCode());
        assertTrue(failHost.stickyFailed);

        RecordingHost skipHost =
                new RecordingHost("default", null, PaimonIncompatibleDdlPolicy.SKIP, false);
        PaimonSchemaEvolutionExecutor skipExecutor =
                new PaimonSchemaEvolutionExecutor(skipHost, log);
        skipExecutor.executeNewField(ctx, add);
        assertEquals(0, skipHost.drainCount.get());
        assertFalse(skipHost.stickyFailed);
    }

    @Test
    void validEvolutionMustDrainAndApplyPlannedSchemaChanges() throws Exception {
        RecordingHost host =
                new RecordingHost("default", baseSchema(), PaimonIncompatibleDdlPolicy.FAIL, false);
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor executor = new PaimonSchemaEvolutionExecutor(host, log);

        TapNewFieldEvent add = new TapNewFieldEvent().field(new TapField("age", "INT"));
        add.setTableId("orders");
        executor.executeNewField(ctx, add);

        assertEquals(1, host.drainCount.get());
        assertEquals(1, host.appliedChanges.size());
        assertTrue(host.appliedChanges.get(0) instanceof SchemaChange.AddColumn);
        assertFalse(host.stickyFailed);
    }

    @Test
    void missingTableIdAndBlankFieldNamePrimaryKeyOnlyMustFenceUnderFail() {
        RecordingHost host =
                new RecordingHost("default", baseSchema(), PaimonIncompatibleDdlPolicy.FAIL, false);
        Log log = mock(Log.class);
        TapConnectorContext ctx = mockContext(log, null);
        PaimonSchemaEvolutionExecutor executor = new PaimonSchemaEvolutionExecutor(host, log);

        TapNewFieldEvent noTableId = new TapNewFieldEvent().field(new TapField("age", "INT"));
        PaimonSchemaEvolutionException missingIdEx =
                assertThrows(
                        PaimonSchemaEvolutionException.class,
                        () -> executor.executeNewField(ctx, noTableId));
        assertEquals("INVALID_TABLE_ID", missingIdEx.reasonCode());
        assertTrue(host.stickyFailed, "missing tableId under FAIL must fence host");

        RecordingHost host2 =
                new RecordingHost("default", baseSchema(), PaimonIncompatibleDdlPolicy.FAIL, false);
        PaimonSchemaEvolutionExecutor executor2 = new PaimonSchemaEvolutionExecutor(host2, log);
        TapAlterFieldAttributesEvent blankFieldPkOnly =
                new TapAlterFieldAttributesEvent()
                        .fieldName("   ")
                        .primaryChange(new ValueChange<>(null, 1));
        blankFieldPkOnly.setTableId("orders");
        PaimonSchemaEvolutionException blankFieldEx =
                assertThrows(
                        PaimonSchemaEvolutionException.class,
                        () -> executor2.executeAlterFieldAttributes(ctx, blankFieldPkOnly));
        assertEquals("INVALID_FIELD_NAME", blankFieldEx.reasonCode());
        assertTrue(host2.stickyFailed);
    }

    @SuppressWarnings("unchecked")
    private static TapConnectorContext mockContext(Log log, TapTable tapTable) {
        TapConnectorContext ctx = mock(TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(log);
        KVReadOnlyMap<TapTable> tableMap = mock(KVReadOnlyMap.class);
        if (tapTable != null) {
            when(tableMap.get(tapTable.getName())).thenReturn(tapTable);
        }
        when(ctx.getTableMap()).thenReturn(tableMap);
        return ctx;
    }

    private static final class RecordingHost implements PaimonTableDdlHost {
        private final String database;
        private final TableSchema liveSchema;
        private final PaimonIncompatibleDdlPolicy policy;
        private final boolean hashKeyEnabled;
        private final AtomicInteger drainCount = new AtomicInteger();
        private final List<SchemaChange> appliedChanges = new ArrayList<>();
        private boolean stickyFailed;

        private RecordingHost(
                String database,
                TableSchema liveSchema,
                PaimonIncompatibleDdlPolicy policy,
                boolean hashKeyEnabled) {
            this.database = database;
            this.liveSchema = liveSchema;
            this.policy = policy;
            this.hashKeyEnabled = hashKeyEnabled;
        }

        @Override
        public String database() {
            return database;
        }

        @Override
        public PaimonIncompatibleDdlPolicy incompatibleDdlPolicy(String tableName) {
            return policy;
        }

        @Override
        public boolean isHashKeyEnabled(String tableName) {
            return hashKeyEnabled;
        }

        @Override
        public Collection<String> cachedSourcePrimaryKeys(String tableName) {
            return Collections.emptyList();
        }

        @Override
        public void recordSchemaEvolutionFailure(Throwable failure) {
            stickyFailed = true;
        }

        @Override
        public void executeSchemaEvolution(
                String tableName, SchemaEvolutionPlannerCallback plannerCallback) throws Exception {
            String tableKey = database + "." + tableName;
            try {
                PaimonSchemaEvolutionPlan plan = plannerCallback.plan(tableKey, liveSchema);
                if (plan != null && plan.requiresCatalogAlter()) {
                    drainCount.incrementAndGet();
                    appliedChanges.addAll(plan.changes());
                }
            } catch (Exception e) {
                stickyFailed = true;
                throw e;
            }
        }
    }
}

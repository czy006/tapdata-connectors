package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.control.HeartbeatEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class PaimonSchemaEvolutionIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void addNewFieldsMustDrainBufferedOldRowsRelaxNotNullAndReadBackHistoricalNulls()
            throws Throwable {
        Harness h = new Harness(tempDir.resolve("wh-add"), PaimonIncompatibleDdlPolicy.FAIL, null);
        try {
            TapTable table = baseTable("users");
            h.registerTable(table);
            h.createTable(table);

            // Write row 1 (kept buffered because batchAccumulationSize=10000) + heartbeat
            h.insert(table, mapOf("id", 1, "name", "alice", "qty", 10), "lane-1");
            h.heartbeat("offset-1", "lane-1", 100L);

            assertNull(h.loadTable("users").snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(0, h.callbacks.size());

            // Fire multi-column TapNewFieldEvent with NOT NULL, defaultValue, primaryKey, comment
            TapField age = new TapField("age", "INT");
            age.setNullable(false);
            age.setComment("user age");
            age.setDefaultValue(0);
            age.primaryKeyPos(2);
            TapField score = new TapField("score", "DECIMAL(10, 2)");
            score.setNullable(true);

            table.add(age);
            table.add(score);
            TapNewFieldEvent addEvent = new TapNewFieldEvent().field(age).field(score);
            addEvent.setTableId("users");
            h.functions.getNewFieldFunction().newField(h.context, addEvent);

            // Old buffered row was drained & offset callback released BEFORE DDL
            assertEquals(1, h.callbacks.size());
            assertEquals("offset-1", h.callbacks.get(0).get(TapCallbackOffset.KEY_STREAM_OFFSET));

            FileStoreTable evolved = h.loadTable("users");
            assertEquals(1L, evolved.schema().id());
            DataField ageField = findField(evolved.schema(), "age");
            assertTrue(ageField.type().isNullable(), "added column must be nullable in Paimon 1.3.2");
            assertEquals("user age", ageField.description());
            assertNull(ageField.defaultValue());
            assertEquals(DataTypes.DECIMAL(10, 2), findField(evolved.schema(), "score").type());

            // Write row 2 using the newly evolved schema and commit
            h.insert(
                    table,
                    mapOf("id", 2, "name", "bob", "qty", 20, "age", 30, "score", new BigDecimal("99.50")),
                    "lane-1");
            h.afterInitialSync(table);

            Map<Integer, Map<String, Object>> rows = h.readAllRowsByIntId("users");
            assertEquals(2, rows.size());
            assertEquals("alice", rows.get(1).get("name"));
            assertNull(rows.get(1).get("age"));
            assertNull(rows.get(1).get("score"));
            assertEquals("bob", rows.get(2).get("name"));
            assertEquals(30, rows.get(2).get("age"));
            assertEquals(new BigDecimal("99.50"), rows.get(2).get("score"));
        } finally {
            h.close();
        }
    }

    @Test
    void renameColumnMustPreserveFieldIdAndMapHistoricalRowsToNewName() throws Throwable {
        Harness h =
                new Harness(tempDir.resolve("wh-rename"), PaimonIncompatibleDdlPolicy.FAIL, null);
        try {
            TapTable table = baseTable("customers");
            h.registerTable(table);
            h.createTable(table);

            int originalNameFieldId = findField(h.loadTable("customers").schema(), "name").id();
            h.insert(table, mapOf("id", 1, "name", "alice", "qty", 10), "lane-1");

            // Rename name -> full_name (drains buffered row 1 first)
            table.getNameFieldMap().remove("name");
            table.add(new TapField("full_name", "VARCHAR(50)"));
            TapAlterFieldNameEvent renameEvent =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "full_name"));
            renameEvent.setTableId("customers");
            h.functions.getAlterFieldNameFunction().alterFieldName(h.context, renameEvent);

            TableSchema evolved = h.loadTable("customers").schema();
            assertEquals(originalNameFieldId, findField(evolved, "full_name").id());

            h.insert(table, mapOf("id", 2, "full_name", "bob", "qty", 20), "lane-1");
            h.afterInitialSync(table);

            Map<Integer, Map<String, Object>> rows = h.readAllRowsByIntId("customers");
            assertEquals(2, rows.size());
            assertEquals("alice", rows.get(1).get("full_name"));
            assertEquals("bob", rows.get(2).get("full_name"));
        } finally {
            h.close();
        }
    }

    @Test
    void alterAttributesMustWidenTypesAvoidSupersetTruncationAndWarnOnlyOnPkChange()
            throws Throwable {
        Harness h =
                new Harness(tempDir.resolve("wh-alter"), PaimonIncompatibleDdlPolicy.FAIL, null);
        try {
            TapTable table = new TapTable("orders");
            TapField id = new TapField("id", "INT");
            id.setPrimaryKey(true);
            id.setPrimaryKeyPos(1);
            id.setNullable(false);
            TapField qty = new TapField("qty", "INT");
            qty.setNullable(false);
            TapField note = new TapField("note", "VARCHAR(50)");
            TapField price = new TapField("price", "DECIMAL(10, 2)");
            table.add(id);
            table.add(qty);
            table.add(note);
            table.add(price);

            h.registerTable(table);
            h.createTable(table);

            String fortyChars = "1234567890123456789012345678901234567890";
            h.insert(
                    table,
                    mapOf("id", 1, "qty", 100, "note", fortyChars, "price", new BigDecimal("12345678.90")),
                    "lane-1");

            // 1. Compound alter on qty (with raw MySQL before string!)
            TapAlterFieldAttributesEvent alterQty =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("qty")
                            .dataType(new ValueChange<>("int(11) unsigned", "BIGINT"))
                            .nullable(new ValueChange<>(false, true))
                            .comment(new ValueChange<>(null, "quantity"))
                            .defaultChange(new ValueChange<>(null, 0))
                            .primaryChange(new ValueChange<>(null, 2));
            alterQty.setTableId("orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, alterQty);

            // 2. Variable-length shrink VARCHAR(50) -> VARCHAR(20) must be SUPERSET_NOOP (no truncation!)
            long schemaIdBeforeShrink = h.loadTable("orders").schema().id();
            TapAlterFieldAttributesEvent shrinkNote =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("note")
                            .dataType(new ValueChange<>("varchar(50)", "VARCHAR(20)"));
            shrinkNote.setTableId("orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, shrinkNote);
            assertEquals(schemaIdBeforeShrink, h.loadTable("orders").schema().id());

            // 3. Widen note VARCHAR(50) -> VARCHAR(100) and price DECIMAL(10,2) -> DECIMAL(18,4)
            TapAlterFieldAttributesEvent widenNote =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("note")
                            .dataType(new ValueChange<>("varchar(50)", "VARCHAR(100)"));
            widenNote.setTableId("orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widenNote);

            TapAlterFieldAttributesEvent widenPrice =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("price")
                            .dataType(new ValueChange<>("decimal(10,2)", "DECIMAL(18, 4)"));
            widenPrice.setTableId("orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widenPrice);

            // 4. Primary-key-only change must NOT fail and must NOT bump schemaId
            long schemaIdBeforePk = h.loadTable("orders").schema().id();
            TapAlterFieldAttributesEvent pkOnly =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("note")
                            .primaryChange(new ValueChange<>(null, 2));
            pkOnly.setTableId("orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, pkOnly);
            assertEquals(schemaIdBeforePk, h.loadTable("orders").schema().id());

            // Write new rows using widened types and relaxed nullability
            h.insert(
                    table,
                    mapOf(
                            "id",
                            2,
                            "qty",
                            3_000_000_000L,
                            "note",
                            "short",
                            "price",
                            new BigDecimal("12345678901234.5678")),
                    "lane-1");
            h.insert(
                    table,
                    mapOf("id", 3, "qty", null, "note", "nullable-ok", "price", new BigDecimal("0.0001")),
                    "lane-1");
            h.afterInitialSync(table);

            Map<Integer, Map<String, Object>> rows = h.readAllRowsByIntId("orders");
            assertEquals(3, rows.size());
            assertEquals(100L, rows.get(1).get("qty"));
            assertEquals(fortyChars, rows.get(1).get("note"));
            assertEquals(new BigDecimal("12345678.9000"), rows.get(1).get("price"));
            assertEquals(3_000_000_000L, rows.get(2).get("qty"));
            assertEquals(new BigDecimal("12345678901234.5678"), rows.get(2).get("price"));
            assertNull(rows.get(3).get("qty"));
        } finally {
            h.close();
        }
    }

    @Test
    void replayIdempotencyMustSurviveMultiStepAddAlterAndRenameReplays() throws Throwable {
        Harness h =
                new Harness(tempDir.resolve("wh-replay"), PaimonIncompatibleDdlPolicy.FAIL, null);
        try {
            TapTable table = baseTable("events");
            h.registerTable(table);
            h.createTable(table);

            // Step 1: ADD c INT
            TapNewFieldEvent addC = new TapNewFieldEvent().field(new TapField("c", "INT"));
            addC.setTableId("events");
            h.functions.getNewFieldFunction().newField(h.context, addC);

            // Step 2: ALTER c BIGINT
            TapAlterFieldAttributesEvent widenC =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("c")
                            .dataType(new ValueChange<>("int", "BIGINT"));
            widenC.setTableId("events");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widenC);

            // Step 3: RENAME name -> label
            table.getNameFieldMap().remove("name");
            table.add(new TapField("label", "VARCHAR(50)"));
            TapAlterFieldNameEvent rename =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("name", "label"));
            rename.setTableId("events");
            h.functions.getAlterFieldNameFunction().alterFieldName(h.context, rename);

            long schemaIdAfterApply = h.loadTable("events").schema().id();

            // Simulate crash recovery replay of all three DDL events in order
            h.functions.getNewFieldFunction().newField(h.context, addC);
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widenC);
            h.functions.getAlterFieldNameFunction().alterFieldName(h.context, rename);

            assertEquals(schemaIdAfterApply, h.loadTable("events").schema().id());

            // Conflicting replay (ADD c STRING vs existing BIGINT) must fail under FAIL policy
            TapNewFieldEvent conflictingAdd =
                    new TapNewFieldEvent().field(new TapField("c", "STRING"));
            conflictingAdd.setTableId("events");
            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () -> h.functions.getNewFieldFunction().newField(h.context, conflictingAdd));
            assertEquals("ADD_COLUMN_TYPE_CONFLICT", ex.reasonCode());
        } finally {
            assertThrows(PaimonSchemaEvolutionException.class, h::close);
        }
    }

    @Test
    void incompatibleDdlPolicyMustHonorNodeDefaultAndPerTableOverride() throws Throwable {
        Map<String, DataMap> tableNodeConfig = new HashMap<>();
        DataMap skipOverride = new DataMap();
        skipOverride.put("incompatibleDdlPolicy", "SKIP");
        tableNodeConfig.put("orders_skip", skipOverride);

        Harness h =
                new Harness(
                        tempDir.resolve("wh-policy"),
                        PaimonIncompatibleDdlPolicy.FAIL,
                        tableNodeConfig);
        try {
            TapTable skipTable = baseTable("orders_skip");
            TapTable failTable = baseTable("orders_fail");
            h.registerTable(skipTable);
            h.registerTable(failTable);
            h.createTable(skipTable);
            h.createTable(failTable);

            // On orders_skip (SKIP override): incompatible STRING -> INT skipped, comment applied, DML continues
            TapAlterFieldAttributesEvent skipAlter =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("name")
                            .dataType(new ValueChange<>("varchar(50)", "INT"))
                            .comment(new ValueChange<>(null, "kept string"));
            skipAlter.setTableId("orders_skip");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, skipAlter);

            DataField skipNameField = findField(h.loadTable("orders_skip").schema(), "name");
            assertEquals(DataTypes.VARCHAR(50), skipNameField.type());
            assertEquals("kept string", skipNameField.description());

            h.insert(skipTable, mapOf("id", 1, "name", 42, "qty", 5), "lane-1");
            h.afterInitialSync(skipTable);
            assertEquals("42", h.readAllRowsByIntId("orders_skip").get(1).get("name"));

            // On orders_fail (node default FAIL): entire compound event rejected atomically
            long failSchemaIdBefore = h.loadTable("orders_fail").schema().id();
            TapAlterFieldAttributesEvent failAlter =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("name")
                            .dataType(new ValueChange<>("varchar(50)", "INT"))
                            .comment(new ValueChange<>(null, "must not apply"));
            failAlter.setTableId("orders_fail");
            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () ->
                                    h.functions
                                            .getAlterFieldAttributesFunction()
                                            .alterFieldAttributes(h.context, failAlter));
            assertEquals("INCOMPATIBLE_TYPE_CHANGE", ex.reasonCode());
            assertEquals(failSchemaIdBefore, h.loadTable("orders_fail").schema().id());
            assertNull(findField(h.loadTable("orders_fail").schema(), "name").description());
        } finally {
            assertThrows(PaimonSchemaEvolutionException.class, h::close);
        }
    }

    private static TapTable baseTable(String name) {
        TapTable table = new TapTable(name);
        TapField id = new TapField("id", "INT");
        id.setPrimaryKey(true);
        id.setPrimaryKeyPos(1);
        id.setNullable(false);
        table.add(id);
        table.add(new TapField("name", "VARCHAR(50)"));
        table.add(new TapField("qty", "INT"));
        return table;
    }

    private static Map<String, Object> mapOf(Object... pairs) {
        Map<String, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < pairs.length; i += 2) {
            map.put((String) pairs[i], pairs[i + 1]);
        }
        return map;
    }

    private static DataField findField(TableSchema schema, String name) {
        for (DataField field : schema.fields()) {
            if (field.name().equals(name)) {
                return field;
            }
        }
        throw new AssertionError("Field not found: " + name);
    }

    static final class Harness implements AutoCloseable {
        final Path warehouse;
        final PaimonConnector connector;
        final ConnectorFunctions functions;
        final TapConnectorContext context;
        final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        final List<TapCallbackOffset> callbacks = new ArrayList<>();

        @SuppressWarnings("unchecked")
        Harness(
                Path warehouse,
                PaimonIncompatibleDdlPolicy nodePolicy,
                Map<String, DataMap> tableNodeConfig)
                throws Throwable {
            this.warehouse = warehouse;
            this.connector = new PaimonConnector();
            this.functions = new ConnectorFunctions();
            this.connector.registerCapabilities(this.functions, TapCodecsRegistry.create());

            DataMap connCfg = new DataMap();
            connCfg.put("warehouse", warehouse.toAbsolutePath().toString());
            connCfg.put("storageType", "local");
            connCfg.put("database", "default");

            DataMap nodeCfg = new DataMap();
            nodeCfg.put("bucketMode", "dynamic");
            nodeCfg.put("batchAccumulationSize", 10_000);
            nodeCfg.put("commitIntervalMs", 60_000);
            nodeCfg.put("enableAsyncCommit", false);
            nodeCfg.put("enableAutoCompaction", false);
            nodeCfg.put("incompatibleDdlPolicy", nodePolicy.name());

            KVMap<Object> stateMap = inMemoryStateMap();
            KVReadOnlyMap<TapTable> tableMap = mock(KVReadOnlyMap.class);
            when(tableMap.get(anyString())).thenAnswer(inv -> tables.get(inv.getArgument(0)));

            this.context = mock(TapConnectorContext.class);
            when(this.context.getConnectionConfig()).thenReturn(connCfg);
            when(this.context.getNodeConfig()).thenReturn(nodeCfg);
            when(this.context.getTableNodeConfig()).thenReturn(tableNodeConfig);
            when(this.context.getLog()).thenReturn(mock(Log.class));
            when(this.context.getStateMap()).thenReturn(stateMap);
            when(this.context.getTableMap()).thenReturn(tableMap);
            when(this.context.getFlushOffsetCallback())
                    .thenReturn(offset -> callbacks.add((TapCallbackOffset) offset));

            this.connector.onStart(this.context);
        }

        void registerTable(TapTable table) {
            tables.put(table.getName(), table);
        }

        void createTable(TapTable table) throws Throwable {
            TapCreateTableEvent event = new TapCreateTableEvent().table(table);
            event.setTableId(table.getName());
            functions.getCreateTableV2Function().createTable(context, event);
        }

        void insert(TapTable table, Map<String, Object> after, String lane) throws Throwable {
            TapInsertRecordEvent event =
                    new TapInsertRecordEvent().init().table(table.getName()).after(after);
            event.setReferenceTime(System.currentTimeMillis());
            event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
            event.addInfo(TapCallbackOffset.KEY_NODE_IDS, Collections.singletonList(lane));
            event.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, table.getName() + "-" + after.get("id"));
            event.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, System.currentTimeMillis());
            functions
                    .getWriteRecordFunction()
                    .writeRecord(context, Collections.singletonList(event), table, result -> { });
        }

        void heartbeat(String offset, String lane, long sourceTime) throws Throwable {
            HeartbeatEvent hb = new HeartbeatEvent().init().referenceTime(sourceTime);
            hb.addInfo(TapCallbackOffset.KEY_SYNC_STAGE, "CDC");
            hb.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, offset);
            hb.addInfo(TapCallbackOffset.KEY_NODE_IDS, Collections.singletonList(lane));
            hb.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, sourceTime);
            functions.getProcessControlFunction().processControl(context, hb);
        }

        void afterInitialSync(TapTable table) throws Throwable {
            functions.getAfterInitialSyncFunction().afterInitialSync(context, table);
        }

        FileStoreTable loadTable(String tableName) throws Exception {
            Options options = new Options();
            options.set("warehouse", "file://" + warehouse.toAbsolutePath());
            try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                return (FileStoreTable) catalog.getTable(Identifier.create("default", tableName));
            }
        }

        Map<Integer, Map<String, Object>> readAllRowsByIntId(String tableName) throws Exception {
            FileStoreTable table = loadTable(tableName);
            List<DataField> fields = table.schema().fields();
            ReadBuilder rb = table.newReadBuilder();
            Map<Integer, Map<String, Object>> out = new LinkedHashMap<>();
            try (RecordReader<InternalRow> reader =
                    rb.newRead().createReader(rb.newScan().plan())) {
                reader.forEachRemaining(
                        row -> {
                            Map<String, Object> map = new LinkedHashMap<>();
                            for (int i = 0; i < fields.size(); i++) {
                                DataField f = fields.get(i);
                                if (row.isNullAt(i)) {
                                    map.put(f.name(), null);
                                } else {
                                    map.put(f.name(), extract(row, i, f));
                                }
                            }
                            out.put((Integer) map.get("id"), map);
                        });
            }
            return out;
        }

        private static Object extract(InternalRow row, int pos, DataField field) {
            switch (field.type().getTypeRoot()) {
                case INTEGER:
                    return row.getInt(pos);
                case BIGINT:
                    return row.getLong(pos);
                case VARCHAR:
                case CHAR:
                    return row.getString(pos).toString();
                case DECIMAL:
                    org.apache.paimon.types.DecimalType dt =
                            (org.apache.paimon.types.DecimalType) field.type();
                    Decimal d = row.getDecimal(pos, dt.getPrecision(), dt.getScale());
                    return d == null ? null : d.toBigDecimal();
                default:
                    throw new IllegalStateException("Unexpected test type: " + field.type());
            }
        }

        @SuppressWarnings("unchecked")
        private static KVMap<Object> inMemoryStateMap() {
            Map<String, Object> backing = new ConcurrentHashMap<>();
            KVMap<Object> kv = mock(KVMap.class);
            when(kv.get(anyString())).thenAnswer(inv -> backing.get(inv.getArgument(0)));
            when(kv.putIfAbsent(anyString(), any()))
                    .thenAnswer(inv -> backing.putIfAbsent(inv.getArgument(0), inv.getArgument(1)));
            doAnswer(
                            inv -> {
                                backing.put(inv.getArgument(0), inv.getArgument(1));
                                return null;
                            })
                    .when(kv)
                    .put(anyString(), any());
            return kv;
        }

        @Override
        public void close() throws Exception {
            try {
                connector.onStop(context);
            } catch (Throwable t) {
                if (t instanceof Exception) {
                    throw (Exception) t;
                }
                throw new RuntimeException(t);
            }
        }
    }
}

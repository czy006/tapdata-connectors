package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.TapCallbackOffset;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.DataMap;
import io.tapdata.entity.utils.cache.KVMap;
import io.tapdata.entity.utils.cache.KVReadOnlyMap;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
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

class PaimonSchemaEvolutionBucketAndHashKeyIntegrationTest {

    @TempDir
    Path tempDir;

    @Test
    void allFiveBucketModesMustEvolveCleanlyAcrossWriteDdlWriteAndReadBack() throws Throwable {
        // 1. HASH_FIXED (primary-key fixed bucket)
        verifyMode(
                "wh-hash-fixed-pk",
                "t_fixed_pk",
                "fixed",
                4,
                null,
                Collections.emptyList(),
                true,
                BucketMode.HASH_FIXED,
                true);

        // 2. HASH_FIXED (append-only fixed bucket with explicit bucket-key)
        verifyMode(
                "wh-hash-fixed-append",
                "t_fixed_append",
                "fixed",
                4,
                null,
                Collections.singletonList(prop(CoreOptions.BUCKET_KEY.key(), "id")),
                false,
                BucketMode.HASH_FIXED,
                true);

        // 3. HASH_DYNAMIC (primary-key dynamic bucket)
        verifyMode(
                "wh-hash-dynamic",
                "t_hash_dyn",
                "dynamic",
                1,
                null,
                Collections.emptyList(),
                true,
                BucketMode.HASH_DYNAMIC,
                true);

        // 4. KEY_DYNAMIC (cross-partition primary-key dynamic bucket using RocksDB GlobalIndexAssigner)
        verifyMode(
                "wh-key-dynamic",
                "t_key_dyn",
                "dynamic",
                1,
                Collections.singletonList("pt"),
                Collections.emptyList(),
                true,
                BucketMode.KEY_DYNAMIC,
                true);

        // 5. POSTPONE_MODE (virtual bucket -2; verify snapshot creation + schema evolution)
        verifyMode(
                "wh-postpone",
                "t_postpone",
                "postpone",
                1,
                null,
                Collections.emptyList(),
                true,
                BucketMode.POSTPONE_MODE,
                false);

        // 6. BUCKET_UNAWARE (append-only dynamic bucket)
        verifyMode(
                "wh-unaware",
                "t_unaware",
                "dynamic",
                1,
                null,
                Collections.emptyList(),
                false,
                BucketMode.BUCKET_UNAWARE,
                true);
    }

    @Test
    void appendOnlyFixedBucketKeyAlterAndRenameMustBeBlockedBeforePaimon132() throws Throwable {
        Path wh = tempDir.resolve("wh-bucket-key-guard");
        List<LinkedHashMap<String, String>> props =
                Collections.singletonList(prop(CoreOptions.BUCKET_KEY.key(), "user_id"));

        try (BucketHarness h =
                new BucketHarness(
                        wh,
                        "fixed",
                        4,
                        null,
                        props,
                        false,
                        PaimonIncompatibleDdlPolicy.FAIL)) {
            TapTable table = new TapTable("append_bucketed");
            table.add(new TapField("user_id", "INT"));
            table.add(new TapField("note", "VARCHAR(50)"));
            h.registerTable(table);
            h.createTable(table);

            assertEquals(BucketMode.HASH_FIXED, h.loadTable("append_bucketed").bucketMode());

            TapAlterFieldAttributesEvent alterBucketKey =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("user_id")
                            .dataType(new ValueChange<>("int", "BIGINT"));
            alterBucketKey.setTableId("append_bucketed");

            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () ->
                                    h.functions
                                            .getAlterFieldAttributesFunction()
                                            .alterFieldAttributes(h.context, alterBucketKey));
            assertEquals("ALTER_BUCKET_KEY_TYPE_UNSUPPORTED", ex.reasonCode());
            assertThrows(PaimonSchemaEvolutionException.class, h::close);
        }

        // Re-open with SKIP policy: rename & type change on bucket-key are skipped without altering schema
        try (BucketHarness hSkip =
                new BucketHarness(
                        wh,
                        "fixed",
                        4,
                        null,
                        props,
                        false,
                        PaimonIncompatibleDdlPolicy.SKIP)) {
            long schemaIdBefore = hSkip.loadTable("append_bucketed").schema().id();
            TapAlterFieldNameEvent renameBucketKey =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("user_id", "uid"));
            renameBucketKey.setTableId("append_bucketed");
            hSkip.functions.getAlterFieldNameFunction().alterFieldName(hSkip.context, renameBucketKey);
            assertEquals(schemaIdBefore, hSkip.loadTable("append_bucketed").schema().id());
        }
    }

    @Test
    void syntheticHashKeyTableMustAllowNonKeyEvolutionAndBlockSourcePrimaryKeyChanges()
            throws Throwable {
        Path wh = tempDir.resolve("wh-hash-key");
        try (BucketHarness h =
                new BucketHarness(
                        wh,
                        "dynamic",
                        1,
                        null,
                        Collections.emptyList(),
                        true,
                        PaimonIncompatibleDdlPolicy.FAIL)) {
            TapTable table = widePrimaryKeyTable("wide_orders");
            h.registerTable(table);
            h.createTable(table);

            FileStoreTable created = h.loadTable("wide_orders");
            assertEquals(Collections.singletonList("_hash_key"), created.primaryKeys());

            Map<String, Object> row1 = wideRow(1, "v1", 10);
            h.insert(table, row1, "lane-1");

            // Non-key ADD, RENAME, and ALTER must succeed and keep _hash_key identity intact
            TapField extra = new TapField("extra", "INT");
            table.add(extra);
            TapNewFieldEvent add = new TapNewFieldEvent().field(extra);
            add.setTableId("wide_orders");
            h.functions.getNewFieldFunction().newField(h.context, add);

            table.getNameFieldMap().remove("note");
            table.add(new TapField("memo", "VARCHAR(50)"));
            TapAlterFieldNameEvent rename =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("note", "memo"));
            rename.setTableId("wide_orders");
            h.functions.getAlterFieldNameFunction().alterFieldName(h.context, rename);

            TapAlterFieldAttributesEvent widenQty =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("qty")
                            .dataType(new ValueChange<>("int", "BIGINT"));
            widenQty.setTableId("wide_orders");
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widenQty);

            // Update existing synthetic-key row with evolved columns -> must merge onto same _hash_key
            Map<String, Object> updated = new LinkedHashMap<>();
            for (int i = 1; i <= 6; i++) {
                updated.put("k" + i, i);
            }
            updated.put("memo", "v1-updated");
            updated.put("qty", 5_000_000_000L);
            updated.put("extra", 77);
            h.update(table, updated, "lane-1");
            h.afterInitialSync(table);

            List<Map<String, Object>> rows = h.readAllRows("wide_orders");
            assertEquals(1, rows.size(), "UPDATE after DDL must deduplicate onto same _hash_key");
            assertEquals("v1-updated", rows.get(0).get("memo"));
            assertEquals(5_000_000_000L, rows.get(0).get("qty"));
            assertEquals(77, rows.get(0).get("extra"));

            // Mirror real TapData Engine order (HazelcastTargetPdkBaseNode:1124 / DDLSchemaHandler:89-100):
            // tapTable ALREADY has k3 replaced by z3 BEFORE alterFieldName is invoked.
            TapField renamedSourcePk = table.getNameFieldMap().remove("k3");
            renamedSourcePk.setName("z3");
            table.getNameFieldMap().put("z3", renamedSourcePk);

            TapAlterFieldNameEvent renameSourcePk =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("k3", "z3"));
            renameSourcePk.setTableId("wide_orders");
            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () ->
                                    h.functions
                                            .getAlterFieldNameFunction()
                                            .alterFieldName(h.context, renameSourcePk));
            assertEquals("RENAME_HASH_KEY_SOURCE_UNSUPPORTED", ex.reasonCode());
            assertThrows(PaimonSchemaEvolutionException.class, h::close);
        }

        // Also verify fresh service restart (empty primaryKeyMap cache) with post-rename TapTable!
        try (BucketHarness hFresh =
                new BucketHarness(
                        wh,
                        "dynamic",
                        1,
                        null,
                        Collections.emptyList(),
                        true,
                        PaimonIncompatibleDdlPolicy.FAIL)) {
            TapTable postRenameTable = widePrimaryKeyTable("wide_orders");
            TapField renamedPk = postRenameTable.getNameFieldMap().remove("k3");
            renamedPk.setName("z3");
            postRenameTable.getNameFieldMap().put("z3", renamedPk);
            hFresh.registerTable(postRenameTable);

            TapAlterFieldNameEvent renameSourcePk =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("k3", "z3"));
            renameSourcePk.setTableId("wide_orders");
            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () ->
                                    hFresh.functions
                                            .getAlterFieldNameFunction()
                                            .alterFieldName(hFresh.context, renameSourcePk));
            assertEquals("RENAME_HASH_KEY_SOURCE_UNSUPPORTED", ex.reasonCode());
            assertThrows(PaimonSchemaEvolutionException.class, hFresh::close);
        }
    }

    @Test
    void specialOptionFieldsRowKindAndRecordLevelTimeMustBeGuardedAgainstUnsafeRenameAndType()
            throws Throwable {
        Path wh = tempDir.resolve("wh-special-options");
        List<LinkedHashMap<String, String>> props = new ArrayList<>();
        props.add(prop(CoreOptions.ROWKIND_FIELD.key(), "op_kind"));
        props.add(prop(CoreOptions.RECORD_LEVEL_TIME_FIELD.key(), "event_ts"));
        props.add(prop(CoreOptions.RECORD_LEVEL_EXPIRE_TIME.key(), "1h"));

        try (BucketHarness h =
                new BucketHarness(
                        wh, "dynamic", 1, null, props, false, PaimonIncompatibleDdlPolicy.FAIL)) {
            TapTable table = new TapTable("audit_events");
            TapField id = new TapField("id", "INT").primaryKeyPos(1);
            id.setNullable(false);
            table.add(id);
            table.add(new TapField("op_kind", "STRING"));
            table.add(new TapField("event_ts", "BIGINT"));
            h.registerTable(table);
            h.createTable(table);

            TapAlterFieldNameEvent renameRowKind =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("op_kind", "op2"));
            renameRowKind.setTableId("audit_events");
            PaimonSchemaEvolutionException ex =
                    assertThrows(
                            PaimonSchemaEvolutionException.class,
                            () ->
                                    h.functions
                                            .getAlterFieldNameFunction()
                                            .alterFieldName(h.context, renameRowKind));
            assertEquals("RENAME_SPECIAL_OPTION_FIELD_UNSUPPORTED", ex.reasonCode());
            assertThrows(PaimonSchemaEvolutionException.class, h::close);
        }

        // Under SKIP policy, invalid type change on record-level.time-field (BIGINT -> STRING) is skipped safely
        try (BucketHarness hSkip =
                new BucketHarness(
                        wh, "dynamic", 1, null, props, false, PaimonIncompatibleDdlPolicy.SKIP)) {
            long beforeSchemaId = hSkip.loadTable("audit_events").schema().id();
            TapAlterFieldAttributesEvent invalidTimeType =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("event_ts")
                            .dataType(new ValueChange<>("bigint", "STRING"));
            invalidTimeType.setTableId("audit_events");
            hSkip.functions
                    .getAlterFieldAttributesFunction()
                    .alterFieldAttributes(hSkip.context, invalidTimeType);
            assertEquals(beforeSchemaId, hSkip.loadTable("audit_events").schema().id());
        }
    }

    private void verifyMode(
            String warehouseDir,
            String tableName,
            String bucketMode,
            int bucketCount,
            List<String> partitionKeys,
            List<LinkedHashMap<String, String>> tableProperties,
            boolean withPrimaryKey,
            BucketMode expectedMode,
            boolean verifyBatchScanRows)
            throws Throwable {
        try (BucketHarness h =
                new BucketHarness(
                        tempDir.resolve(warehouseDir),
                        bucketMode,
                        bucketCount,
                        partitionKeys,
                        tableProperties,
                        false,
                        PaimonIncompatibleDdlPolicy.FAIL)) {
            TapTable table = new TapTable(tableName);
            TapField id = new TapField("id", "INT");
            if (withPrimaryKey) {
                id.primaryKeyPos(1);
                id.setNullable(false);
            }
            table.add(id);
            if (partitionKeys != null && partitionKeys.contains("pt")) {
                TapField pt = new TapField("pt", "STRING");
                pt.setNullable(false);
                table.add(pt);
            }
            table.add(new TapField("note", "VARCHAR(50)"));
            table.add(new TapField("qty", "INT"));

            h.registerTable(table);
            h.createTable(table);
            assertEquals(expectedMode, h.loadTable(tableName).bucketMode());

            Map<String, Object> row1 = new LinkedHashMap<>();
            row1.put("id", 1);
            if (partitionKeys != null && partitionKeys.contains("pt")) {
                row1.put("pt", "p1");
            }
            row1.put("note", "first");
            row1.put("qty", 10);
            h.insert(table, row1, "lane-1");

            // ADD + RENAME + ALTER
            TapField extra = new TapField("extra", "INT");
            table.add(extra);
            TapNewFieldEvent add = new TapNewFieldEvent().field(extra);
            add.setTableId(tableName);
            h.functions.getNewFieldFunction().newField(h.context, add);

            table.getNameFieldMap().remove("note");
            table.add(new TapField("memo", "VARCHAR(50)"));
            TapAlterFieldNameEvent rename =
                    new TapAlterFieldNameEvent().nameChange(new ValueChange<>("note", "memo"));
            rename.setTableId(tableName);
            h.functions.getAlterFieldNameFunction().alterFieldName(h.context, rename);

            TapAlterFieldAttributesEvent widen =
                    new TapAlterFieldAttributesEvent()
                            .fieldName("qty")
                            .dataType(new ValueChange<>("int", "BIGINT"));
            widen.setTableId(tableName);
            h.functions.getAlterFieldAttributesFunction().alterFieldAttributes(h.context, widen);

            Map<String, Object> row2 = new LinkedHashMap<>();
            row2.put("id", 2);
            if (partitionKeys != null && partitionKeys.contains("pt")) {
                row2.put("pt", "p2");
            }
            row2.put("memo", "second");
            row2.put("qty", 3_000_000_000L);
            row2.put("extra", 99);
            h.insert(table, row2, "lane-1");
            h.afterInitialSync(table);

            FileStoreTable evolved = h.loadTable(tableName);
            assertEquals(3L, evolved.schema().id());
            assertNotNull(evolved.snapshotManager().latestSnapshotIdFromFileSystem());
            assertEquals(DataTypes.BIGINT(), findField(evolved, "qty").type());

            if (verifyBatchScanRows) {
                List<Map<String, Object>> rows = h.readAllRows(tableName);
                assertEquals(2, rows.size(), "Mode " + expectedMode + " must read back both rows");
                Map<Integer, Map<String, Object>> byId = new LinkedHashMap<>();
                for (Map<String, Object> row : rows) {
                    byId.put((Integer) row.get("id"), row);
                }
                assertEquals("first", byId.get(1).get("memo"));
                assertEquals(10L, byId.get(1).get("qty"));
                assertNull(byId.get(1).get("extra"));
                assertEquals("second", byId.get(2).get("memo"));
                assertEquals(3_000_000_000L, byId.get(2).get("qty"));
                assertEquals(99, byId.get(2).get("extra"));
            }
        }
    }

    private static TapTable widePrimaryKeyTable(String name) {
        TapTable table = new TapTable(name);
        for (int i = 1; i <= 6; i++) {
            TapField pk = new TapField("k" + i, "INT").primaryKeyPos(i);
            pk.setNullable(false);
            table.add(pk);
        }
        table.add(new TapField("note", "VARCHAR(50)"));
        table.add(new TapField("qty", "INT"));
        return table;
    }

    private static Map<String, Object> wideRow(int base, String note, int qty) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 1; i <= 6; i++) {
            row.put("k" + i, base - 1 + i);
        }
        row.put("note", note);
        row.put("qty", qty);
        return row;
    }

    private static LinkedHashMap<String, String> prop(String key, String value) {
        LinkedHashMap<String, String> map = new LinkedHashMap<>();
        map.put("propKey", key);
        map.put("propValue", value);
        return map;
    }

    private static DataField findField(FileStoreTable table, String name) {
        for (DataField f : table.schema().fields()) {
            if (f.name().equals(name)) {
                return f;
            }
        }
        throw new AssertionError("Field not found: " + name);
    }

    private static final class BucketHarness implements AutoCloseable {
        final Path warehouse;
        final PaimonConnector connector;
        final ConnectorFunctions functions;
        final TapConnectorContext context;
        final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        private boolean closed;

        @SuppressWarnings("unchecked")
        BucketHarness(
                Path warehouse,
                String bucketMode,
                int bucketCount,
                List<String> partitionKeys,
                List<LinkedHashMap<String, String>> tableProperties,
                boolean hashKey,
                PaimonIncompatibleDdlPolicy policy)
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
            nodeCfg.put("bucketMode", bucketMode);
            nodeCfg.put("bucketCount", bucketCount);
            nodeCfg.put("hashKey", hashKey);
            if (partitionKeys != null && !partitionKeys.isEmpty()) {
                nodeCfg.put("partitionKey", partitionKeys);
            }
            if (tableProperties != null && !tableProperties.isEmpty()) {
                nodeCfg.put("tableProperties", tableProperties);
            }
            nodeCfg.put("batchAccumulationSize", 10_000);
            nodeCfg.put("commitIntervalMs", 60_000);
            nodeCfg.put("enableAsyncCommit", false);
            nodeCfg.put("enableAutoCompaction", false);
            nodeCfg.put("incompatibleDdlPolicy", policy.name());

            KVMap<Object> stateMap = inMemoryStateMap();
            KVReadOnlyMap<TapTable> tableMap = mock(KVReadOnlyMap.class);
            when(tableMap.get(anyString())).thenAnswer(inv -> tables.get(inv.getArgument(0)));

            this.context = mock(TapConnectorContext.class);
            when(this.context.getConnectionConfig()).thenReturn(connCfg);
            when(this.context.getNodeConfig()).thenReturn(nodeCfg);
            when(this.context.getTableNodeConfig()).thenReturn(null);
            when(this.context.getLog()).thenReturn(mock(Log.class));
            when(this.context.getStateMap()).thenReturn(stateMap);
            when(this.context.getTableMap()).thenReturn(tableMap);
            when(this.context.getFlushOffsetCallback()).thenReturn(offset -> { });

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
            event.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, table.getName() + "-ins");
            event.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, System.currentTimeMillis());
            functions
                    .getWriteRecordFunction()
                    .writeRecord(context, Collections.singletonList(event), table, r -> { });
        }

        void update(TapTable table, Map<String, Object> after, String lane) throws Throwable {
            TapUpdateRecordEvent event =
                    new TapUpdateRecordEvent().init().table(table.getName()).after(after);
            event.setReferenceTime(System.currentTimeMillis());
            event.addInfo(TapRecordEvent.INFO_KEY_SYNC_STAGE, "CDC");
            event.addInfo(TapCallbackOffset.KEY_NODE_IDS, Collections.singletonList(lane));
            event.addInfo(TapCallbackOffset.KEY_STREAM_OFFSET, table.getName() + "-upd");
            event.addInfo(TapCallbackOffset.KEY_SOURCE_TIME, System.currentTimeMillis());
            functions
                    .getWriteRecordFunction()
                    .writeRecord(context, Collections.singletonList(event), table, r -> { });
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

        List<Map<String, Object>> readAllRows(String tableName) throws Exception {
            FileStoreTable table = loadTable(tableName);
            List<DataField> fields = table.schema().fields();
            ReadBuilder rb = table.newReadBuilder();
            List<Map<String, Object>> out = new ArrayList<>();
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
                                    switch (f.type().getTypeRoot()) {
                                        case INTEGER:
                                            map.put(f.name(), row.getInt(i));
                                            break;
                                        case BIGINT:
                                            map.put(f.name(), row.getLong(i));
                                            break;
                                        case VARCHAR:
                                        case CHAR:
                                            map.put(f.name(), row.getString(i).toString());
                                            break;
                                        default:
                                            throw new IllegalStateException("Unexpected type: " + f.type());
                                    }
                                }
                            }
                            out.add(map);
                        });
            }
            return out;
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
            if (closed) {
                return;
            }
            closed = true;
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

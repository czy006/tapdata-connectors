package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.PaimonConnector;
import io.tapdata.connector.paimon.config.PaimonConfig;
import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.connector.paimon.service.PaimonService;
import io.tapdata.connector.paimon.write.PaimonTableCommitter;
import io.tapdata.connector.paimon.write.PaimonTableWriteContext;
import io.tapdata.connector.paimon.write.bucket.PaimonBucketWriterStrategy;
import io.tapdata.entity.codec.TapCodecsRegistry;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.entity.Capability;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaimonConnectorSchemaEvolutionCapabilitiesTest {

    @Test
    void registerCapabilitiesMustExposeOnlyTheThreeFieldDdlFunctionsAndNotDropField() {
        PaimonConnector connector = new PaimonConnector();
        ConnectorFunctions functions = new ConnectorFunctions();
        TapCodecsRegistry registry = TapCodecsRegistry.create();

        connector.registerCapabilities(functions, registry);

        assertNotNull(functions.getNewFieldFunction(), "NewFieldFunction must be registered");
        assertNotNull(
                functions.getAlterFieldNameFunction(), "AlterFieldNameFunction must be registered");
        assertNotNull(
                functions.getAlterFieldAttributesFunction(),
                "AlterFieldAttributesFunction must be registered");
        assertNull(
                functions.getDropFieldFunction(),
                "DropFieldFunction must NOT be registered in V1");

        Set<String> capabilityIds =
                functions.getCapabilities().stream()
                        .map(Capability::getId)
                        .collect(Collectors.toSet());
        assertTrue(capabilityIds.contains("new_field_function"));
        assertTrue(capabilityIds.contains("alter_field_name_function"));
        assertTrue(capabilityIds.contains("alter_field_attributes_function"));
        assertFalse(capabilityIds.contains("drop_field_function"));
    }

    @Test
    void serviceHostMustNotCloseActiveWriterOnSkipOrFailAndMustAbortOnIncompleteCleanup()
            throws Exception {
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse("/tmp/paimon-host-unit");
        config.setStorageType("local");
        config.setDatabase("default");
        config.setIncompatibleDdlPolicy(PaimonIncompatibleDdlPolicy.SKIP.name());

        Log log = mock(Log.class);
        PaimonService service = new PaimonService(config, log);
        Catalog catalog = mock(Catalog.class);
        FileStoreTable table = mock(FileStoreTable.class);
        TableSchema schema =
                TableSchema.create(
                        0L,
                        Schema.newBuilder()
                                .column("id", DataTypes.INT().notNull())
                                .column("name", DataTypes.STRING())
                                .primaryKey("id")
                                .build());
        when(table.schema()).thenReturn(schema);
        when(table.location()).thenReturn(new Path("/tmp/paimon-host-unit/default.db/orders"));
        when(table.options()).thenReturn(Collections.emptyMap());
        when(table.coreOptions())
                .thenReturn(org.apache.paimon.CoreOptions.fromMap(Collections.emptyMap()));
        when(catalog.getTable(Identifier.create("default", "orders"))).thenReturn(table);

        inject(service, "catalog", catalog);
        invokeStartForTest(service);

        PaimonBucketWriterStrategy activeWriter = mock(PaimonBucketWriterStrategy.class);
        PaimonTableWriteContext activeContext =
                new PaimonTableWriteContext(
                        "default.orders",
                        "orders",
                        "user-1",
                        activeWriter,
                        mock(PaimonTableCommitter.class),
                        null,
                        Collections.emptyList(),
                        0L);
        map(service, "tableWriteContexts").put("default.orders", activeContext);

        TapConnectorContext ctx = mock(TapConnectorContext.class);
        when(ctx.getLog()).thenReturn(log);

        // SKIP incompatible DDL must keep active writer untouched and avoid sticky failure
        TapAlterFieldAttributesEvent incompatible =
                new TapAlterFieldAttributesEvent()
                        .fieldName("name")
                        .dataType(new ValueChange<>("varchar(50)", "INT"));
        incompatible.setTableId("orders");
        service.schemaEvolutionExecutor().executeAlterFieldAttributes(ctx, incompatible);

        verify(activeWriter, never()).close();
        verify(catalog, never()).alterTable(any(Identifier.class), anyList(), anyBoolean());
        assertNull(stickyFailure(service).get());

        // Incomplete cleanup on active writer must abort before catalog.alterTable and retain unsafe owner
        PaimonTableWriteContext stuckContext = mock(PaimonTableWriteContext.class);
        when(stuckContext.hasPendingCommit()).thenReturn(false);
        when(stuckContext.cleanupComplete()).thenReturn(false);
        map(service, "tableWriteContexts").put("default.orders", stuckContext);

        IllegalStateException incomplete =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                service.executeSchemaEvolution(
                                        "orders",
                                        (tableKey, liveSchema) ->
                                                PaimonSchemaEvolutionPlan.builder()
                                                        .addChange(
                                                                SchemaChange.addColumn(
                                                                        "age", DataTypes.INT()))
                                                        .build()));

        assertTrue(incomplete.getMessage().contains("cleanup"));
        verify(catalog, never()).alterTable(any(Identifier.class), anyList(), anyBoolean());
        assertTrue(set(service, "unsafeResourceOwners").contains("default.orders"));
        assertNotNull(stickyFailure(service).get());
    }

    private static void inject(Object target, String fieldName, Object value) throws Exception {
        Field field = PaimonService.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static void invokeStartForTest(PaimonService service) throws Exception {
        Method method = PaimonService.class.getDeclaredMethod("startForTest");
        method.setAccessible(true);
        method.invoke(service);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(PaimonService service, String fieldName)
            throws Exception {
        Field field = PaimonService.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (Map<String, Object>) field.get(service);
    }

    @SuppressWarnings("unchecked")
    private static Set<String> set(PaimonService service, String fieldName) throws Exception {
        Field field = PaimonService.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return (Set<String>) field.get(service);
    }

    @SuppressWarnings("unchecked")
    private static AtomicReference<Throwable> stickyFailure(PaimonService service)
            throws Exception {
        Field field = PaimonService.class.getDeclaredField("stickyWriteFailure");
        field.setAccessible(true);
        return (AtomicReference<Throwable>) field.get(service);
    }
}

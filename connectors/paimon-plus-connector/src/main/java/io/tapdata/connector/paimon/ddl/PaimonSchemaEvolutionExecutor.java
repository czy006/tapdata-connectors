package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import org.apache.paimon.schema.TableSchema;

import java.util.List;
import java.util.Objects;

/**
 * Orchestrates target-side Paimon 1.3.2 Schema Evolution for {@link TapNewFieldEvent},
 * {@link TapAlterFieldNameEvent}, and {@link TapAlterFieldAttributesEvent}.
 */
public final class PaimonSchemaEvolutionExecutor {

    private final PaimonTableDdlHost host;
    private final Log fallbackLog;

    public PaimonSchemaEvolutionExecutor(PaimonTableDdlHost host, Log fallbackLog) {
        this.host = Objects.requireNonNull(host, "host");
        this.fallbackLog = fallbackLog;
    }

    public void executeNewField(TapConnectorContext context, TapNewFieldEvent event)
            throws Exception {
        if (event == null || event.getNewFields() == null || event.getNewFields().isEmpty()) {
            return;
        }
        Log log = resolveLog(context);
        String tableName = event.getTableId();
        if (handleMissingTableId("TapNewFieldEvent", tableName, log)) {
            return;
        }
        TapTable tapTable = resolveTapTable(context, tableName);
        runWithHost(
                "TapNewFieldEvent",
                tableName,
                tapTable,
                log,
                (liveSchema, roles, policy) ->
                        PaimonSchemaEvolutionPlanner.planNewFields(event, liveSchema, roles, policy));
    }

    public void executeAlterFieldName(TapConnectorContext context, TapAlterFieldNameEvent event)
            throws Exception {
        if (event == null) {
            return;
        }
        if (event.getNameChange() != null
                && !PaimonSchemaEvolutionPlanner.isBlank(event.getNameChange().getBefore())
                && event.getNameChange().getBefore().equals(event.getNameChange().getAfter())) {
            return;
        }
        Log log = resolveLog(context);
        String tableName = event.getTableId();
        if (handleMissingTableId("TapAlterFieldNameEvent", tableName, log)) {
            return;
        }
        TapTable tapTable = resolveTapTable(context, tableName);
        runWithHost(
                "TapAlterFieldNameEvent",
                tableName,
                tapTable,
                log,
                (liveSchema, roles, policy) ->
                        PaimonSchemaEvolutionPlanner.planRenameField(
                                event, tapTable, liveSchema, roles, policy));
    }

    public void executeAlterFieldAttributes(
            TapConnectorContext context, TapAlterFieldAttributesEvent event) throws Exception {
        if (event == null || PaimonSchemaEvolutionPlanner.hasNoAttributeChanges(event)) {
            return;
        }
        Log log = resolveLog(context);
        String tableName = event.getTableId();
        if (handleMissingTableId("TapAlterFieldAttributesEvent", tableName, log)) {
            return;
        }
        if (!PaimonSchemaEvolutionPlanner.isBlank(event.getFieldName())
                && PaimonSchemaEvolutionPlanner.isPrimaryKeyChangeOnly(event)) {
            String tableKey = host.database() + "." + tableName;
            PaimonIncompatibleDdlPolicy policy = host.incompatibleDdlPolicy(tableName);
            warn(
                    log,
                    "TapAlterFieldAttributesEvent",
                    tableKey,
                    event.getFieldName(),
                    policy,
                    "ALTER_PRIMARY_KEY_UNSUPPORTED",
                    "Paimon 1.3.2 does not support altering primary key definitions; ignoring primaryChange");
            return;
        }
        TapTable tapTable = resolveTapTable(context, tableName);
        runWithHost(
                "TapAlterFieldAttributesEvent",
                tableName,
                tapTable,
                log,
                (liveSchema, roles, policy) ->
                        PaimonSchemaEvolutionPlanner.planAlterFieldAttributes(
                                event, liveSchema, roles, policy));
    }

    private void runWithHost(
            String eventName,
            String tableName,
            TapTable tapTable,
            Log log,
            EventPlanSupplier supplier)
            throws Exception {
        PaimonIncompatibleDdlPolicy policy = host.incompatibleDdlPolicy(tableName);
        boolean hashKeyEnabled = host.isHashKeyEnabled(tableName);
        host.executeSchemaEvolution(
                tableName,
                (tableKey, liveSchema) -> {
                    if (liveSchema == null) {
                        String detail = "Target Paimon table does not exist in catalog";
                        if (policy == PaimonIncompatibleDdlPolicy.SKIP) {
                            warn(log, eventName, tableKey, null, policy, "TABLE_NOT_EXISTS", detail);
                            return PaimonSchemaEvolutionPlan.empty();
                        }
                        throw new PaimonSchemaEvolutionException(
                                "TABLE_NOT_EXISTS", tableKey, null, detail);
                    }

                    PaimonTableKeyRoles roles =
                            PaimonTableKeyRoles.from(
                                    liveSchema,
                                    tapTable,
                                    host.cachedSourcePrimaryKeys(tableName),
                                    hashKeyEnabled);
                    PaimonSchemaEvolutionPlan plan = supplier.plan(liveSchema, roles, policy);
                    emitWarnings(log, eventName, tableKey, policy, plan.warnings());

                    if (plan.hasViolations()) {
                        throw buildException(tableKey, plan.violations());
                    }
                    if (plan.requiresCatalogAlter() && log != null) {
                        log.info(
                                "[paimon-ddl] event={} table={} policy={} action=ALTER changeCount={}",
                                eventName,
                                tableKey,
                                policy,
                                plan.changes().size());
                    }
                    return plan;
                });
    }

    private boolean handleMissingTableId(String eventName, String tableName, Log log) {
        if (!PaimonSchemaEvolutionPlanner.isBlank(tableName)) {
            return false;
        }
        String tableKey = host.database() + ".<missing>";
        PaimonIncompatibleDdlPolicy policy = host.incompatibleDdlPolicy(null);
        String detail = eventName + " is missing tableId";
        if (policy == PaimonIncompatibleDdlPolicy.SKIP) {
            warn(log, eventName, tableKey, null, policy, "INVALID_TABLE_ID", detail);
            return true;
        }
        PaimonSchemaEvolutionException exception =
                new PaimonSchemaEvolutionException("INVALID_TABLE_ID", tableKey, null, detail);
        host.recordSchemaEvolutionFailure(exception);
        throw exception;
    }

    private static PaimonSchemaEvolutionException buildException(
            String tableKey, List<PaimonSchemaEvolutionPlan.DdlViolation> violations) {
        PaimonSchemaEvolutionPlan.DdlViolation primary = violations.get(0);
        if (violations.size() == 1) {
            return new PaimonSchemaEvolutionException(
                    primary.reasonCode(), tableKey, primary.fieldName(), primary.message());
        }
        StringBuilder detail = new StringBuilder(primary.message());
        for (int i = 1; i < violations.size(); i++) {
            PaimonSchemaEvolutionPlan.DdlViolation extra = violations.get(i);
            detail.append("; ")
                    .append(extra.reasonCode())
                    .append(extra.fieldName() == null ? "" : "(" + extra.fieldName() + ")")
                    .append(": ")
                    .append(extra.message());
        }
        return new PaimonSchemaEvolutionException(
                primary.reasonCode(), tableKey, primary.fieldName(), detail.toString());
    }

    private static void emitWarnings(
            Log log,
            String eventName,
            String tableKey,
            PaimonIncompatibleDdlPolicy policy,
            List<PaimonSchemaEvolutionPlan.DdlWarning> warnings) {
        for (PaimonSchemaEvolutionPlan.DdlWarning warning : warnings) {
            warn(
                    log,
                    eventName,
                    tableKey,
                    warning.fieldName(),
                    policy,
                    warning.reasonCode(),
                    warning.message());
        }
    }

    private static void warn(
            Log log,
            String eventName,
            String tableKey,
            String fieldName,
            PaimonIncompatibleDdlPolicy policy,
            String reasonCode,
            String detail) {
        if (log != null) {
            log.warn(
                    "[paimon-ddl] event={} table={} field={} policy={} action=WARN reasonCode={} detail={}",
                    eventName,
                    tableKey,
                    fieldName == null ? "<table-level>" : fieldName,
                    policy,
                    reasonCode,
                    detail);
        }
    }

    private Log resolveLog(TapConnectorContext context) {
        if (context != null && context.getLog() != null) {
            return context.getLog();
        }
        return fallbackLog;
    }

    private static TapTable resolveTapTable(TapConnectorContext context, String tableName) {
        if (context == null || context.getTableMap() == null || tableName == null) {
            return null;
        }
        return context.getTableMap().get(tableName);
    }

    @FunctionalInterface
    private interface EventPlanSupplier {
        PaimonSchemaEvolutionPlan plan(
                TableSchema liveSchema,
                PaimonTableKeyRoles keyRoles,
                PaimonIncompatibleDdlPolicy policy);
    }
}

package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.config.PaimonIncompatibleDdlPolicy;
import org.apache.paimon.schema.TableSchema;

import java.util.Collection;

/**
 * Narrow lifecycle host seam implemented by {@code PaimonService}.
 *
 * <p>Keeps table-level locking, micro-batch drain, old writer teardown, {@code Catalog#alterTable},
 * derived-cache invalidation, and sticky-failure fencing inside {@code PaimonService} without
 * leaking DDL mapping rules into it.
 */
public interface PaimonTableDdlHost {

    String database();

    PaimonIncompatibleDdlPolicy incompatibleDdlPolicy(String tableName);

    boolean isHashKeyEnabled(String tableName);

    /**
     * Returns any cached pre-DDL source primary keys retained by the host for {@code tableName}
     * (may be {@code null} or empty before the first write).
     */
    Collection<String> cachedSourcePrimaryKeys(String tableName);

    /** Records a fatal schema-evolution failure as a sticky fence on the host. */
    void recordSchemaEvolutionFailure(Throwable failure);

    /**
     * Executes one schema-evolution lifecycle turn under the table's commit lock.
     *
     * <p>The host must:
     * <ol>
     *   <li>Enter DDL ingress and check sticky failure;</li>
     *   <li>Acquire the per-table commit lock and read the live {@link TableSchema} (passing
     *       {@code null} if the table does not exist in Paimon Catalog);</li>
     *   <li>Invoke {@code plannerCallback}; if it throws, record sticky failure and rethrow without
     *       draining/closing an active writer or calling {@code Catalog#alterTable};</li>
     *   <li>If the returned {@link PaimonSchemaEvolutionPlan} has {@code !requiresCatalogAlter()},
     *       return immediately without draining or closing the active writer;</li>
     *   <li>Otherwise drain buffered DML, close the active writer context, execute
     *       {@code catalog.alterTable(id, plan.changes(), false)}, invalidate derived table caches,
     *       and execute committed offset callbacks outside the lock.</li>
     * </ol>
     */
    void executeSchemaEvolution(String tableName, SchemaEvolutionPlannerCallback plannerCallback)
            throws Exception;

    @FunctionalInterface
    interface SchemaEvolutionPlannerCallback {
        PaimonSchemaEvolutionPlan plan(String tableKey, TableSchema liveSchema) throws Exception;
    }
}

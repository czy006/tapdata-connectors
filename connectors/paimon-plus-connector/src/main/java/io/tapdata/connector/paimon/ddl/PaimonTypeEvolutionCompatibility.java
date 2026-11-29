package io.tapdata.connector.paimon.ddl;

import org.apache.paimon.casting.CastExecutors;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.CharType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeCasts;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.TimeType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;

import java.util.Objects;

/**
 * Pure lossless type-evolution compatibility analyzer aligned with Apache Paimon 1.3.2.
 *
 * <p>Paimon 1.3.2 defaults {@code disable-explicit-type-casting} to {@code false}
 * ({@code CoreOptions.java:1897-1903}), which allows lossy or read-crashing casts such as
 * {@code BIGINT -> INT}, {@code STRING -> INT}, {@code DECIMAL} narrowing, and {@code VARCHAR}
 * truncation ({@code SchemaManager.java:438-447}, {@code NumericPrimitiveCastRule.java:44-57},
 * {@code StringToNumericPrimitiveCastRule.java:44-60}, {@code Decimal.java:182-193},
 * {@code BinaryStringUtils.java:360-385}). This analyzer enforces a lossless widening whitelist
 * together with Paimon's native {@link DataTypeCasts#supportsCast} and {@link CastExecutors#resolve}
 * gate. Baseline: {@code apache/paimon@c05f7d1f1b1e5d37e64edab0f2978124d90b64f7}.
 */
public final class PaimonTypeEvolutionCompatibility {

    private PaimonTypeEvolutionCompatibility() {}

    public enum Decision {
        /** Same physical type ignoring nullability; no Catalog alter needed. */
        IDENTICAL,
        /**
         * Current variable-length Paimon type is already a strict superset of the requested target
         * (e.g., {@code STRING -> VARCHAR(20)}, {@code VARCHAR(50) -> VARCHAR(20)}); skip alter to
         * avoid read-time truncation.
         */
        SUPERSET_NOOP,
        /** Lossless widening accepted by both connector rules and Paimon 1.3.2 SchemaManager. */
        COMPATIBLE_WIDEN,
        /** Lossy, cross-family incompatible, or rejected by Paimon 1.3.2 cast gates. */
        INCOMPATIBLE
    }

    public static final class Result {
        private final Decision decision;
        private final String reason;

        private Result(Decision decision, String reason) {
            this.decision = Objects.requireNonNull(decision, "decision");
            this.reason = Objects.requireNonNull(reason, "reason");
        }

        public Decision decision() {
            return decision;
        }

        public String reason() {
            return reason;
        }
    }

    public static Result analyze(
            DataType currentType, DataType targetType, boolean disableExplicitTypeCasting) {
        Objects.requireNonNull(currentType, "currentType");
        Objects.requireNonNull(targetType, "targetType");

        DataType source = currentType.copy(true);
        DataType target = targetType.copy(true);

        if (source.equals(target)) {
            return new Result(Decision.IDENTICAL, "physical Paimon type unchanged");
        }

        if (isVariableLengthSuperset(source, target)) {
            return new Result(
                    Decision.SUPERSET_NOOP,
                    "existing Paimon type "
                            + source.asSQLString()
                            + " already safely holds "
                            + target.asSQLString()
                            + " without truncation");
        }

        if (!isLosslessWideningCandidate(source, target)) {
            return new Result(
                    Decision.INCOMPATIBLE,
                    "type change "
                            + source.asSQLString()
                            + " -> "
                            + target.asSQLString()
                            + " is narrowing or not lossless");
        }

        boolean paimonAllowsCast =
                DataTypeCasts.supportsCast(source, target, !disableExplicitTypeCasting);
        if (!paimonAllowsCast) {
            return new Result(
                    Decision.INCOMPATIBLE,
                    "Paimon 1.3.2 DataTypeCasts rejects "
                            + source.asSQLString()
                            + " -> "
                            + target.asSQLString()
                            + " (disable-explicit-type-casting="
                            + disableExplicitTypeCasting
                            + ")");
        }

        if (CastExecutors.resolve(source, target) == null) {
            return new Result(
                    Decision.INCOMPATIBLE,
                    "Paimon 1.3.2 CastExecutors has no cast rule for "
                            + source.asSQLString()
                            + " -> "
                            + target.asSQLString());
        }

        return new Result(
                Decision.COMPATIBLE_WIDEN,
                "lossless widening " + source.asSQLString() + " -> " + target.asSQLString());
    }

    /**
     * Checks whether an already-existing Paimon column type safely satisfies a replayed DDL
     * requesting {@code replayedType} (e.g., identical type or already widened by a later DDL
     * before crash recovery).
     */
    public static boolean isExistingCompatibleWithReplay(
            DataType existingType, DataType replayedType, boolean disableExplicitTypeCasting) {
        Objects.requireNonNull(existingType, "existingType");
        Objects.requireNonNull(replayedType, "replayedType");
        Decision decision =
                analyze(replayedType, existingType, disableExplicitTypeCasting).decision();
        return decision == Decision.IDENTICAL || decision == Decision.COMPATIBLE_WIDEN;
    }

    private static boolean isVariableLengthSuperset(DataType source, DataType target) {
        if (source.getTypeRoot() == DataTypeRoot.VARCHAR
                && target.getTypeRoot() == DataTypeRoot.VARCHAR) {
            return ((VarCharType) source).getLength() > ((VarCharType) target).getLength();
        }
        if (source.getTypeRoot() == DataTypeRoot.VARBINARY
                && target.getTypeRoot() == DataTypeRoot.VARBINARY) {
            return ((VarBinaryType) source).getLength() > ((VarBinaryType) target).getLength();
        }
        return false;
    }

    private static boolean isLosslessWideningCandidate(DataType source, DataType target) {
        DataTypeRoot srcRoot = source.getTypeRoot();
        DataTypeRoot tgtRoot = target.getTypeRoot();

        // Scalar primitive -> unbounded STRING (VARCHAR(MAX_LENGTH))
        if (tgtRoot == DataTypeRoot.VARCHAR
                && ((VarCharType) target).getLength() == VarCharType.MAX_LENGTH
                && isScalarStringConvertible(srcRoot)) {
            return true;
        }

        switch (srcRoot) {
            case TINYINT:
                return tgtRoot == DataTypeRoot.SMALLINT
                        || tgtRoot == DataTypeRoot.INTEGER
                        || tgtRoot == DataTypeRoot.BIGINT
                        || tgtRoot == DataTypeRoot.DOUBLE
                        || integerFitsDecimal(3, target);
            case SMALLINT:
                return tgtRoot == DataTypeRoot.INTEGER
                        || tgtRoot == DataTypeRoot.BIGINT
                        || tgtRoot == DataTypeRoot.DOUBLE
                        || integerFitsDecimal(5, target);
            case INTEGER:
                return tgtRoot == DataTypeRoot.BIGINT
                        || tgtRoot == DataTypeRoot.DOUBLE
                        || integerFitsDecimal(10, target);
            case BIGINT:
                // BIGINT -> DOUBLE loses precision beyond 2^53; only allow DECIMAL(p, s) with p-s >= 19.
                return integerFitsDecimal(19, target);
            case FLOAT:
                return tgtRoot == DataTypeRoot.DOUBLE;
            case DECIMAL:
                if (tgtRoot != DataTypeRoot.DECIMAL) {
                    return false;
                }
                DecimalType srcDec = (DecimalType) source;
                DecimalType tgtDec = (DecimalType) target;
                int srcIntDigits = srcDec.getPrecision() - srcDec.getScale();
                int tgtIntDigits = tgtDec.getPrecision() - tgtDec.getScale();
                return tgtDec.getScale() >= srcDec.getScale() && tgtIntDigits >= srcIntDigits;
            case CHAR:
                if (tgtRoot != DataTypeRoot.VARCHAR) {
                    return false;
                }
                return ((VarCharType) target).getLength() >= ((CharType) source).getLength();
            case VARCHAR:
                if (tgtRoot != DataTypeRoot.VARCHAR) {
                    return false;
                }
                return ((VarCharType) target).getLength() > ((VarCharType) source).getLength();
            case BINARY:
                if (tgtRoot != DataTypeRoot.VARBINARY) {
                    return false;
                }
                return ((VarBinaryType) target).getLength() >= ((BinaryType) source).getLength();
            case VARBINARY:
                if (tgtRoot != DataTypeRoot.VARBINARY) {
                    return false;
                }
                return ((VarBinaryType) target).getLength() > ((VarBinaryType) source).getLength();
            case TIME_WITHOUT_TIME_ZONE:
                if (tgtRoot != DataTypeRoot.TIME_WITHOUT_TIME_ZONE) {
                    return false;
                }
                int srcTimePrec = ((TimeType) source).getPrecision();
                int tgtTimePrec = ((TimeType) target).getPrecision();
                return tgtTimePrec > srcTimePrec && tgtTimePrec <= 3;
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                if (tgtRoot != DataTypeRoot.TIMESTAMP_WITHOUT_TIME_ZONE) {
                    return false;
                }
                return ((TimestampType) target).getPrecision()
                        > ((TimestampType) source).getPrecision();
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                if (tgtRoot != DataTypeRoot.TIMESTAMP_WITH_LOCAL_TIME_ZONE) {
                    return false;
                }
                return ((LocalZonedTimestampType) target).getPrecision()
                        > ((LocalZonedTimestampType) source).getPrecision();
            default:
                return false;
        }
    }

    private static boolean integerFitsDecimal(int requiredIntDigits, DataType target) {
        if (target.getTypeRoot() != DataTypeRoot.DECIMAL) {
            return false;
        }
        DecimalType decimal = (DecimalType) target;
        return (decimal.getPrecision() - decimal.getScale()) >= requiredIntDigits;
    }

    private static boolean isScalarStringConvertible(DataTypeRoot root) {
        switch (root) {
            case BOOLEAN:
            case TINYINT:
            case SMALLINT:
            case INTEGER:
            case BIGINT:
            case FLOAT:
            case DOUBLE:
            case DECIMAL:
            case DATE:
            case TIME_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITHOUT_TIME_ZONE:
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE:
                return true;
            default:
                return false;
        }
    }
}

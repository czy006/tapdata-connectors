package io.tapdata.connector.paimon.ddl;

import io.tapdata.connector.paimon.ddl.PaimonTypeEvolutionCompatibility.Decision;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonTypeEvolutionCompatibilityTest {

    @Test
    void identicalPhysicalTypesMustReturnIdenticalIgnoringNullability() {
        assertEquals(
                Decision.IDENTICAL,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT().notNull(), DataTypes.INT(), false)
                        .decision());
        assertEquals(
                Decision.IDENTICAL,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(10, 2), DataTypes.DECIMAL(10, 2).notNull(), true)
                        .decision());
        assertEquals(
                Decision.IDENTICAL,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.STRING(), DataTypes.VARCHAR(Integer.MAX_VALUE), false)
                        .decision());
    }

    @Test
    void variableLengthSupersetsMustReturnSupersetNoopToAvoidReadTruncation() {
        assertEquals(
                Decision.SUPERSET_NOOP,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.STRING(), DataTypes.VARCHAR(20), false)
                        .decision());
        assertEquals(
                Decision.SUPERSET_NOOP,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARCHAR(50), DataTypes.VARCHAR(20), false)
                        .decision());
        assertEquals(
                Decision.SUPERSET_NOOP,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BYTES(), DataTypes.VARBINARY(32), false)
                        .decision());
        assertEquals(
                Decision.SUPERSET_NOOP,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARBINARY(64), DataTypes.VARBINARY(16), false)
                        .decision());
    }

    @Test
    void losslessWideningMustReturnCompatibleWiden() {
        // Integer widening
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TINYINT(), DataTypes.SMALLINT(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.SMALLINT(), DataTypes.INT(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.BIGINT(), false)
                        .decision());

        // Floating widening & exact int -> double
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.FLOAT(), DataTypes.DOUBLE(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.DOUBLE(), false)
                        .decision());

        // Integer -> Decimal with sufficient integer digits
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.DECIMAL(12, 2), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BIGINT(), DataTypes.DECIMAL(20, 1), false)
                        .decision());

        // Decimal widening (both integer digits and fractional scale monotonic)
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(10, 2), DataTypes.DECIMAL(18, 4), false)
                        .decision());

        // String & binary widening
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.CHAR(10), DataTypes.VARCHAR(10), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARCHAR(20), DataTypes.VARCHAR(100), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARCHAR(20), DataTypes.STRING(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BINARY(16), DataTypes.VARBINARY(32), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARBINARY(16), DataTypes.BYTES(), false)
                        .decision());

        // Timestamp precision widening
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIMESTAMP(3), DataTypes.TIMESTAMP(6), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6),
                                false)
                        .decision());

        // Scalar primitive -> unbounded STRING when explicit casting is enabled
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.STRING(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(10, 2), DataTypes.STRING(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DATE(), DataTypes.STRING(), false)
                        .decision());
    }

    @Test
    void lossyNarrowingCrossFamilyAndPaimon132UnsupportedCastsMustBeIncompatible() {
        // Numeric narrowing and precision loss
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BIGINT(), DataTypes.INT(), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BIGINT(), DataTypes.DOUBLE(), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DOUBLE(), DataTypes.FLOAT(), false)
                        .decision());

        // Decimal integer-digit or scale narrowing
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(10, 2), DataTypes.DECIMAL(10, 4), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(18, 4), DataTypes.DECIMAL(18, 2), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.DECIMAL(10, 2), false)
                        .decision());

        // Cross-family & dangerous explicit casts allowed by Paimon default options
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.STRING(), DataTypes.INT(), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIMESTAMP(6), DataTypes.DATE(), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIMESTAMP(6), DataTypes.TIMESTAMP(3), false)
                        .decision());

        // Paimon 1.3.2 CastExecutors has no TimeToTimeCastRule
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIME(0), DataTypes.TIME(3), false)
                        .decision());

        // Fixed-length CHAR/BINARY padding or shrinking is not a transparent superset/widening
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.CHAR(5), DataTypes.CHAR(10), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARCHAR(20), DataTypes.CHAR(20), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.VARCHAR(20), false)
                        .decision());

        // Table option disable-explicit-type-casting=true blocks INT -> STRING
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.STRING(), true)
                        .decision());
    }

    @Test
    void replayCompatibilityMustAcceptIdenticalOrWiderExistingAndRejectNarrowerOrConflicting() {
        assertTrue(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.INT(), DataTypes.INT(), false));
        assertTrue(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.BIGINT(), DataTypes.INT(), false));
        assertTrue(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.STRING(), DataTypes.VARCHAR(20), false));
        assertTrue(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.VARCHAR(50), DataTypes.VARCHAR(20), false));

        // Existing narrower column must NOT be treated as compatible with a wider ADD replay
        assertFalse(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.VARCHAR(20), DataTypes.VARCHAR(50), false));
        assertFalse(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.INT(), DataTypes.BIGINT(), false));
        assertFalse(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.INT(), DataTypes.STRING(), false));
        assertFalse(
                PaimonTypeEvolutionCompatibility.isExistingCompatibleWithReplay(
                        DataTypes.STRING(), DataTypes.INT(), true));
    }

    @Test
    void additionalBoundaryCasesMustMatchLosslessWideningContract() {
        // Exact integer-digit boundaries for INT/BIGINT -> DECIMAL
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.DECIMAL(10, 0), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.INT(), DataTypes.DECIMAL(9, 0), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BIGINT(), DataTypes.DECIMAL(19, 0), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BIGINT(), DataTypes.DECIMAL(18, 0), false)
                        .decision());

        // Lossy cross-family numeric/temporal/binary conversions rejected
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.FLOAT(), DataTypes.DECIMAL(38, 10), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DECIMAL(10, 2), DataTypes.DOUBLE(), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.DATE(), DataTypes.TIMESTAMP(6), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.BINARY(8), DataTypes.BINARY(16), false)
                        .decision());
        assertEquals(
                Decision.INCOMPATIBLE,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.VARBINARY(16), DataTypes.BINARY(16), false)
                        .decision());

        // TIME(3) and TIMESTAMP(0) -> STRING allowed when explicit casting is enabled
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIME(3), DataTypes.STRING(), false)
                        .decision());
        assertEquals(
                Decision.COMPATIBLE_WIDEN,
                PaimonTypeEvolutionCompatibility.analyze(
                                DataTypes.TIMESTAMP(0), DataTypes.STRING(), false)
                        .decision());
    }
}

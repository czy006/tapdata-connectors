package io.tapdata.connector.paimon.config;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import io.tapdata.entity.utils.DataMap;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PaimonIncompatibleDdlPolicyTest {

    @Test
    void parseMustDefaultToFailOnNullOrBlankAndAcceptCaseInsensitiveValues() {
        assertEquals(PaimonIncompatibleDdlPolicy.FAIL, PaimonIncompatibleDdlPolicy.parse(null));
        assertEquals(PaimonIncompatibleDdlPolicy.FAIL, PaimonIncompatibleDdlPolicy.parse(""));
        assertEquals(PaimonIncompatibleDdlPolicy.FAIL, PaimonIncompatibleDdlPolicy.parse("   "));
        assertEquals(PaimonIncompatibleDdlPolicy.FAIL, PaimonIncompatibleDdlPolicy.parse("fail"));
        assertEquals(PaimonIncompatibleDdlPolicy.FAIL, PaimonIncompatibleDdlPolicy.parse("FAIL"));
        assertEquals(PaimonIncompatibleDdlPolicy.SKIP, PaimonIncompatibleDdlPolicy.parse("skip"));
        assertEquals(PaimonIncompatibleDdlPolicy.SKIP, PaimonIncompatibleDdlPolicy.parse(" SKIP "));
    }

    @Test
    void parseMustRejectUnknownValues() {
        IllegalArgumentException ex =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> PaimonIncompatibleDdlPolicy.parse("IGNORE"));
        assertTrue(ex.getMessage().contains("incompatibleDdlPolicy"));
    }

    @Test
    void configMustDefaultToFailAndSupportPerTableOverride() {
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse("/tmp/warehouse");
        config.setStorageType("local");

        assertEquals("FAIL", config.getIncompatibleDdlPolicy());
        assertEquals(
                PaimonIncompatibleDdlPolicy.FAIL,
                config.resolveIncompatibleDdlPolicy("orders"));

        Map<String, DataMap> tableConfig = new HashMap<>();
        DataMap ordersConfig = new DataMap();
        ordersConfig.put("incompatibleDdlPolicy", "skip");
        tableConfig.put("orders", ordersConfig);
        config.setTableConfig(tableConfig);

        assertEquals(
                PaimonIncompatibleDdlPolicy.SKIP,
                config.resolveIncompatibleDdlPolicy("orders"));
        assertEquals(
                PaimonIncompatibleDdlPolicy.FAIL,
                config.resolveIncompatibleDdlPolicy("users"));

        config.validate();
    }

    @Test
    void resolveMustHandleNullTableNameNullDataMapConcurrentMapAndBlankTableFallback() {
        PaimonConfig config = new PaimonConfig();
        config.setWarehouse("/tmp/warehouse");
        config.setStorageType("local");
        config.setIncompatibleDdlPolicy("SKIP");

        // ConcurrentHashMap throws NPE on containsKey(null); blank per-table value must fall back to node SKIP
        Map<String, DataMap> concurrent = new java.util.concurrent.ConcurrentHashMap<>();
        DataMap blankOverride = new DataMap();
        blankOverride.put("incompatibleDdlPolicy", "   ");
        concurrent.put("orders", blankOverride);
        config.setTableConfig(concurrent);

        assertEquals(
                PaimonIncompatibleDdlPolicy.SKIP, config.resolveIncompatibleDdlPolicy(null));
        assertEquals(
                PaimonIncompatibleDdlPolicy.SKIP, config.resolveIncompatibleDdlPolicy("orders"));
        assertEquals(
                PaimonIncompatibleDdlPolicy.SKIP, config.resolveIncompatibleDdlPolicy("other"));

        // Null DataMap value inside HashMap must also fall back cleanly without NPE
        Map<String, DataMap> nullableMap = new HashMap<>();
        nullableMap.put("orders", null);
        config.setTableConfig(nullableMap);
        assertEquals(
                PaimonIncompatibleDdlPolicy.SKIP, config.resolveIncompatibleDdlPolicy("orders"));
    }

    @Test
    void configValidateAndLoadMustRejectInvalidNodeAndTablePolicyValues() {
        PaimonConfig nodeInvalid = new PaimonConfig();
        nodeInvalid.setWarehouse("/tmp/warehouse");
        nodeInvalid.setStorageType("local");
        nodeInvalid.setIncompatibleDdlPolicy("WARN_ONLY");
        assertThrows(IllegalArgumentException.class, nodeInvalid::validate);

        PaimonConfig tableInvalid = new PaimonConfig();
        tableInvalid.setWarehouse("/tmp/warehouse");
        tableInvalid.setStorageType("local");
        DataMap badTable = new DataMap();
        badTable.put("incompatibleDdlPolicy", "UNKNOWN");
        tableInvalid.setTableConfig(Collections.singletonMap("orders", badTable));
        assertThrows(IllegalArgumentException.class, tableInvalid::validate);

        PaimonConfig nonStringTable = new PaimonConfig();
        nonStringTable.setWarehouse("/tmp/warehouse");
        nonStringTable.setStorageType("local");
        DataMap nonString = new DataMap();
        nonString.put("incompatibleDdlPolicy", 123);
        nonStringTable.setTableConfig(Collections.singletonMap("orders", nonString));
        assertThrows(IllegalArgumentException.class, nonStringTable::validate);

        Map<String, Object> badMap = new HashMap<>();
        badMap.put("warehouse", "/tmp/warehouse");
        badMap.put("storageType", "local");
        badMap.put("incompatibleDdlPolicy", "INVALID");
        assertThrows(IllegalArgumentException.class, () -> new PaimonConfig().load(badMap));
    }

    @Test
    void specJsonMustExposeTargetNodeIncompatibleDdlPolicyInAllThreeLocales() throws Exception {
        JsonObject spec = loadSpec();
        JsonObject nodeProps =
                spec.getAsJsonObject("configOptions")
                        .getAsJsonObject("node")
                        .getAsJsonObject("properties");
        JsonObject policy = nodeProps.getAsJsonObject("incompatibleDdlPolicy");
        assertNotNull(policy, "incompatibleDdlPolicy must exist under node.properties");
        assertEquals("string", policy.get("type").getAsString());
        assertEquals("Select", policy.get("x-component").getAsString());
        assertEquals("FAIL", policy.get("default").getAsString());
        assertTrue(policy.get("x-perTable").getAsBoolean());
        assertEquals(
                "${incompatibleDdlPolicy_description}",
                policy.getAsJsonObject("x-decorator-props").get("tooltip").getAsString());

        JsonArray enumValues = policy.getAsJsonArray("enum");
        List<String> actual = new ArrayList<>();
        for (JsonElement item : enumValues) {
            actual.add(item.getAsJsonObject().get("value").getAsString());
        }
        assertEquals(Arrays.asList("FAIL", "SKIP"), actual);

        JsonObject messages = spec.getAsJsonObject("messages");
        for (String locale : Arrays.asList("en_US", "zh_CN", "zh_TW")) {
            JsonObject localeMessages = messages.getAsJsonObject(locale);
            for (String key :
                    Arrays.asList(
                            "incompatibleDdlPolicy",
                            "incompatibleDdlPolicy_description",
                            "incompatibleDdlPolicy_fail",
                            "incompatibleDdlPolicy_skip")) {
                assertTrue(
                        localeMessages.has(key)
                                && !localeMessages.get(key).getAsString().trim().isEmpty(),
                        "Missing message key " + key + " for locale " + locale);
            }
        }
    }

    private JsonObject loadSpec() throws Exception {
        try (InputStream stream = getClass().getClassLoader().getResourceAsStream("spec.json")) {
            assertNotNull(stream, "spec.json should be on test classpath");
            return JsonParser.parseReader(new InputStreamReader(stream, StandardCharsets.UTF_8))
                    .getAsJsonObject();
        }
    }
}

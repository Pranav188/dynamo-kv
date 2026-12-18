package com.dynamo.storage;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VersionedValueTest {
    @Test
    void snapshotsTheSuppliedVersion() {
        Map<String, Long> source = new HashMap<>();
        source.put("A", 1L);
        VersionedValue item = new VersionedValue("cart", source);

        source.put("A", 2L);
        source.put("B", 1L);

        assertEquals(Map.of("A", 1L), item.version());
    }

    @Test
    void callersCannotModifyTheStoredVersion() {
        VersionedValue item = new VersionedValue("cart", Map.of("A", 1L));
        assertThrows(UnsupportedOperationException.class, () -> item.version().put("B", 1L));
    }

    @Test
    void rejectsNullArguments() {
        assertThrows(NullPointerException.class, () -> new VersionedValue(null, Map.of()));
        assertThrows(NullPointerException.class, () -> new VersionedValue("cart", null));
    }

    @Test
    void rejectsNegativeCounterEvenAlongsideValidCounters() {
        assertThrows(IllegalArgumentException.class,
                () -> new VersionedValue("cart", Map.of("A", 2L, "B", -1L)));
    }

    @Test
    void acceptsZeroCounter() {
        Map<String, Long> clock = Map.of("A", 0L, "B", 1L);
        assertEquals(clock, new VersionedValue("cart", clock).version());
    }

    @Test
    void acceptsEmptyValueAndVersion() {
        VersionedValue item = new VersionedValue("", Map.of());
        assertEquals("", item.value());
        assertEquals(Map.of(), item.version());
    }
}

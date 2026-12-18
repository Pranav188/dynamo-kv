package com.dynamo.storage;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryStorageEngineTest {
    private final StorageEngine store = new InMemoryStorageEngine();
    private final VersionedValue initial = new VersionedValue("Laptop", Map.of("A", 1L));
    private final VersionedValue mouse = new VersionedValue("Laptop, Mouse", Map.of("A", 2L));
    private final VersionedValue keyboard = new VersionedValue("Laptop, Keyboard", Map.of("A", 1L, "B", 1L));

    @Test
    void missingKeyReturnsNoVersions() {
        assertTrue(store.get("missing").isEmpty());
    }

    @Test
    void rejectsNullReadKey() {
        assertThrows(NullPointerException.class, () -> store.get(null));
    }

    @Test
    void rejectsNullWrites() {
        assertThrows(NullPointerException.class, () -> store.put(null, initial));
        assertThrows(NullPointerException.class, () -> store.put("cart", null));
        assertTrue(store.get("cart").isEmpty());
    }

    @Test
    void newerWriteReplacesOnlyItsOwnKey() {
        store.put("cart", initial);
        store.put("other", initial);
        assertEquals(List.of(initial), store.get("cart"));
        store.put("cart", mouse);
        assertEquals(List.of(mouse), store.get("cart"));
        assertEquals(List.of(initial), store.get("other"));
    }

    @Test
    void ignoresDelayedAncestorAndDuplicate() {
        store.put("cart", keyboard);
        store.put("cart", initial);
        store.put("cart", new VersionedValue(keyboard.value(), keyboard.version()));
        assertEquals(List.of(keyboard), store.get("cart"));
    }

    @Test
    void conflictingPayloadForSameClockLeavesStoredValueIntact() {
        store.put("cart", mouse);
        VersionedValue conflict = new VersionedValue("Other", Map.of("A", 2L, "B", 0L));
        assertThrows(IllegalStateException.class, () -> store.put("cart", conflict));
        assertEquals(List.of(mouse), store.get("cart"));
    }

    @Test
    void concurrentVersionsSurviveEitherArrivalOrder() {
        store.put("first", mouse);
        store.put("first", keyboard);
        store.put("second", keyboard);
        store.put("second", mouse);
        for (String key : List.of("first", "second")) {
            store.put(key, initial);
            store.put(key, mouse);
            assertEquals(2, store.get(key).size());
            assertEquals(Set.of(mouse, keyboard), Set.copyOf(store.get(key)));
        }
    }

    @Test
    void replacesOnlyCoveredSiblingsUntilReconciliation() {
        store.put("cart", mouse);
        store.put("cart", keyboard);
        VersionedValue newer = new VersionedValue("Laptop, Mouse, Pen", Map.of("A", 3L));
        store.put("cart", newer);
        assertEquals(Set.of(newer, keyboard), Set.copyOf(store.get("cart")));

        VersionedValue merged = new VersionedValue("Laptop, Mouse, Pen, Keyboard", Map.of("A", 4L, "B", 1L));
        store.put("cart", merged);
        store.put("cart", keyboard);
        assertEquals(List.of(merged), store.get("cart"));
    }

    @Test
    void readersKeepImmutableSnapshotsAcrossUpdates() {
        store.put("cart", initial);
        List<VersionedValue> snapshot = store.get("cart");
        assertThrows(UnsupportedOperationException.class, snapshot::clear);
        store.put("cart", mouse);
        assertEquals(List.of(initial), snapshot);
        assertThrows(UnsupportedOperationException.class, () -> store.get("cart").add(keyboard));
        assertEquals(List.of(mouse), store.get("cart"));
    }

    @Test
    void simultaneousWritesPreserveEveryIndependentVersion() throws Exception {
        int writers = 12;
        var start = new CyclicBarrier(writers);
        Set<VersionedValue> expected = new HashSet<>();
        List<Future<?>> tasks = new ArrayList<>();
        try (var executor = Executors.newFixedThreadPool(writers)) {
            for (int i = 0; i < writers; i++) {
                String node = "node-" + i;
                var value = new VersionedValue(node, Map.of(node, 1L));
                expected.add(value);
                tasks.add(executor.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    store.put("cart", value);
                    return null;
                }));
            }
            for (Future<?> task : tasks) {
                task.get(10, TimeUnit.SECONDS);
            }
        }
        assertEquals(writers, store.get("cart").size());
        assertEquals(expected, Set.copyOf(store.get("cart")));
    }
}

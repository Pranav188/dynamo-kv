package com.dynamo.storage;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VectorClockTest {
    @Test
    void mergingNoClocksGivesAnEmptyClock() {
        assertEquals(Map.of(), VectorClock.merge(List.of()));
    }

    @Test
    void takesEachNodesMaximumRegardlessOfOrder() {
        var a = Map.of("A", 3L, "B", 1L);
        var b = Map.of("A", 2L, "C", 4L);
        var c = Map.of("B", 3L, "C", 2L);
        var expected = Map.of("A", 3L, "B", 3L, "C", 4L);
        assertEquals(expected, VectorClock.merge(List.of(a, b, c)));
        assertEquals(expected, VectorClock.merge(List.of(c, b, a)));
    }

    @Test
    void repeatedClocksDoNotIncreaseCounters() {
        var clock = Map.of("A", 2L);
        assertEquals(clock, VectorClock.merge(List.of(clock, clock)));
    }

    @Test
    void mergeReturnsAnUnmodifiableSnapshotAndLeavesInputsAlone() {
        var input = new HashMap<>(Map.of("A", 1L));
        var merged = VectorClock.merge(List.of(input, Map.of("B", 2L)));
        assertEquals(Map.of("A", 1L), input);
        input.clear();
        assertEquals(Map.of("A", 1L, "B", 2L), merged);
        assertThrows(UnsupportedOperationException.class, () -> merged.put("A", 99L));
    }

    @Test
    void mergeRejectsNullList() {
        assertThrows(NullPointerException.class, () -> VectorClock.merge(null));
    }

    @Test
    void startsMissingCounterAtOne() {
        assertEquals(Map.of("A", 1L), VectorClock.increment(Map.of(), "A"));
    }

    @Test
    void incrementsOnlyTheCoordinatorAndReturnsAnIndependentSnapshot() {
        var original = new HashMap<>(Map.of("A", 2L, "B", 1L));
        var updated = VectorClock.increment(original, "B");
        assertEquals(Map.of("A", 2L, "B", 1L), original);
        original.clear();
        assertEquals(Map.of("A", 2L, "B", 2L), updated);
        assertThrows(UnsupportedOperationException.class, updated::clear);
    }

    @Test
    void rejectsNullArguments() {
        assertThrows(NullPointerException.class, () -> VectorClock.increment(null, "A"));
        assertThrows(NullPointerException.class, () -> VectorClock.increment(Map.of(), null));
    }

    @Test
    void rejectsCounterOverflow() {
        assertThrows(ArithmeticException.class,
                () -> VectorClock.increment(Map.of("A", Long.MAX_VALUE), "A"));
    }
}

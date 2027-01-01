package com.dynamo.storage;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.dynamo.storage.VersionReconciler.reconcile;
import static com.dynamo.storage.VersionReconciler.missingVersions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class VersionReconcilerTest {
    private final VersionedValue old = new VersionedValue("Pranav", Map.of("A", 1L));
    private final VersionedValue left = new VersionedValue("Rahul", Map.of("A", 2L));
    private final VersionedValue right = new VersionedValue("Aditya", Map.of("A", 1L, "C", 1L));

    @Test
    void acceptsFirstVersion() {
        assertEquals(List.of(old), reconcile(List.of(), old));
    }

    @Test
    void ignoresStaleArrival() {
        assertEquals(List.of(left), reconcile(List.of(left), old));
    }

    @Test
    void removesOnlySupersededSibling() {
        var newer = new VersionedValue("New", Map.of("A", 3L));
        assertSiblings(reconcile(List.of(left, right), newer), newer, right);
    }

    @Test
    void mergedClockReplacesBothSiblings() {
        var merged = new VersionedValue("Merged", Map.of("A", 2L, "C", 1L));
        assertEquals(List.of(merged), reconcile(List.of(left, right), merged));
    }

    @Test
    void replicaOrderDoesNotChangeSurvivors() {
        for (var order : List.of(List.of(old, left, right), List.of(old, right, left),
                List.of(left, old, right), List.of(left, right, old),
                List.of(right, old, left), List.of(right, left, old))) {
            List<VersionedValue> result = List.of();
            for (var value : order) {
                result = reconcile(result, value);
            }
            assertSiblings(result, left, right);
        }
    }

    @Test
    void duplicateKeepsOtherSibling() {
        var duplicate = new VersionedValue("Aditya", right.version());
        assertSiblings(reconcile(List.of(left, right), duplicate), left, right);
    }

    @Test
    void missingCounterIsEquivalentToZero() {
        var equivalent = new VersionedValue("Pranav", Map.of("A", 1L, "C", 0L));
        assertEquals(List.of(old), reconcile(List.of(old), equivalent));
    }

    @Test
    void rejectsDifferentValuesWithSameClock() {
        var conflict = new VersionedValue("Other", right.version());
        assertThrows(IllegalStateException.class, () -> reconcile(List.of(left, right), conflict));
    }

    @Test
    void returnsImmutableSnapshotWithoutChangingInput() {
        var input = new ArrayList<>(List.of(left));
        var result = reconcile(input, right);
        assertEquals(List.of(left), input);
        input.clear();
        assertSiblings(result, left, right);
        assertThrows(UnsupportedOperationException.class, result::clear);
    }

    private static void assertSiblings(List<VersionedValue> actual, VersionedValue a, VersionedValue b) {
        assertEquals(2, actual.size());
        assertEquals(Set.of(a, b), Set.copyOf(actual));
    }

    @Test
    void staleReplicaNeedsNewerVersion() {
        assertEquals(List.of(left), missingVersions(List.of(old), List.of(left)));
    }

    @Test
    void newerReplicaDoesNotNeedAnOlderVersion() {
        assertEquals(List.of(), missingVersions(List.of(left), List.of(old)));
    }

    @Test
    void matchingReplicaNeedsNothing() {
        assertEquals(List.of(), missingVersions(List.of(left), List.of(left)));
    }

    @Test
    void onlyMissingSiblingNeedsRepair() {
        assertEquals(List.of(right), missingVersions(List.of(left), List.of(left, right)));
    }

    @Test
    void emptyReplicaNeedsBothSiblings() {
        assertEquals(List.of(left, right), missingVersions(List.of(), List.of(left, right)));
    }
}

package com.dynamo.partition;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ConsistentHashRingTest {

    @Test
    void emptyRingReturnsEmptyList() {
        // arrange
        ConsistentHashRing ring = new ConsistentHashRing(100);

        // act
        List<String> result = ring.getPreferenceList("pranav", 3);

        // assert
        assertTrue(result.isEmpty());
    }

    @Test
    void rejectsInvalidVirtualNodeCount() {
        assertThrows(IllegalArgumentException.class,
                () -> new ConsistentHashRing(0));

        assertThrows(IllegalArgumentException.class,
                () -> new ConsistentHashRing(-1));
    }

    @Test
    void sameKeyReturnsSamePreferenceList() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("A");
        ring.addNode("B");
        ring.addNode("C");

        List<String> first = ring.getPreferenceList("pranav", 3);
        List<String> second = ring.getPreferenceList("pranav", 3);

        assertEquals(3, first.size());
        assertEquals(first, second);
    }

    @Test
    void returnsOnlyAvailablePhysicalNodes() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("A");
        ring.addNode("B");

        List<String> result = ring.getPreferenceList("pranav", 5);

        assertEquals(2, result.size());
        assertTrue(result.contains("A"));
        assertTrue(result.contains("B"));
    }

    @Test
    void wrapsAroundToFirstNode() {
        ConsistentHashRing ring = new ConsistentHashRing(1);
        ring.addNode("A");
        ring.addNode("B");
        ring.addNode("C");

        List<String> result = ring.getPreferenceList("hello", 3);

        assertEquals(List.of("B", "C", "A"), result);
    }

    @Test
    void duplicateRegistrationDoesNotChangeRouting() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("A");
        ring.addNode("B");
        ring.addNode("C");

        List<String> before = ring.getPreferenceList("pranav", 3);

        ring.addNode("A");

        List<String> after = ring.getPreferenceList("pranav", 3);

        assertEquals(before, after);
    }

    @Test
    void removingAndRejoiningNodeRestoresRouting() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        ring.addNode("A");
        ring.addNode("B");
        ring.addNode("C");

        List<String> original = ring.getPreferenceList("pranav", 3);

        ring.removeNode("B");

        List<String> remaining = ring.getPreferenceList("pranav", 3);

        assertEquals(2, remaining.size());
        assertFalse(remaining.contains("B"));

        ring.addNode("B");

        assertEquals(original, ring.getPreferenceList("pranav", 3));
    }

    @Test
    void insertionOrderDoesNotAffectRouting() {
        ConsistentHashRing ring1 = new ConsistentHashRing(100);
        ConsistentHashRing ring2 = new ConsistentHashRing(100);

        ring1.addNode("A");
        ring1.addNode("B");
        ring1.addNode("C");

        ring2.addNode("C");
        ring2.addNode("A");
        ring2.addNode("B");

        for (int i = 0; i < 1000; i++) {
            String key = "key-" + i;

            assertEquals(
                    ring1.getPreferenceList(key, 3),
                    ring2.getPreferenceList(key, 3)
            );
        }
    }

    @Test
    void primaryOwnershipStaysWithinTenPercentOfEqualShare() {
        ConsistentHashRing ring = new ConsistentHashRing(100);
        List<String> nodes = List.of("A", "B", "C");
        nodes.forEach(ring::addNode);

        int totalKeys = 10_000;
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < totalKeys; i++) {
            String owner = ring.getPreferenceList("key-" + i, 1).getFirst();
            counts.merge(owner, 1, Integer::sum);
        }

        double expected = (double) totalKeys / nodes.size();
        assertEquals(nodes.size(), counts.size());
        for (String node : nodes) {
            int actual = counts.getOrDefault(node, 0);
            double deviation = Math.abs(actual - expected) / expected;
            System.out.printf("Node %s owns %d keys (%.2f%% deviation)%n", node, actual, deviation * 100);
            assertTrue(deviation < 0.10, "Uneven primary ownership " + counts);
        }
    }

    @Test
    void addingNodeOnlyMovesKeysToNewNode() {
        ConsistentHashRing before = new ConsistentHashRing(100);
        ConsistentHashRing after = new ConsistentHashRing(100);
        for (String node : List.of("A", "B", "C")) {
            before.addNode(node);
            after.addNode(node);
        }
        after.addNode("D");

        int totalKeys = 10_000;
        int moved = 0;
        for (int i = 0; i < totalKeys; i++) {
            String key = "key-" + i;
            String oldOwner = before.getPreferenceList(key, 1).getFirst();
            String newOwner = after.getPreferenceList(key, 1).getFirst();
            if (!oldOwner.equals(newOwner)) {
                assertEquals("D", newOwner, "Unexpected new owner for " + key);
                moved++;
            }
        }

        double fraction = (double) moved / totalKeys;
        System.out.printf("Remapped %d keys (%.2f%%)%n", moved, fraction * 100);
        // This tolerance applies to this fixed set of node IDs, virtual nodes and keys.
        assertTrue(fraction > 0.15 && fraction < 0.35, "Unexpected remapped fraction " + fraction);
    }
}

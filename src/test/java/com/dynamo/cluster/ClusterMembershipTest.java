package com.dynamo.cluster;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ClusterMembershipTest {
    private final ClusterMembership membership = new ClusterMembership();
    private final NodeInfo a = new NodeInfo("A", "localhost", 9001);
    private final NodeInfo b = new NodeInfo("B", "localhost", 9002);

    @Test
    void looksUpNodesByIdEvenOnTheSameHost() {
        membership.addNode(a);
        membership.addNode(b);
        assertEquals(a, membership.getNode("A"));
        assertEquals(b, membership.getNode("B"));
    }

    @Test
    void registeringSameIdUpdatesAddress() {
        membership.addNode(a);
        var moved = new NodeInfo("A", "other-host", 9010);
        membership.addNode(moved);
        assertEquals(moved, membership.getNode("A"));
    }

    @Test
    void repeatedRemovalLeavesOtherNodesAlone() {
        membership.addNode(a);
        membership.addNode(b);
        membership.removeNode("A");
        membership.removeNode("A");
        assertThrows(IllegalArgumentException.class, () -> membership.getNode("A"));
        assertEquals(b, membership.getNode("B"));
    }

    @Test
    void registriesAreIndependentAndReportUnknownIds() {
        membership.addNode(a);
        var other = new ClusterMembership();
        var error = assertThrows(IllegalArgumentException.class, () -> other.getNode("A"));
        assertTrue(error.getMessage().contains("A"));
    }
}

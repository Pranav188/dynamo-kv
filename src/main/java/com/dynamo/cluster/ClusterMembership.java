package com.dynamo.cluster;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class ClusterMembership {
    private final Map<String, NodeInfo> nodes = new ConcurrentHashMap<>();

    public void addNode(NodeInfo node) {
        nodes.put(node.id(), node);
    }

    public void removeNode(String nodeId) {
        nodes.remove(nodeId);
    }

    public NodeInfo getNode(String nodeId) {
        NodeInfo node = nodes.get(nodeId);

        if (node == null) {
            throw new IllegalArgumentException("Unknown node: " + nodeId);
        }

        return node;
    }
}

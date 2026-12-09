package com.dynamo.partition;

import com.sun.source.tree.Tree;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public class ConsistentHashRing implements Partitioner{
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new HashSet<>();
    private final int virtualNodesPerNode;

    public ConsistentHashRing(int virtualNodesPerNode) {
        if (virtualPrivateNode <= 0) {
            throw new IllegalArgumentException("virtualNodesPerNode must be > 0")
        }
        this.virtualNodesPerNode = virtualNodesPerNode;
    }

    @Override
    public void addNode(String nodeId) {
        physicalNodes.add(nodeId);
        for (int i=0; i < virtualNodesPerNode; i++) {
            long hash = hash(nodeId + "#" + i);
            ring.put(hash, nodeId);
        }
    }

    @Override
    public void removeNode(String nodeId) {
        physicalNodes.remove(nodeId);
        for (int i = 0; i < virtualNodesPerNode; i++) {
            long hash = hash(nodeId + "#" + i);
            ring.remove(hash);
        }
    }

    @Override
    public List<String> getPreferenceList(String key, int n) {
        if (ring.isEmpty() || n <= 0) {
            return List.of();
        }

        int targetCount = Math.min(n, physicalNodes.size());
        Set<String> result = new LinkedHashSet<>();
        Map.Entry<Long, String> entry = ring.ceilingEntry(hash(key));

        while (result.size() < targetCount) {
            if (entry == null) {
                entry = ring.firstEntry();
            }
            result.add(entry.getValue());
            entry = ring.higherEntry(entry.getKey());
        }

        return new ArrayList<>(result);
    }

    private long hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            long h = 0;
            for (int i = 0; i < 8; i++) {
                h = (h << 8) | (digest[i] & 0xFF);
            }
            return h;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 algorithm not available", e);
        }
    }

}



package com.dynamo.partition;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;

public class ConsistentHashRing implements Partitioner {
    private final TreeMap<Long, String> ring = new TreeMap<>();
    private final Set<String> physicalNodes = new HashSet<>();
    private final int virtualNodesPerNode;

    public ConsistentHashRing(int virtualNodesPerNode) {
        if (virtualNodesPerNode <= 0) {
            throw new IllegalArgumentException("only positive values");
        }
        this.virtualNodesPerNode = virtualNodesPerNode;
    }

    @Override
    public void addNode(String nodeId) {
        if (physicalNodes.contains(nodeId)) {
            return;
        }

        Map<Long, String> virtualNodes = new HashMap<>();

        for (int i = 0; i < virtualNodesPerNode; i++) {
            long position = hash(nodeId + "#" + i);

            if (ring.containsKey(position) || virtualNodes.containsKey(position)) {
                throw new IllegalStateException("Virtual node hash collision");
            }

            virtualNodes.put(position, nodeId);
        }

        ring.putAll(virtualNodes);
        physicalNodes.add(nodeId);
    }

    @Override
    public void removeNode(String nodeId) {
        if (!physicalNodes.contains(nodeId)) {
            return;
        }

        for (int i = 0; i < virtualNodesPerNode; i++) {
            long position = hash(nodeId + "#" + i);
            ring.remove(position);
        }

        physicalNodes.remove(nodeId);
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

            return ByteBuffer.wrap(digest).getLong();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("MD5 algorithm unavailable", e);
        }
    }
}

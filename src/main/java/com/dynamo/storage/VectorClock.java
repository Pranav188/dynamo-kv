package com.dynamo.storage;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class VectorClock {

    private VectorClock() {}

    public static Map<String, Long> increment(Map<String, Long> clock, String nodeId) {
        Objects.requireNonNull(clock, "Clock cannot be null");
        Objects.requireNonNull(nodeId, "NodeId cannot be null");

        Map<String, Long> updated = new HashMap<>(clock);

        long current = updated.getOrDefault(nodeId, 0L);

        updated.put(nodeId, Math.incrementExact(current));

        return Map.copyOf(updated);
    }

    public static Map<String, Long> merge(List<Map<String, Long>> clocks) {
        Objects.requireNonNull(clocks, "Clocks cannot be null");

        Map<String, Long> merged = new HashMap<>();

        for (Map<String, Long> clock : clocks) {
            for (Map.Entry<String, Long> entry : clock.entrySet()) {

                String nodeId = entry.getKey();
                long counter = entry.getValue();

                merged.merge(nodeId, counter, Math::max);
            }
        }
        return Map.copyOf(merged);
    }
}

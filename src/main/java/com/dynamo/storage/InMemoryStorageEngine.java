package com.dynamo.storage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

public class InMemoryStorageEngine implements StorageEngine {

    private final ConcurrentHashMap<String, List<VersionedValue>> store = new ConcurrentHashMap<>();

    @Override
    public List<VersionedValue> get(String key) {
        Objects.requireNonNull(key, "Key cannot be null");

        return store.getOrDefault(key, List.of());
    }

    @Override
    public void put(String key, VersionedValue value) {
        Objects.requireNonNull(key, "Key cannot be null");
        Objects.requireNonNull(value, "Value cannot be null");

        store.compute(key, (k, existing) -> {
            if (existing == null) {
                return List.of(value);
            }

            List<VersionedValue> updated = new ArrayList<>();

            for (VersionedValue current : existing) {
                boolean currentCoversIncoming =
                        covers(current.version(), value.version());

                boolean incomingCoversCurrent =
                        covers(value.version(), current.version());

                if (currentCoversIncoming && incomingCoversCurrent) {
                    if (!current.value().equals(value.value())) {
                        throw new IllegalStateException(
                                "Different values share the same version"
                        );
                    }

                    return existing;
                }

                if (currentCoversIncoming) {
                    return existing;
                }

                if (!incomingCoversCurrent) {
                    updated.add(current);
                }
            }

            updated.add(value);

            return List.copyOf(updated);
        });
    }

    private boolean covers(Map<String, Long> a, Map<String, Long> b) {
        for (Map.Entry<String, Long> entry : b.entrySet()) {
            String nodeId = entry.getKey();
            long counter = entry.getValue();

            if (a.getOrDefault(nodeId, 0L) < counter) {
                return false;
            }
        }

        return true;
    }
}

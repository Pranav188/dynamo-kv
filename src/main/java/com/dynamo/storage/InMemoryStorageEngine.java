package com.dynamo.storage;

import java.util.List;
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

            return VersionReconciler.reconcile(existing, value);
        });
    }
}

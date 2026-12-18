package com.dynamo.storage;

import java.util.List;

public interface StorageEngine {
    void put(String key, VersionedValue value);

    List<VersionedValue> get(String key);
}

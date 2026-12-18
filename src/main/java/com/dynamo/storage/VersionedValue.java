package com.dynamo.storage;

import java.util.Map;
import java.util.Objects;

public record VersionedValue(
        String value,
        Map<String, Long> version
) {
    public VersionedValue {
        Objects.requireNonNull(value, "Value cannot be null");
        Objects.requireNonNull(version, "Version cannot be null");

        version = Map.copyOf(version);

        for (long counter : version.values()) {
            if (counter < 0) {
                throw new IllegalArgumentException("Version counters cannot be negative");
            }
        }
    }
}

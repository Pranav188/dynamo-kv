package com.dynamo.storage;

import java.util.*;

public final class VersionReconciler {

    // A private constructor that prevents other classes from creating objects of this class.
    private VersionReconciler() {}

    public static List<VersionedValue> reconcile(List<VersionedValue> existing, VersionedValue incoming) {

        List<VersionedValue> updated = new ArrayList<>();

        for (VersionedValue current : existing) {
            boolean currentCoversIncoming = covers(current.version(), incoming.version());
            boolean incomingCoversCurrent = covers(incoming.version(), current.version());

            if (currentCoversIncoming && incomingCoversCurrent) {
                if (!current.value().equals(incoming.value())) {
                    throw new IllegalStateException("Versions are not sharing the same value");
                }
                return List.copyOf(existing);
            }

            if (currentCoversIncoming) {
                return List.copyOf(existing);
            }

            if (!incomingCoversCurrent) {
                updated.add(current);
            }
        }
        updated.add(incoming);
        return List.copyOf(updated);
    }
    // a and b are vector clocks.
    private static boolean covers(Map<String, Long> a, Map<String, Long> b) {
        for (Map.Entry<String, Long> entry : b.entrySet()) {
            String nodeId = entry.getKey();
            long counter = entry.getValue();

            if (a.getOrDefault(nodeId, 0L) < counter) {
                return false;
            }

        }
        return true;
    }

    public static List<VersionedValue> missingVersions(List<VersionedValue> replicaVersions, List<VersionedValue> reconciledVersions) {
        Objects.requireNonNull(replicaVersions);
        Objects.requireNonNull(reconciledVersions);

        List<VersionedValue> missing = new ArrayList<>();

        for (VersionedValue candidate : reconciledVersions) {

            boolean alreadyCovered = false;

            for (VersionedValue existing : replicaVersions) {
                if (covers(existing.version(), candidate.version())) {
                    alreadyCovered = true;
                    break;
                }
            }
            if (!alreadyCovered) {
                missing.add(candidate);
            }
        }

        return List.copyOf(missing);
    }
}

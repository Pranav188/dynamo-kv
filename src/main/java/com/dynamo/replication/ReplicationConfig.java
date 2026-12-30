package com.dynamo.replication;

public record ReplicationConfig(int n, int r, int w) {

    public ReplicationConfig {
        if (n <= 0) {
            throw new IllegalArgumentException("Replication factor must be positive");
        }

        if (r <= 0 || r > n) {
            throw new IllegalArgumentException("Invalid read quorum");
        }

        if (w <= 0 || w > n) {
            throw new IllegalArgumentException("Invalid write quorum");
        }

        if ((long) r + w <= n) {
            throw new IllegalArgumentException("Read and write quorums must overlap");
        }
    }
}

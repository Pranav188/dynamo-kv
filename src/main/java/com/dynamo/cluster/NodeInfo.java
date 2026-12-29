package com.dynamo.cluster;

public record NodeInfo(String id, String host, int port) {

    public NodeInfo {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("invalid node id");
        }

        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("invalid host");
        }

        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("invalid port");
        }
    }
}

package com.dynamo.cluster;

import com.dynamo.partition.Partitioner;
import com.dynamo.storage.VersionedValue;
import com.dynamo.transport.NodeClient;
import com.dynamo.transport.Response;

import java.io.IOException;
import java.util.Objects;

public class Router {

    // object composition
    private final Partitioner partitioner;
    private final ClusterMembership membership;
    private  final NodeClient client;

    public Router (Partitioner partitioner, ClusterMembership membership, NodeClient client) {
        this.partitioner = Objects.requireNonNull(partitioner);
        this.membership = Objects.requireNonNull(membership);
        this.client = Objects.requireNonNull(client);
    }


    private NodeInfo resolveNode(String key) {
        var nodes = partitioner.getPreferenceList(key, 1);

        if (nodes.isEmpty()) {
            throw new IllegalStateException("No nodes available in this hash ring");
        }

        return membership.getNode(nodes.getFirst());
    }


    public Response get(String key) throws IOException {
        NodeInfo node = resolveNode(key);

        return client.get(node.host(), node.port(), key);
    }

    public Response put(String key, VersionedValue value) throws IOException{
        NodeInfo node = resolveNode(key);

        return client.put(node.host(), node.port(), key, value);
    }

}

package com.dynamo.replication;

import com.dynamo.cluster.ClusterMembership;
import com.dynamo.cluster.NodeInfo;
import com.dynamo.partition.Partitioner;
import com.dynamo.storage.VersionReconciler;
import com.dynamo.storage.VersionedValue;
import com.dynamo.transport.NodeClient;
import com.dynamo.transport.Response;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

public class Coordinator {

    private final Partitioner partitioner;
    private final ClusterMembership membership;
    private final NodeClient client;
    private final ReplicationConfig config;
    private final Executor executor = Thread::startVirtualThread;
    private static final long RPC_TIMEOUT_MS = 2000;

    public Coordinator(Partitioner partitioner, ClusterMembership membership,
                       NodeClient client, ReplicationConfig config) {
        this.partitioner = Objects.requireNonNull(partitioner);
        this.membership = Objects.requireNonNull(membership);
        this.client = Objects.requireNonNull(client);
        this.config = Objects.requireNonNull(config);
    }

    private List<NodeInfo> resolveReplicas(String key) {
        List<String> nodeIds = partitioner.getPreferenceList(key, config.n());

        if (nodeIds.size() < config.n()) {
            throw new IllegalStateException("Insufficient nodes for replication");
        }

        List<NodeInfo> replicas = new ArrayList<>();

        for (String nodeId : nodeIds) {
            replicas.add(membership.getNode(nodeId));
        }
        return List.copyOf(replicas);
    }

    private CompletableFuture<Response> sendAsyncPut(NodeInfo node, String key, VersionedValue value) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return client.put(node.host(), node.port(), key, value);
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, executor).orTimeout(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private CompletableFuture<Response> sendAsyncGet(NodeInfo node, String key) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                return client.get(node.host(), node.port(), key);
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, executor).orTimeout(RPC_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    public CompletableFuture<Response> put(String key, VersionedValue value) {
        List<NodeInfo> replicas = resolveReplicas(key);

        WriteQuorum quorum = new WriteQuorum();
        for (NodeInfo node : replicas) {
            sendAsyncPut(node, key, value).whenComplete((response, error) ->
                    quorum.record(node.id(), response, error));
        }
        return quorum.result;
    }

    public CompletableFuture<Response> get(String key) {
        List<NodeInfo> replicas = resolveReplicas(key);
        ReadQuorum quorum = new ReadQuorum();
        for (NodeInfo node : replicas) {
            sendAsyncGet(node, key).whenComplete((response, error) ->
                    quorum.record(node.id(), response, error));
        }
        return quorum.result;
    }

    // Each PUT has its own counters and lock. Network calls run outside the lock.
    private final class WriteQuorum {
        private final CompletableFuture<Response> result = new CompletableFuture<>();
        private final Map<String, Throwable> failures = new HashMap<>();
        private int successes;

        private synchronized void record(String nodeId, Response response, Throwable error) {
            if (result.isDone()) {
                return;
            }

            if (error == null && response instanceof Response.Ok) {
                if (++successes >= config.w()) {
                    result.complete(new Response.Ok());
                }
                return;
            }

            Throwable cause = failureCause(response, error);
            failures.put(nodeId, cause);
            if (config.n() - failures.size() < config.w()) {
                result.completeExceptionally(new QuorumFailureException(
                        config.w(), successes, failures, cause));
            }
        }
    }

    private final class ReadQuorum {

        private final CompletableFuture<Response> result = new CompletableFuture<>();

        private final Map<String, Throwable> failures = new HashMap<>();

        private List<VersionedValue> versions = List.of();

        private int successes;

        private synchronized void record(String nodeId, Response response, Throwable error) {

            if (result.isDone()) {
                return;
            }

            if (error == null && response instanceof Response.Values values) {
                try {
                    for (VersionedValue value : values.values()) {
                        versions = VersionReconciler.reconcile(versions, value);
                    }
                } catch (IllegalStateException e) {
                    result.completeExceptionally(e);
                    return;
                }

                successes++;
            } else if (error == null && response instanceof Response.NotFound) {
                successes++;
            } else {
                Throwable cause = failureCause(response, error);
                failures.put(nodeId, cause);

                if (config.n() - failures.size() < config.r()) {
                    result.completeExceptionally(
                            QuorumFailureException.forRead(config.r(), successes, failures, cause));
                }
                return;
            }

            if (successes >= config.r()) {
                if (versions.isEmpty()) {
                    result.complete(new Response.NotFound());
                } else {
                    result.complete(new Response.Values(versions));
                }
            }
        }
    }

    private static Throwable failureCause(Response response, Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        if (error != null) {
            return error;
        }
        if (response instanceof Response.Error failure) {
            return new IllegalStateException(failure.code().name());
        }
        return new IllegalStateException("Unexpected replica response");
    }
}

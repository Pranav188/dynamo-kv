package com.dynamo.replication;

import com.dynamo.cluster.ClusterMembership;
import com.dynamo.cluster.NodeInfo;
import com.dynamo.partition.Partitioner;
import com.dynamo.storage.VectorClock;
import com.dynamo.storage.VersionReconciler;
import com.dynamo.storage.VersionedValue;
import com.dynamo.transport.NodeClient;
import com.dynamo.transport.Response;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class Coordinator {

    private final String localNodeId;
    private final AtomicLong localCounter = new AtomicLong(0);
    private final Partitioner partitioner;
    private final ClusterMembership membership;
    private final NodeClient client;
    private final ReplicationConfig config;
    private final Executor executor = Thread::startVirtualThread;
    private static final long RPC_TIMEOUT_MS = 2000;

    public Coordinator(String localNodeId, Partitioner partitioner, ClusterMembership membership,
                       NodeClient client, ReplicationConfig config) {
        if (localNodeId == null || localNodeId.isBlank()) {
            throw new IllegalArgumentException("Invalid local node ID");
        }
        this.localNodeId = localNodeId;
        this.partitioner = Objects.requireNonNull(partitioner);
        this.membership = Objects.requireNonNull(membership);
        this.client = Objects.requireNonNull(client);
        this.config = Objects.requireNonNull(config);
    }

    private Map<String, Long> nextVersion(Map<String, Long> context) {
        Objects.requireNonNull(context, "Context cannot be null");

        Map<String, Long> snapshot = Map.copyOf(context);

        for (Map.Entry<String, Long> entry : snapshot.entrySet()) {
            if (entry.getKey().isBlank()) {
                throw new IllegalArgumentException("Node ID is invalid");
            }
            if (entry.getValue() < 0) {
                throw new IllegalArgumentException("Version counters cannot be negative");
            }
        }

        long incoming = snapshot.getOrDefault(localNodeId, 0L);

        long next = localCounter.updateAndGet(current ->
                Math.incrementExact(Math.max(current, incoming))
        );

        Map<String, Long> updated = new HashMap<>(snapshot);
        updated.put(localNodeId, next);

        return Map.copyOf(updated);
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

    private void repairReplicas(String key, Map<String, List<VersionedValue>> replicaVersions,
                                List<VersionedValue> reconciledVersions) {
        for (var entry : replicaVersions.entrySet()) {
            String nodeId = entry.getKey();
            List<VersionedValue> existing = entry.getValue();

            List<VersionedValue> missing = VersionReconciler.missingVersions(existing, reconciledVersions);
            if (missing.isEmpty()) {
                continue;
            }

            NodeInfo node;
            try {
                node = membership.getNode(nodeId);
            } catch (IllegalArgumentException removed) {
                // The replica left the cluster after answering the read.
                continue;
            }

            for (VersionedValue value : missing) {
                sendAsyncPut(node, key, value).whenComplete((response, error) -> {
                    if (error != null || !(response instanceof Response.Ok)) {
                        Throwable cause = failureCause(response, error);
                        System.err.println("Read repair failed for node " + nodeId + ": " + cause);
                    }
                });
            }
        }
    }

    public CompletableFuture<Response> put(
            String key,
            String value,
            Map<String, Long> context) {

        Objects.requireNonNull(key, "Key cannot be null");
        Objects.requireNonNull(value, "Value cannot be null");
        Objects.requireNonNull(context, "Context cannot be null");

        List<NodeInfo> replicas = resolveReplicas(key);

        Map<String, Long> version = nextVersion(context);

        VersionedValue versionedValue = new VersionedValue(value, version);

        WriteQuorum quorum = new WriteQuorum();

        for (NodeInfo node : replicas) {
            sendAsyncPut(node, key, versionedValue)
                    .whenComplete((response, error) ->
                            quorum.record(node.id(), response, error));
        }

        return quorum.result;
    }

    public CompletableFuture<Response> putResolved(String key, String value, List<VersionedValue> siblings) {
        Objects.requireNonNull(siblings, "Siblings cannot be null");

        if (siblings.isEmpty()) {
            throw new IllegalArgumentException("Siblings arg cannot be empty");
        }

        List<Map<String, Long>> clocks = new ArrayList<>();

        for (VersionedValue sibling : siblings) {
            clocks.add(sibling.version());
        }

        Map<String, Long> context = VectorClock.merge(clocks);

        return put(key, value, context);
    }

    public CompletableFuture<Response> get(String key) {
        List<NodeInfo> replicas = resolveReplicas(key);
        ReadQuorum quorum = new ReadQuorum(key);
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

        private final String key;

        private final Map<String, List<VersionedValue>> replicaVersions = new HashMap<>();

        private final CompletableFuture<Response> result = new CompletableFuture<>();

        private final Map<String, Throwable> failures = new HashMap<>();

        private List<VersionedValue> versions = List.of();

        private int successes;

        private ReadQuorum(String key) {
            this.key = key;
        }

        // responsible for processing the outcome of each individual replica's GET request
        private void record(String nodeId, Response response, Throwable error) {
            Map<String, List<VersionedValue>> replicaSnapshot;
            List<VersionedValue> versionSnapshot;

            synchronized (this) {
                if (result.isCompletedExceptionally()) {
                    return;
                }

                boolean lateResponse = result.isDone();

                if (error == null && response instanceof Response.Values values) {
                    try {
                        replicaVersions.put(nodeId, values.values());
                        for (VersionedValue value : values.values()) {
                            versions = VersionReconciler.reconcile(versions, value);
                        }
                    } catch (IllegalStateException e) {
                        result.completeExceptionally(e);
                        return;
                    }

                    successes++;
                } else if (error == null && response instanceof Response.NotFound) {
                    replicaVersions.put(nodeId, List.of());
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

                if (successes < config.r()) {
                    return;
                }

                if (versions.isEmpty()) {
                    if (!lateResponse) {
                        result.complete(new Response.NotFound());
                    }
                    return;
                }

                replicaSnapshot = Map.copyOf(replicaVersions);
                versionSnapshot = List.copyOf(versions);

                if (!lateResponse) {
                    if (!result.complete(new Response.Values(versionSnapshot))) {
                        return;
                    }
                }

            } // Release monitor

            repairReplicas(key, replicaSnapshot, versionSnapshot);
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

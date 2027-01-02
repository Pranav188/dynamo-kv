package com.dynamo.replication;

import com.dynamo.cluster.ClusterMembership;
import com.dynamo.cluster.NodeInfo;
import com.dynamo.partition.ConsistentHashRing;
import com.dynamo.storage.VersionedValue;
import com.dynamo.transport.NodeClient;
import com.dynamo.transport.Response;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class CoordinatorTest {
    private final CountDownLatch started = new CountDownLatch(3);
    private final CountDownLatch release = new CountDownLatch(1);
    private final VersionedValue value = new VersionedValue("v", Map.of("A", 1L));

    private Coordinator coordinator(int w, NodeClient client) {
        var ring = new ConsistentHashRing(10);
        var membership = new ClusterMembership();
        for (int i = 1; i <= 3; i++) {
            String id = "node" + i;
            ring.addNode(id);
            membership.addNode(new NodeInfo(id, "localhost", 9000 + i));
        }
        return new Coordinator("node1", ring, membership, client, new ReplicationConfig(3, 2, w));
    }

    @Test
    void resolutionRequiresAtLeastOneSibling() {
        var coordinator = coordinator(3, new NodeClient());
        assertThrows(NullPointerException.class, () -> coordinator.putResolved("key", "v", null));
        assertThrows(IllegalArgumentException.class, () -> coordinator.putResolved("key", "v", List.of()));
    }

    @Test
    void concurrentWritesAllocateOneDistinctClockPerWriteAcrossAllReplicas() throws Exception {
        int count = 64;
        var gate = new CyclicBarrier(count);
        var deliveries = new ConcurrentHashMap<String, Map<Integer, VersionedValue>>();
        var coordinator = coordinator(3, new NodeClient() {
            @Override
            public Response put(String host, int port, String key, VersionedValue item) {
                deliveries.computeIfAbsent(item.value(), ignored -> new ConcurrentHashMap<>())
                        .put(port, item);
                return new Response.Ok();
            }
        });
        var context = Map.of("node1", 8L, "B", 4L);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var results = new ArrayList<Future<Response>>();
            for (int i = 0; i < count; i++) {
                String payload = "write-" + i;
                results.add(pool.submit(() -> {
                    gate.await(3, TimeUnit.SECONDS);
                    return coordinator.put("key", payload, context).get(3, TimeUnit.SECONDS);
                }));
            }
            for (var result : results) {
                assertEquals(new Response.Ok(), result.get());
            }
        }

        var counters = new HashSet<Long>();
        for (int i = 0; i < count; i++) {
            var replicas = deliveries.get("write-" + i);
            assertEquals(Set.of(9001, 9002, 9003), replicas.keySet());
            assertEquals(1, Set.copyOf(replicas.values()).size());
            var clock = replicas.get(9001).version();
            assertEquals(4L, clock.get("B"));
            assertTrue(counters.add(clock.get("node1")), "Reused clock " + clock);
        }
        for (long counter = 9; counter < 9 + count; counter++) {
            assertTrue(counters.contains(counter), "Missing counter " + counter);
        }
    }

    @Test
    void invalidContextsNeverReachReplicasOrAdvanceTheCounter() throws Exception {
        var writes = new ConcurrentLinkedQueue<VersionedValue>();
        var coordinator = coordinator(3, new NodeClient() {
            @Override
            public Response put(String host, int port, String key, VersionedValue item) {
                writes.add(item);
                return new Response.Ok();
            }
        });

        for (var context : List.of(Map.of("node1", -1L), Map.of("node1", 8L, "B", -3L),
                Map.of("", 1L), Map.of(" \t", 1L))) {
            assertThrows(IllegalArgumentException.class, () -> coordinator.put("key", "bad", context));
        }
        assertThrows(NullPointerException.class, () -> coordinator.put("key", "bad", null));
        var nullKey = new HashMap<String, Long>();
        nullKey.put(null, 1L);
        assertThrows(NullPointerException.class, () -> coordinator.put("key", "bad", nullKey));
        var nullValue = new HashMap<String, Long>();
        nullValue.put("B", null);
        assertThrows(NullPointerException.class, () -> coordinator.put("key", "bad", nullValue));
        assertThrows(ArithmeticException.class,
                () -> coordinator.put("key", "bad", Map.of("node1", Long.MAX_VALUE)));
        assertTrue(writes.isEmpty());

        var reply = coordinator.put("key", "valid", Map.of("node1", 0L)).get(3, TimeUnit.SECONDS);
        assertEquals(new Response.Ok(), reply);
        assertEquals(3, writes.size());
        var expected = new VersionedValue("valid", Map.of("node1", 1L));
        writes.forEach(item -> assertEquals(expected, item));
    }

    @Test
    void rejectsMissingOrBlankLocalNodeId() {
        var ring = new ConsistentHashRing(10);
        var membership = new ClusterMembership();
        var client = new NodeClient();
        var config = new ReplicationConfig(3, 2, 2);
        for (String id : new String[]{null, "", "   "}) {
            assertThrows(IllegalArgumentException.class,
                    () -> new Coordinator(id, ring, membership, client, config));
        }
    }

    @Test
    void rejectsInsufficientMembershipBeforeSendingWrites() {
        var coordinator = new Coordinator("node1", new ConsistentHashRing(10), new ClusterMembership(),
                new NodeClient(), new ReplicationConfig(3, 2, 2));
        assertThrows(IllegalStateException.class, () -> coordinator.put("key", value.value(), value.version()));
    }

    private NodeClient slowFirstReplica(boolean rejectOthers) {
        return new NodeClient() {
            @Override
            public Response put(String host, int port, String key, VersionedValue item) throws IOException {
                started.countDown();
                if (port == 9001) {
                    try {
                        release.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IOException(e);
                    }
                } else if (rejectOthers) {
                    if (port == 9002) throw new IOException("offline");
                    return new Response.Error(Response.ErrorCode.VERSION_CONFLICT);
                }
                return new Response.Ok();
            }
        };
    }

    @Test
    void twoAcksSucceedWhileThirdIsPending() throws Exception {
        try {
            var result = coordinator(2, slowFirstReplica(false)).put("key", value.value(), value.version());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertEquals(new Response.Ok(), result.get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void conflictAndNetworkFailureMakeQuorumImpossibleBeforeThirdReply() throws Exception {
        try {
            var result = coordinator(2, slowFirstReplica(true)).put("key", value.value(), value.version());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            var failure = assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
            var quorum = assertInstanceOf(QuorumFailureException.class, failure.getCause());
            assertEquals(2, quorum.required());
            assertEquals(0, quorum.acknowledged());
            assertEquals(2, quorum.failures().size());
            assertInstanceOf(IOException.class, quorum.failures().get("node2"));
            assertEquals("VERSION_CONFLICT", quorum.failures().get("node3").getMessage());
            assertTrue(quorum.failures().containsValue(quorum.getCause()));
            assertThrows(UnsupportedOperationException.class, () -> quorum.failures().clear());
        } finally {
            release.countDown();
        }
    }

    @Test
    void allThreeRequiredWhenWIsThree() throws Exception {
        try {
            var result = coordinator(3, slowFirstReplica(false)).put("key", value.value(), value.version());
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> result.get(150, TimeUnit.MILLISECONDS));
            release.countDown();
            assertEquals(new Response.Ok(), result.get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void simultaneousFailuresFreezeAtTheQuorumDecision() throws Exception {
        var client = new NodeClient() {
            @Override
            public Response put(String host, int port, String key, VersionedValue item) throws IOException {
                started.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                throw new IOException("offline " + port);
            }
        };
        var result = coordinator(2, client).put("key", value.value(), value.version());
        try {
            assertTrue(started.await(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
        var failure = assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
        var quorum = assertInstanceOf(QuorumFailureException.class, failure.getCause());
        assertEquals(2, quorum.failures().size());
        quorum.failures().forEach((id, cause) ->
                assertEquals("offline 900" + id.substring(4), cause.getMessage()));
    }

    private void verifyLateRepair(Response initial, Response late, Map<Integer, VersionedValue> expected,
                                  boolean failRepair) throws Exception {
        var repairs = new LinkedBlockingQueue<Map.Entry<Integer, VersionedValue>>();
        var client = new NodeClient() {
            @Override
            public Response get(String host, int port, String key) throws IOException {
                if (port != 9003) return initial;
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                return late;
            }

            @Override
            public Response put(String host, int port, String key, VersionedValue item) throws IOException {
                repairs.add(Map.entry(port, item));
                if (failRepair) throw new IOException("simulated repair failure");
                return new Response.Ok();
            }
        };

        var read = coordinator(2, client).get("key");
        assertEquals(initial, read.get(1, TimeUnit.SECONDS));
        assertTrue(repairs.isEmpty());
        release.countDown();
        var remaining = new HashMap<>(expected);
        while (!remaining.isEmpty()) {
            var repair = repairs.poll(2, TimeUnit.SECONDS);
            assertNotNull(repair, "Missing repairs: " + remaining);
            assertEquals(remaining.remove(repair.getKey()), repair.getValue());
        }
        assertEquals(initial, read.join());
    }

    @Test
    void lateStaleReplicaReceivesCurrentVersion() throws Exception {
        var newer = new VersionedValue("new", Map.of("A", 2L));
        verifyLateRepair(new Response.Values(List.of(newer)), new Response.Values(List.of(value)),
                Map.of(9003, newer), false);
    }

    @Test
    void lateNewerVersionRepairsBothEarlierReplicas() throws Exception {
        var newer = new VersionedValue("new", Map.of("A", 2L));
        verifyLateRepair(new Response.Values(List.of(value)), new Response.Values(List.of(newer)),
                Map.of(9001, newer, 9002, newer), false);
    }

    @Test
    void lateSiblingTriggersRepairInBothDirections() throws Exception {
        var sibling = new VersionedValue("other", Map.of("B", 1L));
        verifyLateRepair(new Response.Values(List.of(value)), new Response.Values(List.of(sibling)),
                Map.of(9001, sibling, 9002, sibling, 9003, value), false);
    }

    @Test
    void lateValueRepairsEarlierMissingReplies() throws Exception {
        verifyLateRepair(new Response.NotFound(), new Response.Values(List.of(value)),
                Map.of(9001, value, 9002, value), false);
    }

    @Test
    void failedRepairOfLateMissingReplicaLeavesReadSuccessful() throws Exception {
        verifyLateRepair(new Response.Values(List.of(value)), new Response.NotFound(),
                Map.of(9003, value), true);
    }

    @Test
    void readCompletesWhileRepairIsBlocked() throws Exception {
        var repairing = new CompletableFuture<Integer>();
        var client = new NodeClient() {
            @Override
            public Response get(String host, int port, String key) throws IOException {
                if (port == 9003) throw new IOException("offline");
                if (port == 9002) return new Response.NotFound();
                return new Response.Values(List.of(value));
            }

            @Override
            public Response put(String host, int port, String key, VersionedValue item) throws IOException {
                repairing.complete(port);
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                return new Response.Ok();
            }
        };
        try {
            var result = coordinator(2, client).get("key");
            assertEquals(9002, repairing.get(1, TimeUnit.SECONDS));
            assertEquals(new Response.Values(List.of(value)), result.get(1, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    private CompletableFuture<Response> read(Response first, Response second) {
        return coordinator(2, new NodeClient() {
            @Override
            public Response put(String host, int port, String key, VersionedValue item) {
                return new Response.Ok();
            }

            @Override
            public Response get(String host, int port, String key) throws IOException {
                started.countDown();
                if (port == 9001) return first;
                if (port == 9002) return second;
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                throw new IOException("offline");
            }
        }).get("key");
    }

    @org.junit.jupiter.api.AfterEach
    void releasePendingReplica() {
        release.countDown();
    }

    @Test
    void missingReplicaCountsTowardsReadQuorum() throws Exception {
        var found = new Response.Values(List.of(value));
        var result = read(found, new Response.NotFound());
        assertTrue(started.await(1, TimeUnit.SECONDS));
        assertEquals(found, result.get(1, TimeUnit.SECONDS));
    }

    @Test
    void twoMissingRepliesReturnNotFound() throws Exception {
        var missing = new Response.NotFound();
        assertEquals(missing, read(missing, missing).get(1, TimeUnit.SECONDS));
    }

    @Test
    void dropsStaleVersionAndKeepsConcurrentSibling() throws Exception {
        var newer = new VersionedValue("new", Map.of("A", 2L));
        var sibling = new VersionedValue("other", Map.of("B", 1L));
        var result = read(new Response.Values(List.of(value, sibling)),
                new Response.Values(List.of(newer)));
        var found = assertInstanceOf(Response.Values.class, result.get(1, TimeUnit.SECONDS));
        assertEquals(2, found.values().size());
        assertEquals(Set.of(newer, sibling), Set.copyOf(found.values()));
    }

    @Test
    void multipleVersionsFromOneReplicaStillCountAsOneReply() {
        var sibling = new VersionedValue("other", Map.of("B", 1L));
        var result = read(new Response.Values(List.of(value, sibling)),
                new Response.Error(Response.ErrorCode.VERSION_CONFLICT));
        release.countDown();
        var error = assertThrows(ExecutionException.class, () -> result.get(3, TimeUnit.SECONDS));
        var failure = assertInstanceOf(QuorumFailureException.class, error.getCause());
        assertTrue(failure.getMessage().startsWith("Read quorum failed"));
        assertEquals(Set.of("node2", "node3"), failure.failures().keySet());
    }

    @Test
    void conflictingValuesAtSameClockFailTheRead() {
        var conflict = new VersionedValue("different", value.version());
        var result = read(new Response.Values(List.of(value)), new Response.Values(List.of(conflict)));
        var error = assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
        assertEquals(IllegalStateException.class, error.getCause().getClass());
    }
}

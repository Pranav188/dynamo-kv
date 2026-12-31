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
        return new Coordinator(ring, membership, client, new ReplicationConfig(3, 2, w));
    }

    @Test
    void rejectsInsufficientMembershipBeforeSendingWrites() {
        var coordinator = new Coordinator(new ConsistentHashRing(10), new ClusterMembership(),
                new NodeClient(), new ReplicationConfig(3, 2, 2));
        assertThrows(IllegalStateException.class, () -> coordinator.put("key", value));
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
            var result = coordinator(2, slowFirstReplica(false)).put("key", value);
            assertTrue(started.await(3, TimeUnit.SECONDS));
            assertEquals(new Response.Ok(), result.get(3, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void conflictAndNetworkFailureMakeQuorumImpossibleBeforeThirdReply() throws Exception {
        try {
            var result = coordinator(2, slowFirstReplica(true)).put("key", value);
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
            var result = coordinator(3, slowFirstReplica(false)).put("key", value);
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
        var result = coordinator(2, client).put("key", value);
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

    // The third replica stays pending until the test releases it.
    private CompletableFuture<Response> read(Response first, Response second) {
        return coordinator(2, new NodeClient() {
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

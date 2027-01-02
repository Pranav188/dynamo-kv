package com.dynamo.transport;

import com.dynamo.cluster.ClusterMembership;
import com.dynamo.cluster.NodeInfo;
import com.dynamo.cluster.Router;
import com.dynamo.partition.ConsistentHashRing;
import com.dynamo.replication.Coordinator;
import com.dynamo.replication.QuorumFailureException;
import com.dynamo.replication.ReplicationConfig;
import com.dynamo.storage.VersionedValue;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.*;

class RouterIntegrationTest {
    private final ConsistentHashRing ring = new ConsistentHashRing(100);
    private final ClusterMembership membership = new ClusterMembership();
    private final NodeClient client = new NodeClient();
    private final Router router = new Router(ring, membership, client);

    @Test
    void silentReplicaHitsRpcDeadlineBeforeSocketReadTimeout() throws Exception {
        var address = InetAddress.getLoopbackAddress();
        try (var silent = new ServerSocket(0, 1, address)) {
            silent.setSoTimeout(3000);
            ring.addNode("A");
            membership.addNode(new NodeInfo("A", address.getHostAddress(), silent.getLocalPort()));
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(1, 1, 1));
            var value = new VersionedValue("Pranav", Map.of("A", 1L));
            long start = System.nanoTime();
            var write = coordinator.put("name", "Pranav", Map.of());
            try (var peer = silent.accept()) {
                peer.setSoTimeout(3000);
                assertEquals(RequestCodec.encodePut("name", value),
                        MessageFramer.readMessage(new DataInputStream(peer.getInputStream())));
                // Keep the connection open without sending an acknowledgement.
                var failure = assertThrows(ExecutionException.class, () -> write.get(4, TimeUnit.SECONDS));
                long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                var quorum = assertInstanceOf(QuorumFailureException.class, failure.getCause());
                assertInstanceOf(TimeoutException.class, quorum.getCause());
                assertSame(quorum.getCause(), quorum.failures().get("A"));
                assertTrue(elapsed >= 1900 && elapsed < 4000, "Elapsed ms: " + elapsed);
            }
        }
    }

    @Test
    void quorumWriteReachesBothLiveServersWhenThirdIsOffline() throws Exception {
        try (var a = new Server("A"); var b = new Server("B")) {
            try (var c = new Server("C")) {
                // Close C before the write but keep its address on the ring.
            }
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 2, 2));
            var value = new VersionedValue("Pranav", Map.of("A", 1L));
            assertEquals(new Response.Ok(), coordinator.put("name", "Pranav", Map.of()).get(5, TimeUnit.SECONDS));
            for (var node : List.of(a.info, b.info)) {
                assertEquals(new Response.Values(List.of(value)),
                        client.get(node.host(), node.port(), "name"));
            }
        }
    }

    @Test
    void overlappingWritesThroughOneCoordinatorConvergeOnTheHighestCounter() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 2, 3));
            var writes = new ArrayList<CompletableFuture<Response>>();
            for (int i = 1; i <= 12; i++) {
                writes.add(coordinator.put("name", "v" + i, Map.of("B", 4L)));
            }
            for (var write : writes) {
                assertEquals(new Response.Ok(), write.get(5, TimeUnit.SECONDS));
            }
            var latest = new VersionedValue("v12", Map.of("A", 12L, "B", 4L));
            for (var node : List.of(a.info, b.info, c.info)) {
                assertEquals(new Response.Values(List.of(latest)),
                        client.get(node.host(), node.port(), "name"));
            }
        }
    }

    @Test
    void allReplicasReceiveTheSameClockBeyondIntegerRange() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 2, 3));
            var context = Map.of("A", 2_147_483_647L, "B", 4L);
            var expected = new VersionedValue("Rahul", Map.of("A", 2_147_483_648L, "B", 4L));
            assertEquals(new Response.Ok(),
                    coordinator.put("name", "Rahul", context).get(5, TimeUnit.SECONDS));
            for (var node : List.of(a.info, b.info, c.info)) {
                assertEquals(new Response.Values(List.of(expected)),
                        client.get(node.host(), node.port(), "name"));
            }
        }
    }

    @Test
    void readRepairsStaleAndMissingReplicasWithoutChangingTheClock() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 3, 2));
            putDirectly(a, new VersionedValue("old", Map.of("B", 1L)));
            var latest = new VersionedValue("new", Map.of("B", 2L));
            putDirectly(b, latest);
            var expected = new Response.Values(List.of(latest));
            assertEquals(expected, coordinator.get("name").get(5, TimeUnit.SECONDS));

            awaitVersions(a.info, latest);
            awaitVersions(c.info, latest);
        }
    }

    // Poll directly so verification cannot trigger another repair.
    private void awaitVersions(NodeInfo node, VersionedValue... expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        Response actual;
        do {
            actual = client.get(node.host(), node.port(), "name");
            if (actual instanceof Response.Values found && found.values().size() == expected.length
                    && Set.copyOf(found.values()).equals(Set.of(expected))) return;
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        fail("Expected " + List.of(expected) + " on " + node.id() + " but saw " + actual);
    }

    @Test
    void quorumReadDiscardsStaleVersionWithOneReplicaOffline() throws Exception {
        try (var a = new Server("A"); var b = new Server("B")) {
            try (var c = new Server("C")) {
                // Leave C registered but offline.
            }
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 2, 2));
            var older = new VersionedValue("Pranav", Map.of("A", 1L));
            var newer = new VersionedValue("Rahul", Map.of("A", 2L));
            putDirectly(a, older);
            putDirectly(b, newer);

            assertEquals(new Response.Values(List.of(newer)),
                    coordinator.get("name").get(5, TimeUnit.SECONDS));
            awaitVersions(a.info, newer);
        }
    }

    @Test
    void resolvedWriteReplacesBothSiblingsOnEveryReplica() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var coordinator = new Coordinator("B", ring, membership, client, new ReplicationConfig(3, 3, 3));
            var left = new VersionedValue("Rahul", Map.of("A", 2L, "B", 1L));
            var right = new VersionedValue("Aditya", Map.of("A", 2L, "C", 1L));
            putDirectly(a, left);
            putDirectly(b, right);
            putDirectly(c, right);
            putDirectly(c, left);

            var reply = coordinator.get("name").get(5, TimeUnit.SECONDS);
            var siblings = assertInstanceOf(Response.Values.class, reply).values();
            assertEquals(2, siblings.size());
            assertEquals(Set.of(left, right), Set.copyOf(siblings));

            assertEquals(new Response.Ok(),
                    coordinator.putResolved("name", "Resolved", siblings).get(5, TimeUnit.SECONDS));
            var resolved = new VersionedValue("Resolved", Map.of("A", 2L, "B", 2L, "C", 1L));
            var expected = new Response.Values(List.of(resolved));
            for (var node : List.of(a.info, b.info, c.info)) {
                assertEquals(expected, client.get(node.host(), node.port(), "name"));
            }
            assertEquals(expected, coordinator.get("name").get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void quorumReadPreservesConcurrentSiblingsAndCountsMissingReplica() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 3, 2));
            var left = new VersionedValue("Rahul", Map.of("A", 2L));
            var right = new VersionedValue("Aditya", Map.of("A", 1L, "C", 1L));
            putDirectly(a, left);
            putDirectly(b, right);

            var reply = coordinator.get("name").get(5, TimeUnit.SECONDS);
            var versions = assertInstanceOf(Response.Values.class, reply).values();
            assertEquals(2, versions.size());
            assertEquals(Set.of(left, right), Set.copyOf(versions));
            for (var node : List.of(a.info, b.info, c.info)) {
                awaitVersions(node, left, right);
            }
            assertEquals(new Response.NotFound(), coordinator.get("missing").get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void quorumReadReportsBothOfflineReplicasInsteadOfReturningNotFound() throws Exception {
        try (var a = new Server("A")) {
            try (var b = new Server("B"); var c = new Server("C")) {
                // Only A will be able to answer.
            }
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(3, 2, 2));
            var read = coordinator.get("name");
            var failure = assertThrows(ExecutionException.class, () -> read.get(5, TimeUnit.SECONDS));
            var quorum = assertInstanceOf(QuorumFailureException.class, failure.getCause());
            assertEquals(2, quorum.required());
            assertEquals(Set.of("B", "C"), quorum.failures().keySet());
            quorum.failures().values().forEach(error -> assertInstanceOf(IOException.class, error));
        }
    }

    @Test
    void silentReplicaFailsReadAtRpcDeadline() throws Exception {
        var address = InetAddress.getLoopbackAddress();
        try (var silent = new ServerSocket(0, 1, address)) {
            silent.setSoTimeout(3000);
            ring.addNode("A");
            membership.addNode(new NodeInfo("A", address.getHostAddress(), silent.getLocalPort()));
            var coordinator = new Coordinator("A", ring, membership, client, new ReplicationConfig(1, 1, 1));
            var read = coordinator.get("name");
            try (var peer = silent.accept()) {
                peer.setSoTimeout(3000);
                assertEquals(RequestCodec.encodeGet("name"),
                        MessageFramer.readMessage(new DataInputStream(peer.getInputStream())));
                var failure = assertThrows(ExecutionException.class, () -> read.get(4, TimeUnit.SECONDS));
                var quorum = assertInstanceOf(QuorumFailureException.class, failure.getCause());
                assertInstanceOf(TimeoutException.class, quorum.failures().get("A"));
            }
        }
    }

    private void putDirectly(Server server, VersionedValue value) throws IOException {
        assertEquals(new Response.Ok(), client.put(server.info.host(), server.info.port(), "name", value));
    }

    @Test
    void rejectsEmptyRingAndMissingAddress() {
        assertThrows(IllegalStateException.class, () -> router.get("name"));
        ring.addNode("A");
        assertThrows(IllegalArgumentException.class, () -> router.get("name"));
    }

    @Test
    void routesToEachOwnerAndLeavesOtherServersEmpty() throws Exception {
        try (var a = new Server("A"); var b = new Server("B"); var c = new Server("C")) {
            var servers = List.of(a, b, c);
            for (Server owner : servers) {
                String key = keyFor(owner.info.id());
                var value = new VersionedValue(key, Map.of("A", 1L));
                var expected = new Response.Values(List.of(value));
                assertEquals(new Response.Ok(), router.put(key, value));
                assertEquals(expected, router.get(key));
                for (Server server : servers) {
                    NodeInfo node = server.info;
                    assertEquals(server == owner ? expected : new Response.NotFound(),
                            client.get(node.host(), node.port(), key), node.id());
                }
            }
        }
    }

    private String keyFor(String id) {
        for (int i = 0; i < 1000; i++) {
            String key = "key-" + i;
            if (ring.getPreferenceList(key, 1).getFirst().equals(id)) {
                return key;
            }
        }
        throw new AssertionError("No test key for " + id);
    }

    private class Server implements AutoCloseable {
        final ServerSocket listener;
        final NodeInfo info;
        final FutureTask<Void> task;

        Server(String id) throws IOException {
            var address = InetAddress.getLoopbackAddress();
            listener = new ServerSocket(0, 50, address);
            info = new NodeInfo(id, address.getHostAddress(), listener.getLocalPort());
            ring.addNode(id);
            membership.addNode(info);
            task = new FutureTask<>(() -> {
                try {
                    NodeServer.serve(listener);
                } catch (SocketException e) {
                    if (!listener.isClosed()) throw e;
                }
                return null;
            });
            Thread.startVirtualThread(task);
        }

        public void close() throws Exception {
            listener.close();
            task.get(3, TimeUnit.SECONDS);
        }
    }
}

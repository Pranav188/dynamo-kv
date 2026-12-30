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
import java.util.List;
import java.util.Map;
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
            var coordinator = new Coordinator(ring, membership, client, new ReplicationConfig(1, 1, 1));
            var value = new VersionedValue("Pranav", Map.of("A", 1L));
            long start = System.nanoTime();
            var write = coordinator.put("name", value);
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
            var coordinator = new Coordinator(ring, membership, client, new ReplicationConfig(3, 2, 2));
            var value = new VersionedValue("Pranav", Map.of("A", 1L));
            assertEquals(new Response.Ok(), coordinator.put("name", value).get(5, TimeUnit.SECONDS));
            for (var node : List.of(a.info, b.info)) {
                assertEquals(new Response.Values(List.of(value)),
                        client.get(node.host(), node.port(), "name"));
            }
        }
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

package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class NodeTransportIntegrationTest {
    private final InetAddress loopback = InetAddress.getLoopbackAddress();
    private final NodeClient client = new NodeClient();
    private ServerSocket listener;
    private FutureTask<Void> server;

    @BeforeEach
    void startServer() throws IOException {
        listener = new ServerSocket(0, 50, loopback);
        server = new FutureTask<>(() -> {
            try {
                NodeServer.serve(listener);
            } catch (SocketException e) {
                if (!listener.isClosed()) {
                    throw e;
                }
            }
            return null;
        });
        Thread.startVirtualThread(server);
    }

    @AfterEach
    void stopServer() throws Exception {
        listener.close();
        server.get(3, TimeUnit.SECONDS);
    }

    private String send(String request) throws IOException {
        return client.send(loopback.getHostAddress(), listener.getLocalPort(), request);
    }

    @Test
    void exchangesFramedRequestsOverNewConnections() throws IOException {
        assertEquals("PONG", send("PING"));
        assertEquals("ERROR|INVALID_REQUEST", send(""));
        assertEquals("ERROR|INVALID_REQUEST", send("PING\n🔥"));
        assertEquals("PONG", send("PING"));
    }

    private Response get(String key) throws IOException {
        return client.get(loopback.getHostAddress(), listener.getLocalPort(), key);
    }

    private Response put(String key, VersionedValue value) throws IOException {
        return client.put(loopback.getHostAddress(), listener.getLocalPort(), key, value);
    }

    @Test
    void readsVersionFromAnotherConnection() throws IOException {
        var value = new VersionedValue("प्रणव|🔥\n", Map.of("A", 1L));
        assertEquals(new Response.NotFound(), get("user|1"));
        assertEquals(new Response.Ok(), put("user|1", value));
        assertEquals(new Response.Values(List.of(value)), get("user|1"));
        assertEquals(new Response.NotFound(), get("user|2"));
    }

    @Test
    void retriesAndStaleWritesPreserveLatestVersion() throws IOException {
        var latest = new VersionedValue("new", Map.of("A", 2L));
        assertEquals(new Response.Ok(), put("name", latest));
        assertEquals(new Response.Ok(), put("name", latest));
        assertEquals(new Response.Ok(), put("name", new VersionedValue("old", Map.of("A", 1L))));
        assertEquals(new Response.Values(List.of(latest)), get("name"));
    }

    @Test
    void rejectedWritesLeaveOriginalIntact() throws IOException {
        var original = new VersionedValue("first", Map.of("A", 1L));
        assertEquals(new Response.Ok(), put("name", original));
        assertEquals(new Response.Error(Response.ErrorCode.VERSION_CONFLICT),
                put("name", new VersionedValue("other", original.version())));
        assertEquals("ERROR|INVALID_REQUEST", send("PUT|bmFtZQ==|YQ==|QQ==:-1"));
        assertEquals(new Response.Values(List.of(original)), get("name"));
    }

    @Test
    void concurrentClientsPreserveBothIndependentVersions() throws Exception {
        var a = new VersionedValue("one", Map.of("A", 1L));
        var b = new VersionedValue("two", Map.of("B", 1L));
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> put("name", a));
            var second = executor.submit(() -> put("name", b));
            assertEquals(new Response.Ok(), first.get(5, TimeUnit.SECONDS));
            assertEquals(new Response.Ok(), second.get(5, TimeUnit.SECONDS));
        }
        var values = assertInstanceOf(Response.Values.class, get("name")).values();
        assertEquals(2, values.size());
        assertTrue(values.containsAll(List.of(a, b)));
    }

    @Test
    void concurrentPingsCompleteWhileAnotherFrameIsIncomplete() throws Exception {
        try (Socket stalled = new Socket(loopback, listener.getLocalPort());
             var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var out = new DataOutputStream(stalled.getOutputStream());
            out.writeInt(4);
            out.writeByte('P');
            var replies = new ArrayList<Future<String>>();
            for (int i = 0; i < 32; i++) {
                replies.add(executor.submit(() -> send("PING")));
            }
            for (var reply : replies) {
                assertEquals("PONG", reply.get(4, TimeUnit.SECONDS));
            }
            stalled.setSoTimeout(3000);
            out.writeBytes("ING");
            assertEquals("PONG", MessageFramer.readMessage(new DataInputStream(stalled.getInputStream())));
        }
    }

    @Test
    void badFramesCloseOnlyTheOffendingConnection() throws IOException {
        for (int length : new int[]{-1, 1_048_577, 4}) {
            try (Socket peer = new Socket(loopback, listener.getLocalPort())) {
                peer.setSoTimeout(3000);
                var out = new DataOutputStream(peer.getOutputStream());
                out.writeInt(length);
                if (length == 4) {
                    out.writeBytes("PI");
                    peer.shutdownOutput();
                }
                assertEquals(-1, peer.getInputStream().read());
            }
            assertEquals("PONG", send("PING"));
        }
    }

    @Test
    void serverClosesIdleClientAndClientTimesOutWaitingForSilentPeer() throws Exception {
        try (var silent = new ServerSocket(0, 1, loopback);
             var idle = new Socket(loopback, listener.getLocalPort())) {
            silent.setSoTimeout(3000);
            idle.setSoTimeout(9000);
            long start = System.nanoTime();
            var request = new FutureTask<>(() -> assertThrows(SocketTimeoutException.class,
                    () -> client.send(loopback.getHostAddress(), silent.getLocalPort(), "PING")));
            Thread.startVirtualThread(request);
            try (Socket peer = silent.accept()) {
                peer.setSoTimeout(9000);
                assertEquals("PING", MessageFramer.readMessage(new DataInputStream(peer.getInputStream())));
                assertEquals(-1, idle.getInputStream().read());
                assertTrue(System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(4));
                request.get(8, TimeUnit.SECONDS);
                assertEquals(-1, peer.getInputStream().read());
            }
        }
        assertEquals("PONG", send("PING"));
    }
}

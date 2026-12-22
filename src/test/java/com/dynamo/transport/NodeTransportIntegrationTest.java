package com.dynamo.transport;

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
        assertEquals("UNKNOWN_COMMAND", send(""));
        assertEquals("UNKNOWN_COMMAND", send("PING\n🔥"));
        assertEquals("PONG", send("PING"));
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

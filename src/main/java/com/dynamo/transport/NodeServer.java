package com.dynamo.transport;

import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;

public class NodeServer {

    public static void main(String[] args) throws IOException {
        try (ServerSocket server = new ServerSocket(9001, 50, InetAddress.getLoopbackAddress())) {
            System.out.println("node listening on port 9001");

            serve(server);
        }
    }

    static void serve(ServerSocket server) throws IOException {
        while (true) {
            Socket client = server.accept();
            Thread.startVirtualThread(() -> handleClient(client));
        }
    }

    private static void handleClient(Socket client) {
        try (client) {
            client.setSoTimeout(5000);

            DataInputStream in = new DataInputStream(client.getInputStream());
            DataOutputStream out = new DataOutputStream(client.getOutputStream());

            String request = MessageFramer.readMessage(in);

            if ("PING".equals(request)) {
                MessageFramer.writeMessage(out, "PONG");
            } else {
                MessageFramer.writeMessage(out, "UNKNOWN_COMMAND");
            }
        } catch (SocketTimeoutException e) {
            System.err.println("Client read timed out");
        } catch (EOFException e) {
            System.err.println("Client disconnected before completing request");
        } catch (IOException e) {
            System.err.println("Client connection failed: " + e.getMessage());
        }
    }
}

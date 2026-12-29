package com.dynamo.transport;

import com.dynamo.storage.InMemoryStorageEngine;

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
        RequestHandler handler = new RequestHandler(new InMemoryStorageEngine());
        while (true) {
            Socket client = server.accept();
            Thread.startVirtualThread(() -> handleClient(client, handler));
        }
    }

    private static void handleClient(
            Socket client,
            RequestHandler handler
    ) {
        try (client) {
            client.setSoTimeout(5000);

            DataInputStream in =
                    new DataInputStream(client.getInputStream());

            DataOutputStream out =
                    new DataOutputStream(client.getOutputStream());

            String message = MessageFramer.readMessage(in);

            Request request;

            try {
                request = RequestCodec.decodeRequest(message);
            } catch (IllegalArgumentException e) {
                Response error = new Response.Error(
                        Response.ErrorCode.INVALID_REQUEST
                );

                MessageFramer.writeMessage(
                        out, ResponseCodec.encodeResponse(error)
                );
                return;
            }

            Response response = handler.handle(request);

            String encoded = ResponseCodec.encodeResponse(response);

            MessageFramer.writeMessage(out, encoded);

        } catch (SocketTimeoutException e) {
            System.err.println("Client read timed out");
        } catch (EOFException e) {
            System.err.println("Client disconnected before completing request");
        } catch (IOException e) {
            System.err.println("Client connection failed: " + e.getMessage());
        }
    }
}

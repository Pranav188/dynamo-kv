package com.dynamo.transport;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;

public class NodeClient {

    public String send(String host, int port, String request) throws IOException {
        try (Socket socket = new Socket()) {
            socket.connect(new InetSocketAddress(host, port), 3000);
            socket.setSoTimeout(5000);

            DataOutputStream out = new DataOutputStream(
                    socket.getOutputStream()
            );

            DataInputStream in = new DataInputStream(
                    socket.getInputStream()
            );

            MessageFramer.writeMessage(out, request);

            return MessageFramer.readMessage(in);
        }
    }
}

package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;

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

    public Response get(String host, int port, String key) throws IOException {
        String request = RequestCodec.encodeGet(key);

        String response = send(host, port, request);

        return ResponseCodec.decodeResponse(response);
    }

    public Response put(String host, int port, String key, VersionedValue value) throws IOException{
        String request = RequestCodec.encodePut(key, value);

        String response = send(host, port, request);

        return ResponseCodec.decodeResponse(response);
    }
}

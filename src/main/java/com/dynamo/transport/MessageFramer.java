package com.dynamo.transport;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class MessageFramer {
    private static final int MAX_MESSAGE_SIZE = 1024 * 1024;

    private MessageFramer() {}

    public static void writeMessage(DataOutputStream out, String message) throws IOException {
        byte[] payload = message.getBytes(StandardCharsets.UTF_8);

        if (payload.length > MAX_MESSAGE_SIZE) {
            throw new IOException("message is too large");
        }

        out.writeInt(payload.length);
        out.write(payload);
        out.flush();
    }

    public static String readMessage(DataInputStream in) throws IOException {
        int length = in.readInt();

        if (length < 0 || length > MAX_MESSAGE_SIZE) {
            throw new IOException("invalid message length");
        }

        byte[] payload = new byte[length];
        in.readFully(payload);

        return new String(payload, StandardCharsets.UTF_8);
    }
}

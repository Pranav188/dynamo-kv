package com.dynamo.transport;

import org.junit.jupiter.api.Test;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;

import static org.junit.jupiter.api.Assertions.*;

class MessageFramerTest {
    private static final int MAX_BYTES = 1 << 20;

    private static byte[] encode(String message) throws IOException {
        var bytes = new ByteArrayOutputStream();
        MessageFramer.writeMessage(new DataOutputStream(new BufferedOutputStream(bytes)), message);
        return bytes.toByteArray();
    }

    private static String decode(byte[] frame) throws IOException {
        return MessageFramer.readMessage(new DataInputStream(new ByteArrayInputStream(frame)));
    }

    @Test
    void writesBigEndianByteLengthAndFlushesUtf8Payload() throws IOException {
        assertArrayEquals(new byte[]{0, 0, 0, 2, (byte) 0xc3, (byte) 0xa9}, encode("é"));
    }

    @Test
    void readsOneFrameAtATimeIncludingEmptyAndMultilineMessages() throws IOException {
        var bytes = new ByteArrayOutputStream();
        var out = new DataOutputStream(bytes);
        String[] messages = {"PING", "", "प्रणव\nsecond line\r\n🔥", "PONG"};
        for (String message : messages) {
            MessageFramer.writeMessage(out, message);
        }
        var in = new DataInputStream(new ByteArrayInputStream(bytes.toByteArray()));
        for (String message : messages) {
            assertEquals(message, MessageFramer.readMessage(in));
        }
        assertEquals(-1, in.read());
    }

    @Test
    void reassemblesPayloadDeliveredOneByteAtATime() throws IOException {
        var fragmented = new ByteArrayInputStream(new byte[]{0, 0, 0, 4, 'P', 'I', 'N', 'G'}) {
            @Override
            public int read(byte[] buffer, int offset, int length) {
                return super.read(buffer, offset, Math.min(1, length));
            }
        };
        assertEquals("PING", MessageFramer.readMessage(new DataInputStream(fragmented)));
    }

    @Test
    void acceptsExactlyOneMiB() throws IOException {
        String message = "a".repeat(MAX_BYTES);
        assertEquals(message, decode(encode(message)));
    }

    @Test
    void rejectsOversizedUtf8BeforeWritingAnyHeader() {
        var bytes = new ByteArrayOutputStream();
        String message = "é".repeat(MAX_BYTES / 2) + "a";
        assertThrows(IOException.class,
                () -> MessageFramer.writeMessage(new DataOutputStream(bytes), message));
        assertEquals(0, bytes.size());
    }

    @Test
    void rejectsInvalidLengthsBeforeReadingPayload() {
        for (int length : new int[]{-1, MAX_BYTES + 1}) {
            byte[] header = ByteBuffer.allocate(4).putInt(length).array();
            // An EOFException would mean the decoder tried to read the missing payload.
            assertThrowsExactly(IOException.class, () -> decode(header));
        }
    }

    @Test
    void rejectsIncompleteHeader() {
        assertThrows(EOFException.class, () -> decode(new byte[]{0, 0, 0}));
    }

    @Test
    void rejectsTruncatedPayload() {
        assertThrows(EOFException.class, () -> decode(new byte[]{0, 0, 0, 4, 'P', 'I'}));
    }
}

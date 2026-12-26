package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;

import java.util.Map;

// A codec is a component responsible for encoding and decoding data.
public class RequestCodec {
    //This is a private constructor that prevents external classes from creating instances of RequestCodec.
    private RequestCodec() {}

    public static String encodeGet(String key) {
        return "GET|" + WireFields.encode(key);
    }

    public static String encodePut(String key, VersionedValue value) {
        return "PUT|" + WireFields.encode(key)
                + "|" + WireFields.encode(value.value())
                + "|" + WireFields.encodeClock(value.version());
    }

    public static Request decodeRequest(String input) {
        String[] parts = input.split("\\|", -1);

        return switch (parts[0]) {
            case "PING" -> {
                if (parts.length != 1) {
                    throw new IllegalArgumentException("Invalid PING request");
                }

                yield new Request.Ping();
            }

            case "GET" -> {
                if (parts.length != 2) {
                    throw new IllegalArgumentException("Invalid GET request");
                }

                yield new Request.Get(WireFields.decode(parts[1]));
            }

            case "PUT" -> {
                if (parts.length != 4) {
                    throw new IllegalArgumentException("Invalid PUT request");
                }

                String key = WireFields.decode(parts[1]);
                String value = WireFields.decode(parts[2]);
                Map<String, Long> version = WireFields.decodeClock(parts[3]);

                yield new Request.Put(
                        key,
                        new VersionedValue(value, version)
                );
            }

            default -> throw new IllegalArgumentException("Unknown operation");
        };
    }
}

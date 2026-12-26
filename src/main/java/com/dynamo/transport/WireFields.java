package com.dynamo.transport;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.HashMap;

final class WireFields {
    private WireFields() {}

    static String encode(String input) {
        return Base64.getEncoder().encodeToString(input.getBytes(StandardCharsets.UTF_8));
    }

    static String encodeClock(Map<String, Long> version) {
        StringJoiner clock = new StringJoiner(",");

        for (Map.Entry<String, Long> entry :
                new TreeMap<>(version).entrySet()) {
            clock.add(encode(entry.getKey()) + ":" + entry.getValue());
        }

        return clock.toString();
    }

    static String decode(String input) {
        byte[] bytes = Base64.getDecoder().decode(input);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    static Map<String, Long> decodeClock(String input) {
        Map<String, Long> clock = new HashMap<>();

        if (input.isEmpty()) {
            return clock;
        }

        for (String entry : input.split(",", -1)) {
            String[] parts = entry.split(":", -1);

            if (parts.length != 2) {
                throw new IllegalArgumentException("Invalid clock entry");
            }
            String nodeId = decode(parts[0]);
            long counter = Long.parseLong(parts[1]);

            if (counter < 0 || clock.putIfAbsent(nodeId, counter) != null) {
                throw new IllegalArgumentException("Invalid vector clock");
            }
        }
        return clock;
    }
}

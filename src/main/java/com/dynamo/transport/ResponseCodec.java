package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;

import java.util.*;

public final class ResponseCodec {
    // All codec methods are static, so callers do not need a ResponseCodec instance.
    private ResponseCodec() {}

    public static String encodeResponse(Response response) {
        return switch (response) {
            case Response.Pong pong -> "PONG";

            case Response.Ok ok -> "OK";

            case Response.NotFound notFound -> "NOT_FOUND";

            case Response.Error error ->
                    "ERROR|" + error.code().name();

            case Response.Values result -> {
                StringJoiner fields = new StringJoiner("|");

                fields.add("VALUES");
                fields.add(Integer.toString(result.values().size()));

                for (VersionedValue item : result.values()) {
                    fields.add(WireFields.encode(item.value()));
                    fields.add(WireFields.encodeClock(item.version()));
                }

                yield fields.toString();
            }
        };
    }


    public static Response decodeResponse(String input) {
        String[] parts = input.split("\\|", -1);

        return switch (parts[0]) {
            case "PONG" -> {
                if (parts.length != 1) {
                    throw new IllegalArgumentException("Invalid PONG response");
                }
                yield new Response.Pong();
            }

            case "OK" -> {
                if (parts.length != 1) {
                    throw new IllegalArgumentException("Invalid OK response");
                }
                yield new Response.Ok();
            }

            case "NOT_FOUND" -> {
                if (parts.length != 1) {
                    throw new IllegalArgumentException("Invalid NOT_FOUND response");
                }
                yield new Response.NotFound();
            }

            case "ERROR" -> {
                if (parts.length != 2) {
                    throw new IllegalArgumentException("Invalid ERROR response");
                }
                yield new Response.Error(
                        Response.ErrorCode.valueOf(parts[1])
                );
            }

            case "VALUES" -> decodeValues(parts);

            default -> throw new IllegalArgumentException("Unknown response");
        };
    }

    private static Response.Values decodeValues(String[] parts) {
        if (parts.length < 2) {
            throw new IllegalArgumentException("invalid version count");
        }

        int count = Integer.parseInt(parts[1]);

        if (count <= 0 || parts.length != 2L + 2L * count) {
            throw new IllegalArgumentException("invalid VALUES response");
        }

        List<VersionedValue> values = new ArrayList<>();

        for (int i = 2; i < parts.length; i += 2) {
            String value = WireFields.decode(parts[i]);

            var version = WireFields.decodeClock(parts[i + 1]);

            values.add(new VersionedValue(value, version));
        }

        return new Response.Values(values);
    }
}

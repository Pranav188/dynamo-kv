package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ResponseCodecTest {
    private static void assertWireFormat(Response response, String wire) {
        assertEquals(wire, ResponseCodec.encodeResponse(response));
        assertEquals(response, ResponseCodec.decodeResponse(wire));
    }

    @Test
    void handlesSimpleResponses() {
        assertWireFormat(new Response.Pong(), "PONG");
        assertWireFormat(new Response.Ok(), "OK");
        assertWireFormat(new Response.NotFound(), "NOT_FOUND");
    }

    @ParameterizedTest
    @EnumSource(Response.ErrorCode.class)
    void preservesErrorCode(Response.ErrorCode code) {
        assertWireFormat(new Response.Error(code), "ERROR|" + code.name());
    }

    @Test
    void keepsEachSiblingPairedWithItsClock() {
        var siblings = new Response.Values(List.of(
                new VersionedValue("Pranav", Map.of("A", 1L)),
                new VersionedValue("Pranav2", Map.of("B", 1L))));
        assertWireFormat(siblings, "VALUES|2|UHJhbmF2|QQ==:1|UHJhbmF2Mg==|Qg==:1");
    }

    @Test
    void preservesEmptyValueAndTrailingEmptyClock() {
        assertWireFormat(new Response.Values(List.of(new VersionedValue("", Map.of()))), "VALUES|1||");
    }

    @Test
    void roundTripsUnicodeDelimitersAndMultipleCounters() {
        var response = new Response.Values(List.of(
                new VersionedValue("प्रणव|🔥\n", Map.of("A:,|", 0L, "東京", Long.MAX_VALUE))));
        assertEquals(response, ResponseCodec.decodeResponse(ResponseCodec.encodeResponse(response)));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "", "UNKNOWN", "PONG|", "OK|extra", "NOT_FOUND|",
            "ERROR", "ERROR|", "ERROR|UNKNOWN", "ERROR|INVALID_REQUEST|extra",
            "VALUES", "VALUES|", "VALUES|abc", "VALUES|0", "VALUES|-1",
            "VALUES|2147483648", "VALUES|2147483647||", "VALUES|1|YQ==",
            "VALUES|2|YQ==|", "VALUES|1||||", "VALUES|1|!|",
            "VALUES|1||bad", "VALUES|1||!:1", "VALUES|1||QQ==:-1",
            "VALUES|1||QQ==:1,QQ==:2"
    })
    void rejectsMalformedResponses(String wire) {
        assertThrows(IllegalArgumentException.class, () -> ResponseCodec.decodeResponse(wire));
    }
}

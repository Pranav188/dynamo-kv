package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RequestCodecTest {
    @Test
    void decodesPing() {
        assertEquals(new Request.Ping(), RequestCodec.decodeRequest("PING"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"username", "", "प्रणव|🔥\n"})
    void getRoundTrips(String key) {
        assertEquals(new Request.Get(key), RequestCodec.decodeRequest(RequestCodec.encodeGet(key)));
    }

    @Test
    void putRoundTripsUnicodeDelimitersAndCounterBounds() {
        var value = new VersionedValue("प्रणव\n🔥|", Map.of("A:,|", 0L, "東京", Long.MAX_VALUE));
        String encoded = RequestCodec.encodePut("a|b", value);
        assertEquals(new Request.Put("a|b", value), RequestCodec.decodeRequest(encoded));
    }

    @Test
    void decodesEmptyPutFields() {
        var value = new VersionedValue("", Map.of());
        assertEquals(new Request.Put("", value), RequestCodec.decodeRequest("PUT|||"));
    }

    @Test
    void decodesKnownPutWithTwoClockEntries() {
        var value = new VersionedValue("Pranav", Map.of("A", 2L, "B", 1L));
        assertEquals(new Request.Put("username", value),
                RequestCodec.decodeRequest("PUT|dXNlcm5hbWU=|UHJhbmF2|QQ==:2,Qg==:1"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "DELETE|YQ==", "PING|", "GET", "GET|YQ==|", "PUT||", "PUT||||"})
    void rejectsUnknownCommandsAndWrongFieldCounts(String input) {
        assertThrows(IllegalArgumentException.class, () -> RequestCodec.decodeRequest(input));
    }

    @ParameterizedTest
    @ValueSource(strings = {"GET|!", "PUT|!||", "PUT||!|", "PUT|||!:1"})
    void rejectsInvalidBase64(String input) {
        assertThrows(IllegalArgumentException.class, () -> RequestCodec.decodeRequest(input));
    }

    @ParameterizedTest
    @ValueSource(strings = {"QQ==", "QQ==:", "QQ==:1:2", "QQ==:1,", "QQ==:x", "QQ==:-1",
            "QQ==:9223372036854775808", "QQ==:0,QQ==:1"})
    void rejectsMalformedOrDuplicateClockEntries(String clock) {
        assertThrows(IllegalArgumentException.class, () -> RequestCodec.decodeRequest("PUT|||" + clock));
    }

    @Test
    void getEncodesOnlyTheKey() {
        assertEquals("GET|dXNlcm5hbWU=", RequestCodec.encodeGet("username"));
    }

    @Test
    void getSupportsUnicodeAndEmptyKeys() {
        assertEquals("GET|4KSq4KWN4KSw4KSj4KS1", RequestCodec.encodeGet("प्रणव"));
        assertEquals("GET|", RequestCodec.encodeGet(""));
    }

    @Test
    void putOrdersClockEntriesByNodeId() {
        var value = new VersionedValue("Pranav", Map.of("B", 1L, "A", 2L));
        assertEquals("PUT|dXNlcm5hbWU=|UHJhbmF2|QQ==:2,Qg==:1",
                RequestCodec.encodePut("username", value));
    }

    @Test
    void putKeepsDelimitersAndNewlinesInsideTheirFields() {
        var value = new VersionedValue("é🔥\n", Map.of("A:,|", 12L));
        assertEquals("PUT|YXxi|w6nwn5SlCg==|QTosfA==:12", RequestCodec.encodePut("a|b", value));
    }

    @Test
    void putPreservesEmptyFieldsIncludingTrailingClock() {
        assertEquals("PUT|||", RequestCodec.encodePut("", new VersionedValue("", Map.of())));
    }
}

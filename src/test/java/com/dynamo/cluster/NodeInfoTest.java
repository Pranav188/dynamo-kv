package com.dynamo.cluster;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class NodeInfoTest {
    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"  ", "\t"})
    void rejectsMissingIdOrHost(String invalid) {
        assertThrows(IllegalArgumentException.class, () -> new NodeInfo(invalid, "localhost", 9001));
        assertThrows(IllegalArgumentException.class, () -> new NodeInfo("A", invalid, 9001));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 65536})
    void rejectsInvalidPort(int port) {
        assertThrows(IllegalArgumentException.class, () -> new NodeInfo("A", "localhost", port));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 65535})
    void acceptsPortBoundaries(int port) {
        assertEquals(port, new NodeInfo("A", "localhost", port).port());
    }
}

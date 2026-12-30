package com.dynamo.replication;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationConfigTest {
    @ParameterizedTest
    @CsvSource({
            "1, 1, 1",
            "3, 1, 3",
            "3, 3, 1",
            "3, 2, 2",
            "3, 3, 3",
            "5, 2, 4"
    })
    void preservesValidSettings(int n, int r, int w) {
        var config = new ReplicationConfig(n, r, w);
        assertEquals(n, config.n());
        assertEquals(r, config.r());
        assertEquals(w, config.w());
    }

    @ParameterizedTest
    @CsvSource({
            "0, 1, 1",
            "-1, 1, 1",
            "3, -1, 3",
            "3, 0, 3",
            "3, 4, 1",
            "3, 3, -1",
            "3, 3, 0",
            "3, 1, 4",
            "3, 1, 1",
            "3, 1, 2",
            "4, 2, 2"
    })
    void rejectsInvalidSettings(int n, int r, int w) {
        assertThrows(IllegalArgumentException.class, () -> new ReplicationConfig(n, r, w));
    }

    @Test
    void acceptsOverlapEvenWhenSumExceedsIntegerRange() {
        assertDoesNotThrow(() -> new ReplicationConfig(Integer.MAX_VALUE, Integer.MAX_VALUE, 1));
    }
}

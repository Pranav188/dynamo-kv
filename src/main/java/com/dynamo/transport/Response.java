package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;

import java.util.List;
import java.util.Objects;

public sealed interface Response {
    record Pong() implements Response {}

    record Ok() implements Response {}

    record NotFound() implements Response {}

    record Values(List<VersionedValue> values) implements Response {
        public Values {
            values = List.copyOf(values);

            if (values.isEmpty()) {
                throw new IllegalArgumentException("values cannot be empty");
            }
        }
    }

    enum ErrorCode {
        INVALID_REQUEST,
        VERSION_CONFLICT,
        INTERNAL_ERROR
    }

    record Error(ErrorCode code) implements Response {
        public Error {
            Objects.requireNonNull(code);
        }
    }
}

package com.dynamo.transport;

import com.dynamo.storage.VersionedValue;

public sealed interface Request {
    record Get(String key) implements Request {}

    record Put(String key, VersionedValue value) implements Request {}

    record Ping() implements Request {}

}

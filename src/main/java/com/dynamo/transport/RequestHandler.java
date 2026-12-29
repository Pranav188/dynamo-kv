package com.dynamo.transport;

import com.dynamo.storage.StorageEngine;

import java.util.Objects;

public class RequestHandler {
    private final StorageEngine storage;

    public RequestHandler(StorageEngine storage) {
        this.storage = Objects.requireNonNull(storage);
    }

    public Response handle(Request request) {
        return switch (request) {
            case Request.Ping ping -> new Response.Pong();

            case Request.Get get -> {
                var values = storage.get(get.key());

                if (values.isEmpty()) {
                    yield new Response.NotFound();
                }

                yield new Response.Values(values);
            }

            case Request.Put put -> {
                try {
                    storage.put(put.key(), put.value());

                    yield new Response.Ok();
                } catch (IllegalStateException e) {
                    yield new Response.Error(
                            Response.ErrorCode.VERSION_CONFLICT
                    );
                }
            }
        };
    }
}

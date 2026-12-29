package com.dynamo.transport;

import com.dynamo.storage.InMemoryStorageEngine;
import com.dynamo.storage.VersionedValue;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class RequestHandlerTest {
    private final InMemoryStorageEngine storage = new InMemoryStorageEngine();
    private final RequestHandler handler = new RequestHandler(storage);
    private final VersionedValue first = new VersionedValue("Pranav", Map.of("A", 1L));
    private final Request.Get get = new Request.Get("name");

    @Test
    void requiresStorage() {
        assertThrows(NullPointerException.class, () -> new RequestHandler(null));
    }

    @Test
    void answersPing() {
        assertEquals(new Response.Pong(), handler.handle(new Request.Ping()));
    }

    @Test
    void missingKeyReturnsNotFound() {
        assertEquals(new Response.NotFound(), handler.handle(get));
    }

    @Test
    void handlersShareWritesOnlyWhenUsingTheSameEngine() {
        assertEquals(new Response.Ok(), handler.handle(new Request.Put("name", first)));
        assertEquals(new Response.Values(List.of(first)), new RequestHandler(storage).handle(get));
        assertEquals(new Response.NotFound(), new RequestHandler(new InMemoryStorageEngine()).handle(get));
    }

    @Test
    void returnsBothConcurrentVersions() {
        var other = new VersionedValue("Rahul", Map.of("B", 1L));
        handler.handle(new Request.Put("name", first));
        assertEquals(new Response.Ok(), handler.handle(new Request.Put("name", other)));
        var values = assertInstanceOf(Response.Values.class, handler.handle(get)).values();
        assertEquals(2, values.size());
        assertTrue(values.containsAll(List.of(first, other)));
    }

    @Test
    void rejectsConflictingValueAndPreservesOriginal() {
        handler.handle(new Request.Put("name", first));
        var conflict = new VersionedValue("Rahul", first.version());
        assertEquals(new Response.Error(Response.ErrorCode.VERSION_CONFLICT),
                handler.handle(new Request.Put("name", conflict)));
        assertEquals(new Response.Values(List.of(first)), handler.handle(get));
    }
}

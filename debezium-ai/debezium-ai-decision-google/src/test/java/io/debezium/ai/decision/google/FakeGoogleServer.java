/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.google;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

/**
 * A real in-process HTTP server on the loopback interface standing in for the Google Decisions API.
 * It records every request and answers according to a function of the 1-based request number.
 *
 * @author Jiri Pechanec
 */
class FakeGoogleServer implements AutoCloseable {

    /**
     * What the server answers to a request.
     */
    record Reply(int status, String body) {

        static Reply ok(final String body) {
            return new Reply(200, body);
        }

        static Reply status(final int status, final String body) {
            return new Reply(status, body);
        }
    }

    /**
     * A request received by the server. Header names are case insensitive.
     */
    record Received(String method, String path, Map<String, String> headers, String body) {

        String header(final String name) {
            return headers.get(name);
        }
    }

    private final HttpServer server;
    private final ExecutorService executor;
    private final List<Received> received = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger counter = new AtomicInteger();
    private volatile IntFunction<Reply> responder = n -> Reply.status(500, "no responder configured");

    FakeGoogleServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        executor = Executors.newCachedThreadPool(runnable -> {
            final var thread = new Thread(runnable, "fake-google");
            thread.setDaemon(true);
            return thread;
        });
        server.setExecutor(executor);
        server.createContext("/", this::handle);
        server.start();
    }

    FakeGoogleServer respond(final IntFunction<Reply> function) {
        this.responder = function;
        return this;
    }

    FakeGoogleServer respondAlways(final Reply reply) {
        return respond(n -> reply);
    }

    String baseUrl() {
        return "http://" + server.getAddress().getHostString() + ":" + server.getAddress().getPort();
    }

    List<Received> requests() {
        synchronized (received) {
            return List.copyOf(received);
        }
    }

    int requestCount() {
        return counter.get();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    private void handle(final HttpExchange exchange) throws IOException {
        try (exchange) {
            final var number = counter.incrementAndGet();
            final Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            exchange.getRequestHeaders().forEach((name, values) -> headers.put(name, values.get(0)));
            final var body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            received.add(new Received(exchange.getRequestMethod(), exchange.getRequestURI().getPath(), headers, body));

            final var reply = responder.apply(number);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            final var bytes = reply.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(reply.status(), bytes.length == 0 ? -1 : bytes.length);
            if (bytes.length > 0) {
                exchange.getResponseBody().write(bytes);
            }
        }
        catch (IOException e) {
            // the client may have given up, nothing to report
        }
    }
}

package io.github.harshshdev.wo;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

/** A client given several addresses goes to the one that leads. */
class FailoverTest {
    private final AtomicInteger calls = new AtomicInteger();
    private HttpServer fake;

    /** A fake orchestrator that answers every request with {@code status} and {@code code}. */
    private String fake(int status, String code) throws IOException {
        fake = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        fake.createContext("/", exchange -> {
            calls.incrementAndGet();
            exchange.getRequestBody().readAllBytes();
            byte[] body = ("{\"error\":{\"code\":\"" + code + "\",\"message\":\"fake\"}}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("content-type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        fake.start();
        return "http://127.0.0.1:" + fake.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        if (fake != null) {
            fake.stop(0);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "ORCH_URL", matches = ".+")
    void movesPastDeadAndStandbyAddresses() throws IOException {
        String real = System.getenv("ORCH_URL");
        Client client = new Client("http://127.0.0.1:1," + fake(503, "not_leader") + "," + real,
                System.getenv("API_TOKEN"));
        String queue = "java-failover-" + UUID.randomUUID();
        client.configureQueue(queue, Map.of("retry_backoff_ms", 10));
        try (Worker worker = new Worker(client, queue)) {
            worker.on(queue, ctx -> ctx.payload(Integer.class) * 2).start();
            assertEquals(42, client.run(queue, 21).result(Integer.class));
        }
        assertEquals(2, client.current(), "remembers the leader");
    }

    @Test
    void onlyStandbysIsAnError() throws IOException {
        Client client = new Client(fake(503, "not_leader") + ",http://127.0.0.1:1");
        OrchestratorException first = assertThrows(OrchestratorException.class, () -> client.get("x"));
        assertFalse(first instanceof ApiException, "a connection error");
        ApiException second = assertThrows(ApiException.class, () -> client.get("x"));
        assertEquals("not_leader", second.code());
    }

    @Test
    void otherErrorsAreNotRetriedElsewhere() throws IOException {
        Client client = new Client(fake(404, "not_found") + ",http://127.0.0.1:1");
        ApiException e = assertThrows(ApiException.class, () -> client.get("x"));
        assertEquals(404, e.status());
        assertEquals(1, calls.get());
        assertEquals(0, client.current());
    }
}

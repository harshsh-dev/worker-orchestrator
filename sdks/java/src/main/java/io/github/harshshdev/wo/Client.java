package io.github.harshshdev.wo;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

/** Talks to the orchestrator. Safe to share between threads. */
public final class Client {
    /** Longest the server lets one request wait for a result. */
    private static final long MAX_WAIT_MS = 30_000;

    /** How long a submit keeps retrying: longer than a failover to a standby takes. */
    private static final long SUBMIT_RETRY_MS = 15_000;

    /** Addresses of the orchestrators of one database: the leader and its standbys. */
    private final List<String> bases;
    /** Index of the address that answered last. */
    private final AtomicInteger current = new AtomicInteger();
    private final String token;
    private final HttpClient http;
    final ObjectMapper mapper;

    /** For a server without a token. */
    public Client(String url) {
        this(url, null);
    }

    /** @param token the server's {@code API_TOKEN}, or null */
    public Client(String url, String token) {
        this(url, token, new ObjectMapper().findAndRegisterModules()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES));
    }

    /**
     * With a leader and standbys, give all their addresses separated by commas: requests go to
     * the one that leads, and move on when it cannot be reached or answers that it does not lead.
     *
     * @param mapper turns payloads and results into JSON and back
     */
    public Client(String url, String token, ObjectMapper mapper) {
        List<String> bases = new ArrayList<>();
        for (String one : url.split(",")) {
            String base = one.strip().replaceAll("/+$", "");
            if (!base.isEmpty()) {
                URI.create(base); // fails early on a malformed address
                bases.add(base);
            }
        }
        if (bases.isEmpty()) {
            throw new IllegalArgumentException("no address in " + url);
        }
        this.bases = List.copyOf(bases);
        this.token = token;
        this.mapper = Objects.requireNonNull(mapper);
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(5))
                .build();
    }

    /** Address from {@code ORCH_URL} and token from {@code API_TOKEN}. */
    public static Client fromEnv() {
        return new Client(System.getenv().getOrDefault("ORCH_URL", "http://localhost:8080"),
                System.getenv("API_TOKEN"));
    }

    /**
     * Creates a queue or replaces its settings: {@code max_running}, {@code max_per_key},
     * {@code lease_ms}, {@code max_attempts}, {@code retry_backoff_ms}. What is left out gets its
     * default.
     */
    public void configureQueue(String name, Map<String, ? extends Number> settings) {
        call("PUT", "/v1/queues/" + encode(name), mapper.valueToTree(settings), null);
    }

    /** Submits a task of one step, handled by the handler with the queue's name. */
    public Task submit(String queue, Object payload) {
        return submit(queue, payload, null, new TaskOptions());
    }

    public Task submit(String queue, Object payload, Step plan) {
        return submit(queue, payload, plan, new TaskOptions());
    }

    /**
     * Stores a task and returns at once.
     *
     * <p>Connection problems are retried. That cannot create a second task: without an idempotency
     * key a random one is used, kept only as long as the task.
     *
     * @param plan the blocks to run, or null for a task of one step
     */
    public Task submit(String queue, Object payload, Step plan, TaskOptions options) {
        return submit(queue, payload, plan, options, null);
    }

    /** Submits a task and waits up to 30 seconds for its end. */
    public Task run(String queue, Object payload) {
        return run(queue, payload, null);
    }

    public Task run(String queue, Object payload, Step plan) {
        return run(queue, payload, plan, new TaskOptions());
    }

    public Task run(String queue, Object payload, Step plan, TaskOptions options) {
        return run(queue, payload, plan, options, Duration.ofSeconds(30));
    }

    /**
     * Submits a task and waits for its end.
     *
     * @throws TaskFailedException if it ends without success
     * @throws TaskTimeoutException if it takes longer; it keeps running
     */
    public Task run(String queue, Object payload, Step plan, TaskOptions options, Duration timeout) {
        long end = System.nanoTime() + timeout.toNanos();
        long wait = Math.max(0, Math.min(timeout.toMillis(), MAX_WAIT_MS));
        Task task = submit(queue, payload, plan, options, wait);
        long pause = 50;
        while (!task.done()) {
            long left = (end - System.nanoTime()) / 1_000_000;
            if (left <= 0) {
                throw new TaskTimeoutException(task);
            }
            sleep(Math.min(pause, left));
            pause = Math.min(pause * 2, 1000);
            try {
                task = get(task.id());
            } catch (OrchestratorException e) {
                if (e.rejected() || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
        }
        if (!task.succeeded()) {
            throw new TaskFailedException(task);
        }
        return task;
    }

    /** The task's current state. Finished tasks are kept for a limited time. */
    public Task get(String id) {
        return new Task(call("GET", "/v1/tasks/" + encode(id), null, null), mapper);
    }

    public Task cancel(String id) {
        return new Task(call("POST", "/v1/tasks/" + encode(id) + "/cancel", null, null), mapper);
    }

    private ObjectNode submitBody(String queue, Object payload, Step plan, TaskOptions options) {
        ObjectNode body = mapper.createObjectNode();
        body.put("queue", queue);
        body.set("payload", mapper.valueToTree(payload));
        if (plan != null) {
            body.set("plan", mapper.valueToTree(plan));
        }
        (options != null ? options : new TaskOptions()).writeTo(body, mapper);
        return body;
    }

    /** Tasks per batch request at most, as the orchestrator accepts. */
    private static final int BATCH_MAX = 1000;

    /**
     * Submits many tasks with few requests (1,000 per request). Returns one result per task, in
     * order: the task, or the error it was refused with.
     *
     * <p>Like {@link #submit}, retries what failed for a transient reason (also 429 of single
     * tasks) for a while; tasks without an idempotency key get a random one, so a retry creates
     * nothing twice.
     *
     * @throws OrchestratorException only if a whole request was refused or never got through
     */
    public List<BatchResult> submitBatch(List<NewTask> tasks) {
        List<ObjectNode> bodies = new ArrayList<>(tasks.size());
        for (NewTask t : tasks) {
            bodies.add(submitBody(t.queue(), t.payload(), t.plan(), t.options()));
        }
        List<BatchResult> out = new ArrayList<>(tasks.size());
        for (int start = 0; start < bodies.size(); start += BATCH_MAX) {
            out.addAll(submitChunk(bodies.subList(start, Math.min(start + BATCH_MAX, bodies.size()))));
        }
        return out;
    }

    private List<BatchResult> submitChunk(List<ObjectNode> bodies) {
        BatchResult[] results = new BatchResult[bodies.size()];
        List<Integer> pending = new ArrayList<>();
        for (int i = 0; i < bodies.size(); i++) {
            pending.add(i);
        }
        long backoff = 100;
        long giveUp = System.nanoTime() + SUBMIT_RETRY_MS * 1_000_000;
        while (true) {
            boolean late = System.nanoTime() + backoff * 1_000_000 - giveUp > 0;
            ObjectNode body = mapper.createObjectNode();
            var array = body.putArray("tasks");
            for (int i : pending) {
                array.add(bodies.get(i));
            }
            try {
                JsonNode answer = call("POST", "/v1/tasks:batch", body, null).path("results");
                List<Integer> again = new ArrayList<>();
                for (int k = 0; k < pending.size(); k++) {
                    int i = pending.get(k);
                    JsonNode item = answer.path(k);
                    int status = item.path("status").asInt();
                    if (status >= 200 && status < 300 && item.path("task").isObject()) {
                        ObjectNode task = (ObjectNode) item.get("task");
                        task.put("created", item.path("created").asBoolean(true));
                        results[i] = new BatchResult(new Task(task, mapper), null);
                    } else if (status == 429 && !late) {
                        again.add(i);
                    } else {
                        JsonNode error = item.path("error");
                        results[i] = new BatchResult(null, new ApiException(status,
                                error.path("code").asText("unknown"), error.path("message").asText("")));
                    }
                }
                if (again.isEmpty()) {
                    return List.of(results);
                }
                pending = again;
            } catch (OrchestratorException e) {
                if (late || e.rejected() || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
            sleep(backoff);
            backoff = Math.min(backoff * 2, 1000);
        }
    }

    private Task submit(String queue, Object payload, Step plan, TaskOptions options, Long waitMs) {
        ObjectNode body = submitBody(queue, payload, plan, options);
        if (waitMs != null) {
            body.put("wait_ms", waitMs);
        }
        long backoff = 100;
        long giveUp = System.nanoTime() + SUBMIT_RETRY_MS * 1_000_000;
        while (true) {
            try {
                return new Task(call("POST", "/v1/tasks", body, options.traceparent), mapper);
            } catch (OrchestratorException e) {
                if (System.nanoTime() + backoff * 1_000_000 - giveUp > 0
                        || e.rejected() || Thread.currentThread().isInterrupted()) {
                    throw e;
                }
            }
            sleep(backoff);
            backoff = Math.min(backoff * 2, 1000);
        }
    }

    /** Sends one request, to each address in turn until one leads. */
    JsonNode call(String method, String path, JsonNode body, String traceparent) {
        for (int step = 0; ; step++) {
            int used = current.get();
            try {
                return read(http.send(request(used, method, path, body, traceparent),
                        BodyHandlers.ofByteArray()));
            } catch (IOException e) {
                if (step + 1 >= bases.size()) {
                    throw new OrchestratorException(method + " " + path + ": " + e, e);
                }
            } catch (ApiException e) {
                if (!e.code().equals("not_leader") || step + 1 >= bases.size()) {
                    throw e;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new OrchestratorException("interrupted", e);
            }
            failedAt(used);
        }
    }

    /** The index of the address in use, for {@link #request(int, String, String, JsonNode, String)}. */
    int current() {
        return current.get();
    }

    /** The address {@code used} failed: move on to the next, unless another thread already did. */
    void failedAt(int used) {
        current.compareAndSet(used, (used + 1) % bases.size());
    }

    HttpClient http() {
        return http;
    }

    HttpRequest request(int at, String method, String path, JsonNode body, String traceparent) {
        try {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(bases.get(at) + path))
                    .timeout(Duration.ofSeconds(40))
                    .header("content-type", "application/json")
                    .method(method, body == null
                            ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofByteArray(mapper.writeValueAsBytes(body)));
            if (token != null) {
                request.header("authorization", "Bearer " + token);
            }
            if (traceparent != null) {
                request.header("traceparent", traceparent);
            }
            return request.build();
        } catch (IOException e) {
            throw new IllegalArgumentException("cannot write the request as JSON", e);
        }
    }

    JsonNode read(HttpResponse<byte[]> response) throws IOException {
        int status = response.statusCode();
        if (status >= 200 && status < 300) {
            return mapper.readTree(response.body());
        }
        String code = "unknown";
        String message = new String(response.body(), StandardCharsets.UTF_8);
        try {
            JsonNode error = mapper.readTree(response.body()).path("error");
            code = error.path("code").asText(code);
            message = error.path("message").asText(message);
        } catch (IOException e) {
            // Not from the orchestrator, for example from a proxy: keep the text.
        }
        throw new ApiException(status, code, message);
    }

    static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OrchestratorException("interrupted", e);
        }
    }

    private static String encode(String part) {
        return URLEncoder.encode(part, StandardCharsets.UTF_8).replace("+", "%20");
    }
}

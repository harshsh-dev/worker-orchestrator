package io.github.harshshdev.wo;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Map;

/** Worker for sdks/conformance/crash.py; the same exists in every language. */
public class ConformanceWorker {
    record Input(int n, boolean steps) {}

    static String effect(String key) throws Exception {
        Files.writeString(Path.of(System.getenv("EFFECTS")), key + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        Thread.sleep(Long.parseLong(System.getenv().getOrDefault("WORK_MS", "0")));
        return key;
    }

    public static void main(String[] args) throws Exception {
        new Worker(Client.fromEnv(), args[0])
                .concurrency(32)
                .on("load", ctx -> Map.of("n", ctx.input(Input.class).n()))
                .on("double", ctx -> {
                    if (ctx.input(Input.class).steps()) {
                        ctx.subBlock("first", String.class, ConformanceWorker::effect);
                        ctx.subBlock("second", String.class, ConformanceWorker::effect);
                    }
                    return ctx.result("load", Input.class).n() * 2;
                })
                .on("save", ctx -> ctx.result("double", Integer.class) + 1)
                .on("refuse", ctx -> {
                    ctx.subBlock("first", String.class, ConformanceWorker::effect);
                    throw new FatalException("refused");
                })
                .on("undo", ctx -> {
                    ctx.subBlock("undo", String.class, ConformanceWorker::effect);
                    Failure.Block failed = ctx.failure().blocks().get(0);
                    String key = failed.idempotencyKey("first");
                    if (!key.equals(failed.subBlock("first", String.class))) {
                        throw new FatalException("wrong key " + key);
                    }
                    return Map.of("undid", ctx.result("double", Integer.class), "key", key);
                })
                .run();
    }
}

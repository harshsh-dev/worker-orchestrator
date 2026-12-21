package io.github.harshshdev.wo;

import static io.github.harshshdev.wo.Step.sequence;

/** One worker and one workflow of two blocks. Start an orchestrator, then run it. */
public class Hello {
    record Person(String name) {}

    public static void main(String[] args) {
        Client client = Client.fromEnv(); // ORCH_URL and API_TOKEN
        try (Worker worker = new Worker(client, "greetings")) {
            worker.on("load", ctx -> new Person(ctx.input("name")));
            worker.on("greet", ctx -> "Hello, " + ctx.result("load", Person.class).name() + "!");
            worker.start();

            Task task = client.run("greetings", new Person("Ada"), sequence("load", "greet"));
            System.out.println(task.result("greet", String.class));
        }
    }
}

# Contributing

Thanks for helping. This page says how a change gets in, and what is checked on the way.

## How a change gets in

1. Open an issue first for anything bigger than a small fix, so we can agree on the approach.
2. Fork the repository, or work on a branch, and open a pull request against `main`.
3. Fill in the pull request template (see below). The **PR description** check fails until you do.
4. CI must pass, and a code owner must approve. Conversations must be resolved.

On `main`, GitHub enforces these rules for everyone:

| Rule | Effect |
| --- | --- |
| Pull requests only | Nobody pushes to `main` directly |
| No force push | `main`'s history is never rewritten |
| No deletion | `main` and release tags (`v*`) cannot be deleted; tags cannot be moved |
| Required checks | Format and clippy, Tests on Postgres, Crash test, SDKs, Kafka bridge, Known vulnerabilities, CodeQL, PR description |
| Review | One approval from a code owner; new pushes dismiss earlier approvals |

## The pull request description

Write it yourself, in your own words. It is how a reviewer learns what you solved, why you
solved it this way, and how you know it works. It also shows that you understand the change.
The template has three sections, and the check requires each of them:

- **What and why**: the problem, the approach, and anything a reviewer should look at closely.
- **How I tested it**: the commands or steps you ran and what you saw, which tests are new, and
  what you did not test.
- **AI assistance**: whether an AI coding assistant helped with the code, and a statement that
  you wrote the description yourself.

### AI assistants

You may use an AI coding assistant for code. You are answerable for every line either way:
you must be able to explain it in review, and you must have run the tests yourself.
The description, however, must be your own writing. Say honestly whether you used an assistant;
using one is not a reason to turn a change down, but hiding it is.

No tool can tell who wrote a text. The check only looks for specific answers. A reviewer who
finds a description that doesn't match the change, or that the author can't explain, will ask
for it to be rewritten.

## Testing

Every change comes with tests that would fail without it. Before you push, run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
# Postgres tests need a database; without DATABASE_URL they are skipped.
docker run -d --name wo-pg -e POSTGRES_PASSWORD=wo -p 5432:5432 postgres:17
DATABASE_URL=postgres://postgres:wo@127.0.0.1:5432/postgres cargo test --workspace --locked
```

Write the test first and see it fail for the reason you expect, then make it pass. Wait for a
condition (a channel, a status), not a fixed sleep: fixed sleeps make tests slow and flaky.
Code that takes client input (plans, policies) also has property tests in
`crates/wo-core/src/property_tests.rs`; run more cases with `PROPTEST_CASES=5000`.
For a change to critical logic, `cargo mutants --in-diff <diff>` shows changes the tests miss.

Production code must not panic: clippy denies `unwrap`, `expect`, `panic!`, `unreachable!`, `todo!`,
`unimplemented!` and indexing (`v[i]`, `&s[a..b]`, `map["key"]`) outside tests. Return an error
instead, and read with `get`, `get_mut`, `first` or a slice pattern such as `let [one] = v.as_slice()`.
In a JSON value, `value["key"]` is safe, but in a `serde_json::Map` a missing key panics; use
`.get("key")` for both.

Changes to an SDK also run that SDK's tests against a local server (see `sdks/README.md`).
For coverage, `cargo llvm-cov --workspace` shows what your tests reach. New code should be
covered almost completely.

## Security

Do not report vulnerabilities in public issues. See [SECURITY.md](SECURITY.md).

## License

Unless you say otherwise, any contribution you submit for inclusion is licensed under
MIT OR Apache-2.0, as the project is, without additional terms.

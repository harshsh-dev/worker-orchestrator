package wo

// Step is one node of a plan: a block, a sequence or a parallel group.
type Step map[string]any

// BlockOption changes a block. What is not set is taken from the task.
type BlockOption func(map[string]any)

// Queue runs the block on another queue, with that queue's limits and workers.
func Queue(name string) BlockOption { return func(b map[string]any) { b["queue"] = name } }

// Payload gives the block its own payload, next to the task's input.
func Payload(v any) BlockOption { return func(b map[string]any) { b["payload"] = v } }

// ConcurrencyKey limits the block alone: blocks with the same key run one at a time.
func ConcurrencyKey(key string) BlockOption {
	return func(b map[string]any) { b["concurrency_key"] = key }
}

// MaxAttempts is how often the block is tried, including the first time.
func MaxAttempts(n int) BlockOption { return func(b map[string]any) { b["max_attempts"] = n } }

// TimeoutMs is the longest one attempt may run, even while the worker heartbeats. Then
// the attempt fails and is retried.
func TimeoutMs(ms int64) BlockOption { return func(b map[string]any) { b["timeout_ms"] = ms } }

// MaxDurationMs is the longest all attempts together may take, from the first start.
func MaxDurationMs(ms int64) BlockOption {
	return func(b map[string]any) { b["max_duration_ms"] = ms }
}

// DelayMs makes the block wait this long before it starts, holding nothing.
func DelayMs(ms int64) BlockOption { return func(b map[string]any) { b["delay_ms"] = ms } }

// Priority from 0 to 255; higher runs first.
func Priority(p uint8) BlockOption { return func(b map[string]any) { b["priority"] = p } }

// Block is one unit of work. Its name selects the handler.
func Block(name string, options ...BlockOption) Step {
	b := map[string]any{"name": name}
	for _, o := range options {
		o(b)
	}
	return Step{"block": b}
}

// Sequence runs steps one after another. The first failure skips the rest.
func Sequence(steps ...Step) Step { return Step{"sequence": steps} }

// Parallel runs steps at the same time. All must succeed; a failure cancels the others.
func Parallel(steps ...Step) Step {
	return Step{"parallel": map[string]any{"steps": steps}}
}

// ParallelWaitAll is Parallel, but after a failure the others may finish first.
func ParallelWaitAll(steps ...Step) Step {
	return Step{"parallel": map[string]any{"steps": steps, "on_failure": "wait_all"}}
}

// AtLeast runs steps at the same time and cancels the rest once n have succeeded.
func AtLeast(n int, steps ...Step) Step {
	return Step{"parallel": map[string]any{"steps": steps, "join": map[string]any{"at_least": n}}}
}

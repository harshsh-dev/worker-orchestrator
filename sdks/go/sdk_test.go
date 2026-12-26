package wo

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// setup runs against a real orchestrator: ORCH_URL, and API_TOKEN if it has one.
func setup(t *testing.T) (context.Context, *Client, *Worker) {
	if os.Getenv("ORCH_URL") == "" {
		t.Skip("needs ORCH_URL")
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	client := ClientFromEnv()
	queue := fmt.Sprintf("go-%d", time.Now().UnixNano())
	config := QueueConfig{RetryBackoffMs: 10, LeaseMs: 1000, MaxAttempts: 3}
	if err := client.ConfigureQueue(ctx, queue, config); err != nil {
		t.Fatal(err)
	}
	return ctx, client, NewWorker(client, queue)
}

// start returns a function that stops the worker and gives Run's answer.
func start(t *testing.T, w *Worker) func() error {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	stop := sync.OnceValue(func() error { cancel(); return <-done })
	t.Cleanup(func() { stop() })
	return stop
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestPlanPassesInputPayloadAndResults(t *testing.T) {
	ctx, client, w := setup(t)
	number := func(from func(any) error) int {
		var n int
		check(t, from(&n))
		return n
	}
	result := func(e *Execution, block string) int {
		return number(func(v any) error { return e.Result(block, v) })
	}
	w.On("a", func(_ context.Context, e *Execution) (any, error) { return number(e.Input) + 1, nil })
	w.On("b", func(_ context.Context, e *Execution) (any, error) { return result(e, "a") * number(e.Payload), nil })
	w.On("c", func(_ context.Context, e *Execution) (any, error) { return result(e, "a") * 100, nil })
	w.On("d", func(_ context.Context, e *Execution) (any, error) { return []int{result(e, "b"), result(e, "c")}, nil })
	w.On(w.queue, func(_ context.Context, e *Execution) (any, error) { return number(e.Input) + number(e.Payload), nil })
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue, Payload: 1,
		Plan: Sequence(Block("a"), Parallel(Block("b", Payload(10)), Block("c")), Block("d"))})
	check(t, err)
	var d []int
	check(t, task.BlockResult("d", &d))
	if !reflect.DeepEqual(d, []int{20, 200}) || !task.Created {
		t.Fatal(d, task)
	}
	plain, err := client.Run(ctx, Request{Queue: w.queue, Payload: 4})
	check(t, err)
	if string(plain.Result) != "8" {
		t.Fatal(string(plain.Result))
	}
}

func TestErrorsAreRetriedButFatalOnesAreNot(t *testing.T) {
	ctx, client, w := setup(t)
	var tries atomic.Int32
	w.On("flaky", func(_ context.Context, e *Execution) (any, error) {
		tries.Add(1)
		switch e.Attempt {
		case 1:
			return nil, errors.New("not\x00yet")
		case 2:
			panic("oops")
		}
		return "ok", nil
	})
	w.On("fatal", func(context.Context, *Execution) (any, error) {
		tries.Add(1)
		return nil, fmt.Errorf("load: %w", Fatal(errors.New("no such order")))
	})
	w.On("bad", func(context.Context, *Execution) (any, error) { return func() {}, nil })
	start(t, w)
	_, err := client.Run(ctx, Request{Queue: w.queue, Plan: Block("flaky")})
	check(t, err)
	if tries.Swap(0) != 3 {
		t.Fatal("expected 3 tries")
	}
	for block, want := range map[string]string{"fatal": "no such order", "bad": "not JSON", "nobody": "no handler"} {
		_, err := client.Run(ctx, Request{Queue: w.queue, Plan: Sequence(Block(block), Block("flaky"))})
		var failed *TaskFailedError
		if !errors.As(err, &failed) || !strings.Contains(failed.Task.Error, want) {
			t.Fatal(block, err)
		}
	}
	if tries.Load() != 1 {
		t.Fatal("a fatal error was tried again")
	}
}

type validationError struct{}

func (validationError) Error() string { return "ValidationError: amount < 0" }

func TestRetryPolicies(t *testing.T) {
	ctx, client, w := setup(t)
	var tries atomic.Int32
	w.On("check", func(context.Context, *Execution) (any, error) {
		tries.Add(1)
		return nil, validationError{}
	})
	w.On("flaky", func(_ context.Context, e *Execution) (any, error) {
		tries.Add(1)
		if e.Attempt < 4 {
			return nil, errors.New("slow")
		}
		return e.Attempt, nil
	})
	start(t, w)
	policy := &RetryPolicy{InitialMs: 5, NonRetryableErrors: []string{"ValidationError"}}
	_, err := client.Run(ctx, Request{Queue: w.queue, Plan: Block("check"), Retry: policy})
	var failed *TaskFailedError
	if !errors.As(err, &failed) || tries.Swap(0) != 1 {
		t.Fatal("a non-retryable error was retried", err)
	}
	// The block allows more attempts than the queue's 3.
	plan := Block("flaky", Retry(RetryPolicy{MaxAttempts: 4, Multiplier: 1}))
	task, err := client.Run(ctx, Request{Queue: w.queue, Plan: plan, Retry: policy})
	check(t, err)
	var n int
	check(t, task.BlockResult("flaky", &n))
	if n != 4 || tries.Load() != 4 {
		t.Fatal(n, tries.Load())
	}
	waiting, err := client.Submit(ctx, Request{Queue: w.queue + "-idle", Retry: &RetryPolicy{InitialMs: 60_000, MaxAttempts: 2}})
	check(t, err)
	got, err := client.Get(ctx, waiting.ID)
	check(t, err)
	want := RetryPolicy{InitialMs: 60_000, Multiplier: 2, MaxMs: 60_000, MaxAttempts: 2}
	if got.Retry == nil || !reflect.DeepEqual(*got.Retry, want) || got.NextRetryAtMs != 0 {
		t.Fatal(got.Retry, got.NextRetryAtMs)
	}
	if _, err := client.Submit(ctx, Request{Queue: w.queue, Retry: &RetryPolicy{Multiplier: 0.5}}); err == nil {
		t.Fatal("a multiplier below 1 was accepted")
	}
}

func TestOnFailureSteps(t *testing.T) {
	ctx, client, w := setup(t)
	w.On("charge", func(ctx context.Context, e *Execution) (any, error) {
		if e.Failure != nil {
			t.Error("nothing failed yet")
		}
		_, err := SubBlock(ctx, e, "card", func(string) (string, error) { return "tx-1", nil })
		return nil, errors.Join(err, Fatal(errors.New("no answer")))
	})
	w.On("refund", func(_ context.Context, e *Execution) (any, error) {
		var card string
		ok, err := e.Failure.Blocks[0].SubBlock("card", &card)
		return []any{e.Failure.Cancelled, e.Failure.Error, e.Failure.Blocks[0].Name, ok, card}, err
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue, Plan: Block("charge"), OnFailure: Block("refund")})
	var failed *TaskFailedError
	if !errors.As(err, &failed) {
		t.Fatal(err)
	}
	var got []any
	check(t, task.BlockResult("refund", &got))
	want := []any{false, "block charge failed: no answer", "charge", true, "tx-1"}
	if !reflect.DeepEqual(got, want) || task.Error != want[1] {
		t.Fatal(got, task.Error)
	}
}

func TestSubBlocksResume(t *testing.T) {
	ctx, client, w := setup(t)
	var ran []string
	step := func(out string) func(string) (string, error) {
		return func(key string) (string, error) { ran = append(ran, key); return out, nil }
	}
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		first, err := SubBlock(ctx, e, "pick", step("picked"))
		if err != nil {
			return nil, err
		}
		if e.Attempt == 1 {
			return nil, errors.New("crash")
		}
		second, err := SubBlock(ctx, e, "pack", step("packed"))
		return first + second, err
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue})
	check(t, err)
	want := []string{task.ID + ":pick", task.ID + ":pack"}
	if string(task.Result) != `"pickedpacked"` || !reflect.DeepEqual(ran, want) {
		t.Fatal(string(task.Result), ran)
	}
}

func TestHeartbeatsKeepALongTask(t *testing.T) {
	ctx, client, w := setup(t)
	w.On(w.queue, func(_ context.Context, e *Execution) (any, error) {
		time.Sleep(2500 * time.Millisecond) // the lease is 1 s
		return e.Attempt, nil
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue})
	check(t, err)
	if string(task.Result) != "1" {
		t.Fatal(string(task.Result))
	}
}

func TestAHungAttemptTimesOutAlthoughItHeartbeats(t *testing.T) {
	ctx, client, w := setup(t)
	w.On(w.queue, func(ctx context.Context, _ *Execution) (any, error) {
		select {
		case <-ctx.Done(): // the lease is gone
			return nil, ctx.Err()
		case <-time.After(3 * time.Second):
			return "late", nil
		}
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: w.queue, TimeoutMs: 1500, MaxAttempts: 1})
	var failed *TaskFailedError
	if !errors.As(err, &failed) || !strings.Contains(task.Error, "timeout_ms (1500 ms)") {
		t.Fatal(err, task)
	}
}

func TestASleepFreesTheWorkerAndResumesAfterIt(t *testing.T) {
	ctx, client, w := setup(t)
	var mu sync.Mutex
	runs, charges := 0, 0
	w.On(w.queue, func(ctx context.Context, e *Execution) (any, error) {
		mu.Lock()
		runs++
		mu.Unlock()
		if _, err := SubBlock(ctx, e, "charge", func(string) (string, error) {
			mu.Lock()
			charges++
			mu.Unlock()
			return "ok", nil
		}); err != nil {
			return nil, err
		}
		if err := e.Sleep(ctx, "cool-down", 1500*time.Millisecond); err != nil {
			return nil, err
		}
		return e.Attempt, nil
	})
	start(t, w)
	started := time.Now()
	task, err := client.Run(ctx, Request{Queue: w.queue})
	check(t, err)
	for !task.State.Done() {
		time.Sleep(50 * time.Millisecond)
		task, err = client.Get(ctx, task.ID)
		check(t, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if string(task.Result) != "1" || runs != 2 || charges != 1 || time.Since(started) < 1500*time.Millisecond {
		t.Fatal(string(task.Result), runs, charges, time.Since(started))
	}
}

func TestADelayedTaskWaitsAsSleeping(t *testing.T) {
	ctx, client, w := setup(t)
	w.On(w.queue, func(context.Context, *Execution) (any, error) { return "ran", nil })
	start(t, w)
	started := time.Now()
	task, err := client.Submit(ctx, Request{Queue: w.queue, DelayMs: 1000})
	check(t, err)
	if task.State != Sleeping {
		t.Fatal(task.State)
	}
	for !task.State.Done() {
		time.Sleep(50 * time.Millisecond)
		task, err = client.Get(ctx, task.ID)
		check(t, err)
	}
	if string(task.Result) != `"ran"` || time.Since(started) < time.Second {
		t.Fatal(string(task.Result), time.Since(started))
	}
}

func TestCancelReachesTheHandler(t *testing.T) {
	ctx, client, w := setup(t)
	started, stopped := make(chan struct{}), make(chan struct{})
	w.On(w.queue, func(ctx context.Context, _ *Execution) (any, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	})
	start(t, w)
	short, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	task, err := client.Run(short, Request{Queue: w.queue})
	if !errors.Is(err, context.DeadlineExceeded) || task == nil {
		t.Fatal(task, err)
	}
	<-started
	_, err = client.Cancel(ctx, task.ID)
	check(t, err)
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("the handler was not told")
	}
}

func TestOneKeyRunsInOrder(t *testing.T) {
	ctx, client, w := setup(t)
	var busy atomic.Int32
	var seen []int
	done := make(chan struct{})
	w.On(w.queue, func(_ context.Context, e *Execution) (any, error) {
		if busy.Add(1) > 1 {
			t.Error("two at once")
		}
		defer busy.Add(-1)
		var n int
		err := e.Payload(&n)
		time.Sleep(5 * time.Millisecond)
		seen = append(seen, n)
		if n == 19 {
			close(done)
		}
		return nil, err
	})
	start(t, w)
	var last *Task
	for i := range [20]struct{}{} {
		var err error
		last, err = client.Submit(ctx, Request{Queue: w.queue, Payload: i, ConcurrencyKey: "k",
			IdempotencyKey: fmt.Sprint(w.queue, i)})
		check(t, err)
	}
	again, err := client.Submit(ctx, Request{Queue: w.queue, IdempotencyKey: fmt.Sprint(w.queue, 19)})
	check(t, err)
	if again.ID != last.ID || again.Created {
		t.Fatal("a second task was made")
	}
	<-done
	for i, n := range seen {
		if i != n {
			t.Fatal(seen)
		}
	}
}

func TestBatchSubmit(t *testing.T) {
	ctx, client, w := setup(t)
	var mu sync.Mutex
	var seen []int
	w.On(w.queue, func(_ context.Context, e *Execution) (any, error) {
		var n int
		err := e.Payload(&n)
		mu.Lock()
		seen = append(seen, n)
		mu.Unlock()
		return nil, err
	})
	var rs []Request
	for i := range 1200 {
		rs = append(rs, Request{Queue: w.queue, Payload: i, ConcurrencyKey: "k"})
	}
	rs[600].OnFailure = Block("undo") // invalid: no plan
	rs = append(rs, Request{Queue: w.queue, Payload: -1, IdempotencyKey: w.queue + "-once"},
		Request{Queue: w.queue, Payload: -1, IdempotencyKey: w.queue + "-once"})
	results, err := client.SubmitBatch(ctx, rs)
	check(t, err)
	if len(results) != 1202 {
		t.Fatal(len(results))
	}
	var apiErr *APIError
	if !errors.As(results[600].Err, &apiErr) || apiErr.Status != 400 {
		t.Fatalf("task 600: %v", results[600].Err)
	}
	if results[1200].Task.ID != results[1201].Task.ID || results[1201].Task.Created || !results[1200].Task.Created {
		t.Fatal("a second task was made")
	}
	start(t, w)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n == 1200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d ran", n)
		}
	}
	// One key: they ran in submit order.
	want := 0
	for _, n := range seen {
		if n == -1 {
			continue
		}
		if want == 600 {
			want++
		}
		if n != want {
			t.Fatalf("ran %d, expected %d", n, want)
		}
		want++
	}
}

func TestRunFinishesRunningWorkAtTheEnd(t *testing.T) {
	ctx, client, w := setup(t)
	started := make(chan struct{})
	w.On(w.queue, func(ctx context.Context, _ *Execution) (any, error) {
		close(started)
		time.Sleep(500 * time.Millisecond)
		return "done", ctx.Err()
	})
	stop := start(t, w)
	task, err := client.Submit(ctx, Request{Queue: w.queue})
	check(t, err)
	<-started
	check(t, stop())
	task, err = client.Get(ctx, task.ID)
	check(t, err)
	if string(task.Result) != `"done"` {
		t.Fatal(task)
	}
}

func TestClientErrors(t *testing.T) {
	ctx, client, w := setup(t)
	var e *APIError
	if _, err := client.Submit(ctx, Request{Queue: "not a queue"}); !errors.As(err, &e) || e.Status != 400 {
		t.Fatal(err)
	}
	if _, err := client.Submit(ctx, Request{Queue: w.queue, Payload: func() {}}); err == nil {
		t.Fatal("a function is not JSON")
	}
	if os.Getenv("API_TOKEN") != "" {
		_, err := NewClient(os.Getenv("ORCH_URL"), WithToken("wrong")).Get(ctx, "x")
		if !errors.As(err, &e) || e.Status != 401 {
			t.Fatal(err)
		}
	}
}

// Package wo is the client and worker for the worker orchestrator.
// It needs only the standard library.
package wo

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"
)

// maxWait is the longest the server lets one request wait for a result.
const maxWait = 30 * time.Second

// Client talks to the orchestrator. It is safe for concurrent use.
type Client struct {
	// Addresses of the orchestrators of one database: the leader and its standbys.
	bases []string
	// Index of the address that answered last.
	current atomic.Int64
	token   string
	http    *http.Client
}

// How long Submit keeps retrying: longer than a failover to a standby takes.
const submitRetry = 15 * time.Second

// ClientOption changes a Client.
type ClientOption func(*Client)

// WithToken sends the token with every request, for a server started with API_TOKEN.
func WithToken(token string) ClientOption { return func(c *Client) { c.token = token } }

// WithHTTPClient replaces the HTTP client. Its timeout must be above 30 s, the longest a
// request can wait at the server.
func WithHTTPClient(h *http.Client) ClientOption { return func(c *Client) { c.http = h } }

// NewClient makes a client for an address like http://localhost:8080. With a leader and
// standbys, list their addresses separated by commas: requests go to the one that leads, and
// move on when it cannot be reached or answers that it does not lead.
func NewClient(baseURL string, options ...ClientOption) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// Keep the connections of a busy worker open between requests.
	transport.MaxIdleConns = 0
	transport.MaxIdleConnsPerHost = 4096
	c := &Client{http: &http.Client{Transport: transport, Timeout: 40 * time.Second}}
	for _, b := range strings.Split(baseURL, ",") {
		if b = strings.TrimRight(strings.TrimSpace(b), "/"); b != "" {
			c.bases = append(c.bases, b)
		}
	}
	if len(c.bases) == 0 {
		c.bases = []string{""}
	}
	for _, o := range options {
		o(c)
	}
	return c
}

// ClientFromEnv takes the address from ORCH_URL and the token from API_TOKEN.
func ClientFromEnv() *Client {
	base := os.Getenv("ORCH_URL")
	if base == "" {
		base = "http://localhost:8080"
	}
	return NewClient(base, WithToken(os.Getenv("API_TOKEN")))
}

// APIError is an error answer of the orchestrator.
type APIError struct {
	Status  int
	Code    string
	Message string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("orchestrator returned %d (%s): %s", e.Status, e.Code, e.Message)
}

// rejected: the request itself was refused, so sending it again is useless.
func rejected(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Status >= 400 && e.Status < 500 &&
		e.Status != http.StatusRequestTimeout && e.Status != http.StatusTooManyRequests
}

func leaseLost(err error) bool {
	var e *APIError
	return errors.As(err, &e) && e.Code == "lease_lost"
}

// TaskFailedError: the task ended without success.
type TaskFailedError struct{ Task *Task }

func (e *TaskFailedError) Error() string {
	return fmt.Sprintf("task %s %s: %s", e.Task.ID, e.Task.State, e.Task.Error)
}

// State of a task.
type State string

const (
	Queued    State = "queued"
	Running   State = "running"
	RetryWait State = "retry_wait"
	Sleeping  State = "sleeping"
	Succeeded State = "succeeded"
	Failed    State = "failed"
	Cancelled State = "cancelled"
	Expired   State = "expired"
)

// Done tells whether the state is final.
func (s State) Done() bool {
	return s == Succeeded || s == Failed || s == Cancelled || s == Expired
}

// Task is the state of a submitted task.
type Task struct {
	ID      string `json:"id"`
	Queue   string `json:"queue"`
	State   State  `json:"state"`
	Attempt int    `json:"attempt"`
	// Result of a task with a plan holds the results of its blocks by name.
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error"`
	Blocks []BlockState    `json:"blocks"`
	// Created is false if the idempotency key matched an earlier task, which is returned
	// instead. Only set by Submit and Run.
	Created bool `json:"created"`
	// Archived is true if that earlier task was already removed: its state is final, but
	// its result, error and blocks are no longer kept.
	Archived bool `json:"archived"`
	// Retry is the retry policy in effect, every field resolved.
	Retry *RetryPolicy `json:"retry"`
	// NextRetryAtMs: while the task waits for a retry, when it starts (unix ms).
	NextRetryAtMs int64 `json:"next_retry_at_ms"`
}

// BlockState is the state of one block of a task: pending, active, succeeded, failed,
// cancelled or skipped.
type BlockState struct {
	Name   string          `json:"name"`
	State  string          `json:"state"`
	Result json.RawMessage `json:"result"`
	Error  string          `json:"error"`
}

// BlockResult decodes the result of one block into v.
func (t *Task) BlockResult(name string, v any) error {
	for _, b := range t.Blocks {
		if b.Name == name {
			return decode(b.Result, v)
		}
	}
	return fmt.Errorf("the task has no block %q", name)
}

func decode(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		raw = json.RawMessage("null")
	}
	return json.Unmarshal(raw, v)
}

// Request is a task to submit. Only Queue is required.
type Request struct {
	Queue   string `json:"queue"`
	Payload any    `json:"payload,omitempty"`
	// Plan makes the task a workflow. Without it the task is a single block.
	Plan Step `json:"plan,omitempty"`
	// OnFailure runs if the plan fails, or is cancelled after it began. It starts when all
	// blocks of the plan have stopped, and finds the reason in Execution.Failure. The task
	// still ends as failed or cancelled.
	OnFailure Step `json:"on_failure,omitempty"`
	// ConcurrencyKey: tasks with the same key run one at a time in arrival order.
	ConcurrencyKey string `json:"concurrency_key,omitempty"`
	// IdempotencyKey: submitting again with the same key returns the first task.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// IdempotencyTTLMs: how long after the task finished its key still returns it, instead
	// of the queue's setting (7 days by default). Nil keeps the queue's setting.
	IdempotencyTTLMs *int64 `json:"idempotency_ttl_ms,omitempty"`
	Priority         uint8  `json:"priority,omitempty"`
	MaxAttempts      int    `json:"max_attempts,omitempty"`
	StartDeadlineMs  int64  `json:"start_deadline_ms,omitempty"`
	// TimeoutMs is the longest one attempt may run, even while its worker heartbeats; then
	// it fails and is retried. MaxDurationMs is the longest all attempts together may take,
	// from the first start. With a plan, both are defaults of its blocks.
	TimeoutMs     int64 `json:"timeout_ms,omitempty"`
	MaxDurationMs int64 `json:"max_duration_ms,omitempty"`
	// DelayMs starts the task this long after the submit; until then it is sleeping and
	// holds nothing.
	DelayMs int64 `json:"delay_ms,omitempty"`
	// Retry says how failed attempts are retried; with a plan, the default of its blocks.
	Retry *RetryPolicy `json:"retry,omitempty"`
	// Traceparent continues a W3C trace.
	Traceparent string `json:"-"`
	WaitMs      *int64 `json:"wait_ms,omitempty"`
}

// QueueConfig holds a queue's settings. What is zero gets the server's default.
type QueueConfig struct {
	MaxRunning     int   `json:"max_running,omitempty"`
	MaxPerKey      int   `json:"max_per_key,omitempty"`
	LeaseMs        int64 `json:"lease_ms,omitempty"`
	MaxAttempts    int   `json:"max_attempts,omitempty"`
	RetryBackoffMs int64 `json:"retry_backoff_ms,omitempty"`
	// IdempotencyTTLMs: how long after a task finished its idempotency key still returns it.
	IdempotencyTTLMs *int64 `json:"idempotency_ttl_ms,omitempty"`
}

// ConfigureQueue creates a queue or replaces its settings.
func (c *Client) ConfigureQueue(ctx context.Context, name string, config QueueConfig) error {
	return c.call(ctx, http.MethodPut, "/v1/queues/"+url.PathEscape(name), "", config, nil)
}

// Submit stores a task and returns at once.
//
// Connection problems are retried. That cannot create a second task: without an
// IdempotencyKey a random one is used, kept only as long as the task.
func (c *Client) Submit(ctx context.Context, r Request) (*Task, error) {
	if err := retrySafe(&r); err != nil {
		return nil, err
	}
	// Long enough to ride out a failover to a standby.
	backoff, giveUp := 100*time.Millisecond, time.Now().Add(submitRetry)
	for {
		var t Task
		err := c.call(ctx, http.MethodPost, "/v1/tasks", r.Traceparent, r, &t)
		if err == nil {
			return &t, nil
		}
		var bad *json.UnsupportedValueError
		var badType *json.UnsupportedTypeError
		if time.Now().Add(backoff).After(giveUp) || rejected(err) || errors.As(err, &bad) || errors.As(err, &badType) {
			return nil, err
		}
		if !sleep(ctx, backoff) {
			return nil, err
		}
		backoff = min(backoff*2, time.Second)
	}
}

// retrySafe gives a request without an idempotency key a random one, so that sending it
// again creates nothing twice.
func retrySafe(r *Request) error {
	if r.IdempotencyKey != "" {
		return nil
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return err
	}
	r.IdempotencyKey = fmt.Sprintf("%x", id)
	if r.IdempotencyTTLMs == nil {
		// A random key only makes retries safe; nobody submits it again later.
		zero := int64(0)
		r.IdempotencyTTLMs = &zero
	}
	return nil
}

// batchMax is the most tasks per batch request, as the orchestrator accepts.
const batchMax = 1000

// BatchResult is what became of one task of SubmitBatch: the task, or why it was refused.
type BatchResult struct {
	Task *Task
	Err  error
}

// SubmitBatch submits many tasks with few requests (1,000 per request) and returns one
// result per request, in order. Like Submit, it retries what failed for a transient reason
// (also 429 of single tasks) for a while, and sends requests without an idempotency key
// with a random one, so a retry creates nothing twice. It errs only if a whole request was
// refused or never got through.
func (c *Client) SubmitBatch(ctx context.Context, rs []Request) ([]BatchResult, error) {
	out := make([]BatchResult, 0, len(rs))
	for start := 0; start < len(rs); start += batchMax {
		chunk := make([]Request, len(rs[start:min(start+batchMax, len(rs))]))
		copy(chunk, rs[start:min(start+batchMax, len(rs))])
		for i := range chunk {
			if err := retrySafe(&chunk[i]); err != nil {
				return nil, err
			}
		}
		results, err := c.submitChunk(ctx, chunk)
		if err != nil {
			return nil, err
		}
		out = append(out, results...)
	}
	return out, nil
}

type batchItem struct {
	Status  int   `json:"status"`
	Task    *Task `json:"task"`
	Created bool  `json:"created"`
	Error   *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *Client) submitChunk(ctx context.Context, chunk []Request) ([]BatchResult, error) {
	results := make([]BatchResult, len(chunk))
	pending := make([]int, len(chunk))
	for i := range pending {
		pending[i] = i
	}
	backoff, giveUp := 100*time.Millisecond, time.Now().Add(submitRetry)
	for {
		late := time.Now().Add(backoff).After(giveUp)
		body := struct {
			Tasks []Request `json:"tasks"`
		}{}
		for _, i := range pending {
			body.Tasks = append(body.Tasks, chunk[i])
		}
		var answer struct {
			Results []batchItem `json:"results"`
		}
		err := c.call(ctx, http.MethodPost, "/v1/tasks:batch", "", body, &answer)
		if err == nil {
			var again []int
			for k, item := range answer.Results {
				i := pending[k]
				switch {
				case item.Status >= 200 && item.Status < 300 && item.Task != nil:
					item.Task.Created = item.Created
					results[i] = BatchResult{Task: item.Task}
				case item.Status == http.StatusTooManyRequests && !late:
					again = append(again, i)
				default:
					e := &APIError{Status: item.Status, Code: "unknown"}
					if item.Error != nil {
						e.Code, e.Message = item.Error.Code, item.Error.Message
					}
					results[i] = BatchResult{Err: e}
				}
			}
			if len(again) == 0 {
				return results, nil
			}
			pending = again
		} else {
			var bad *json.UnsupportedValueError
			var badType *json.UnsupportedTypeError
			if late || rejected(err) || errors.As(err, &bad) || errors.As(err, &badType) {
				return nil, err
			}
		}
		if !sleep(ctx, backoff) {
			return nil, ctx.Err()
		}
		backoff = min(backoff*2, time.Second)
	}
}

// Run submits a task and waits until it is finished or ctx ends; the task itself goes on.
// A task that ended without success gives a *TaskFailedError. If ctx ends after the task
// was accepted, the task is returned together with the error.
func (c *Client) Run(ctx context.Context, r Request) (*Task, error) {
	wait := maxWait
	if end, ok := ctx.Deadline(); ok {
		// Answer a little before ctx ends, so that the caller still gets the task.
		wait = min(wait, max(0, time.Until(end)*9/10))
	}
	ms := wait.Milliseconds()
	r.WaitMs = &ms
	t, err := c.Submit(ctx, r)
	if err != nil {
		return nil, err
	}
	pause := 50 * time.Millisecond
	for !t.State.Done() {
		if !sleep(ctx, pause) {
			return t, ctx.Err()
		}
		pause = min(2*pause, time.Second)
		now, err := c.Get(ctx, t.ID)
		if rejected(err) {
			return t, err
		}
		if err == nil {
			now.Created = t.Created
			t = now
		}
	}
	if t.State != Succeeded {
		return t, &TaskFailedError{t}
	}
	return t, nil
}

// Get returns a task's current state. Finished tasks are kept for a limited time.
func (c *Client) Get(ctx context.Context, id string) (*Task, error) {
	var t Task
	if err := c.call(ctx, http.MethodGet, "/v1/tasks/"+url.PathEscape(id), "", nil, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// Cancel cancels a task. Running handlers have their context cancelled.
func (c *Client) Cancel(ctx context.Context, id string) (*Task, error) {
	var t Task
	path := "/v1/tasks/" + url.PathEscape(id) + "/cancel"
	if err := c.call(ctx, http.MethodPost, path, "", nil, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// call sends one request, to each address in turn until one leads.
func (c *Client) call(ctx context.Context, method, path, traceparent string, in, out any) error {
	var data []byte
	if in != nil {
		var err error
		if data, err = json.Marshal(in); err != nil {
			return fmt.Errorf("cannot encode the request: %w", err)
		}
	}
	n := int64(len(c.bases))
	for step := int64(0); ; step++ {
		used := c.current.Load()
		err := c.callAt(ctx, c.bases[used%n], method, path, traceparent, data, in != nil, out)
		var e *APIError
		elsewhere := err != nil && ctx.Err() == nil &&
			(!errors.As(err, &e) || e.Code == "not_leader")
		if !elsewhere || step+1 == n {
			return err
		}
		c.current.CompareAndSwap(used, (used+1)%n)
	}
}

func (c *Client) callAt(ctx context.Context, base, method, path, traceparent string, data []byte, hasBody bool, out any) error {
	var body io.Reader
	if hasBody {
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if c.token != "" {
		req.Header.Set("authorization", "Bearer "+c.token)
	}
	if traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// Read to the end, or the connection is not used again.
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		var e struct {
			Error struct{ Code, Message string }
		}
		if json.Unmarshal(answer, &e) != nil || e.Error.Code == "" {
			e.Error.Code, e.Error.Message = "unknown", string(answer[:min(len(answer), 200)])
		}
		return &APIError{resp.StatusCode, e.Error.Code, e.Error.Message}
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(answer, out)
}

// sleep returns false if ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

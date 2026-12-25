package wo

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

// standby is a fake orchestrator that does not lead.
func standby(t *testing.T) string {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("content-type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":"not_leader","message":"standby"}}`))
	}))
	t.Cleanup(s.Close)
	return s.URL
}

func TestMovesPastDeadAndStandbyAddresses(t *testing.T) {
	if os.Getenv("ORCH_URL") == "" {
		t.Skip("needs ORCH_URL")
	}
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client := NewClient("http://127.0.0.1:1,"+standby(t)+","+os.Getenv("ORCH_URL"),
		WithToken(os.Getenv("API_TOKEN")))
	queue := "go-failover-" + time.Now().Format("150405.000000000")
	check(t, client.ConfigureQueue(ctx, queue, QueueConfig{RetryBackoffMs: 10}))
	w := NewWorker(client, queue)
	w.On(queue, func(_ context.Context, e *Execution) (any, error) {
		var n int
		return n * 2, e.Payload(&n)
	})
	start(t, w)
	task, err := client.Run(ctx, Request{Queue: queue, Payload: 21})
	check(t, err)
	if string(task.Result) != "42" {
		t.Fatal(string(task.Result))
	}
	if client.current.Load() != 2 {
		t.Fatal("does not remember the leader:", client.current.Load())
	}
}

func TestOnlyStandbysIsAnError(t *testing.T) {
	t.Parallel()
	client := NewClient(standby(t) + ",http://127.0.0.1:1")
	ctx := context.Background()
	_, err := client.Get(ctx, "x")
	var e *APIError
	if err == nil || errors.As(err, &e) {
		t.Fatal("want a connection error, got", err)
	}
	_, err = client.Get(ctx, "x") // now starting at the standby again
	if !errors.As(err, &e) || e.Code != "not_leader" {
		t.Fatal("want not_leader, got", err)
	}
}

func TestOtherErrorsAreNotRetriedElsewhere(t *testing.T) {
	t.Parallel()
	calls := 0
	refuse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"no"}}`))
	}))
	defer refuse.Close()
	client := NewClient(refuse.URL + "," + standby(t))
	_, err := client.Get(context.Background(), "x")
	var e *APIError
	if !errors.As(err, &e) || e.Status != 404 || calls != 1 || client.current.Load() != 0 {
		t.Fatal(err, calls, client.current.Load())
	}
}

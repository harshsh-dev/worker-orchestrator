package wo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// What Submit sends, checked against a stand-in server.
func TestRandomKeysAreKeptOnlyWithTheTask(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"t","queue":"q","state":"queued","attempt":0}`))
	}))
	defer server.Close()
	client := NewClient(server.URL)
	ctx := context.Background()
	ttl := int64(60_000)
	for _, r := range []Request{
		{Queue: "q"},
		{Queue: "q", IdempotencyKey: "pay-1"},
		{Queue: "q", IdempotencyKey: "pay-2", IdempotencyTTLMs: &ttl},
	} {
		if _, err := client.Submit(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	random, mine, withTTL := bodies[0], bodies[1], bodies[2]
	if random["idempotency_key"] == "" || random["idempotency_ttl_ms"] != float64(0) {
		t.Fatal(random)
	}
	if _, ok := mine["idempotency_ttl_ms"]; ok {
		t.Fatal(mine)
	}
	if withTTL["idempotency_ttl_ms"] != float64(60_000) {
		t.Fatal(withTTL)
	}
}

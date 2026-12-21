// Worker for sdks/conformance/crash.py; the same exists in every language.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	wo "github.com/harshsh-dev/worker-orchestrator/sdks/go"
)

type input struct {
	N     int
	Steps bool
}

func effect(key string) (string, error) {
	f, err := os.OpenFile(os.Getenv("EFFECTS"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return "", err
	}
	defer f.Close()
	ms, _ := strconv.Atoi(os.Getenv("WORK_MS"))
	_, err = f.WriteString(key + "\n")
	time.Sleep(time.Duration(ms) * time.Millisecond)
	return key, err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	w := wo.NewWorker(wo.ClientFromEnv(), os.Args[1])
	w.Concurrency = 32
	w.On("load", func(ctx context.Context, e *wo.Execution) (any, error) {
		var in input
		err := e.Input(&in)
		return map[string]int{"n": in.N}, err
	})
	w.On("double", func(ctx context.Context, e *wo.Execution) (any, error) {
		var in, loaded input
		if err := e.Input(&in); err != nil {
			return nil, err
		}
		if in.Steps {
			for _, name := range []string{"first", "second"} {
				if _, err := wo.SubBlock(ctx, e, name, effect); err != nil {
					return nil, err
				}
			}
		}
		err := e.Result("load", &loaded)
		return loaded.N * 2, err
	})
	w.On("save", func(ctx context.Context, e *wo.Execution) (any, error) {
		var n int
		err := e.Result("double", &n)
		return n + 1, err
	})
	w.On("refuse", func(ctx context.Context, e *wo.Execution) (any, error) {
		if _, err := wo.SubBlock(ctx, e, "first", effect); err != nil {
			return nil, err
		}
		return nil, wo.Fatal(errors.New("refused"))
	})
	w.On("undo", func(ctx context.Context, e *wo.Execution) (any, error) {
		if _, err := wo.SubBlock(ctx, e, "undo", effect); err != nil {
			return nil, err
		}
		var n int
		var saved string
		failed := e.Failure.Blocks[0]
		if ok, err := failed.SubBlock("first", &saved); !ok || err != nil || saved != failed.IdempotencyKey("first") {
			return nil, wo.Fatal(fmt.Errorf("saved sub-block: %v %v %q", ok, err, saved))
		}
		err := e.Result("double", &n)
		return map[string]any{"undid": n, "key": saved}, err
	})
	if err := w.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

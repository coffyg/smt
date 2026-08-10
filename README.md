# SMT — Simple Task Manager

SMT is a concurrent task scheduler for Go. It executes a large number of tasks across
pools of workers with per-target concurrency budgets, priority ordering, retries and
timeouts. Multiple processes can optionally share those concurrency budgets through
Redis.

```
go get github.com/coffyg/smt
```

## Concepts

- **Task (`ITask`)** — one unit of work. You define the struct; SMT owns its
  lifecycle (priority, retries, timeout, completion).
- **Provider (`IProvider`)** — the worker that knows *how* to run a task. Its
  `Handle(task, server)` holds your logic.
- **Server** — an execution target for a provider, expressed as a plain string
  (a URL, a DSN, a hostname). Each provider has its own pool.
- **Command** — an administrative closure queued via `ExecuteCommand`, scheduled at
  negative priority so it runs after pending work.

## How it runs

One `TaskManagerSimple` orchestrates N independent providers. Each provider gets its
own priority queue, its own server pool, and one dedicated dispatcher goroutine.

A task's path:

1. `AddTask()` — duplicate task IDs are rejected up front.
2. Queued into the provider's **priority queue**, a binary heap ordered by priority
   (higher int = sooner). Equal priorities approximate FIFO via heap-index tiebreak;
   strict FIFO is not guaranteed.
3. The dispatcher wakes on a condition variable, pops the highest-priority task and
   acquires a free server from the pool.
4. Before running, it must acquire a **concurrency slot** for that server. If none is
   free the task is re-queued with exponential backoff plus jitter, so contention
   never becomes a retry storm. After `MaxConcurrencySlotRetries` consecutive misses
   the task fails for real rather than looping forever.
5. `Handle()` runs wrapped in a timeout — no task can hang indefinitely.
6. On success the task is marked done and removed. On failure it is re-queued if its
   retry budget allows, otherwise marked permanently failed. Server and slot are
   always released.

### Concurrency budgets

Limits are semaphores keyed by server string or by prefix, so you can cap one host or
a whole group (e.g. everything under `https://api.example.com`) at N in flight. This
is the knob that actually protects your backends; the scheduler itself is cheap.

### Distributed mode

Multiple SMT processes can coordinate through Redis. **Only the concurrency slots are
shared** — every process runs its own full scheduler, and whoever calls `AddTask`
executes that task. Tasks are never handed between instances.

One process initialises as **master** (`InitTaskQueueManagerMaster`): it holds a lock
key, publishes the provider/server/limit config to Redis, and renews the lock on a
short TTL. Others initialise as slaves and read that config. If the master dies,
slaves keep scheduling against the last published config until one returns.

Keep Redis close. Distributed mode costs a few round-trips per task execution, so LAN
latency is fine and cross-region is not.

### Shutdown

`Shutdown()` closes the shutdown channel, dispatchers stop accepting new work, and the
manager waits for in-flight tasks to finish before returning.

## Usage

```go
package main

import (
	"os"
	"time"

	"github.com/coffyg/smt"
	"github.com/rs/zerolog"
)

type ThumbProvider struct{}

func (p *ThumbProvider) Name() string { return "thumbnailer" }

func (p *ThumbProvider) Handle(task smt.ITask, server string) error {
	t := task.(*ThumbTask)
	return renderThumbnail(t.SourceURL, server)
}

func main() {
	logger := zerolog.New(os.Stdout).With().Timestamp().Logger()

	thumbs := &ThumbProvider{}
	providers := []smt.IProvider{thumbs}

	servers := map[string][]string{
		thumbs.Name(): {"worker-1:8080", "worker-2:8080"},
	}

	getTimeout := func(callbackName, providerName string) time.Duration {
		return 10 * time.Second
	}

	tm := smt.NewTaskManagerSimple(&providers, servers, &logger, getTimeout)
	tm.Start()
	defer tm.Shutdown()

	tm.AddTask(NewThumbTask(thumbs, "https://example.com/a.png"))
}
```

Your task type implements `ITask`: `GetID`, `GetProvider`, `GetPriority`,
`GetMaxRetries`/`GetRetries`/`UpdateRetries`, `GetTimeout`, `GetCreatedAt`,
`GetTaskGroup`, `GetCallbackName`, `UpdateLastError`, `MarkAsSuccess`,
`MarkAsFailed`, `OnStart`, `OnComplete`.

## Notes

- Cancellation is cooperative. `DelTask` signals; a task that ignores the signal runs
  to its timeout. Hard stops must be gated inside your `Handle`.
- Persistence is the caller's job. SMT holds queues in memory; if the process dies,
  re-adding incomplete work is up to you.
- Backoff used float math before v0.0.57 and overflowed `int64` at 41+ consecutive
  slot misses, parking tasks effectively forever. Fixed with integer math and a
  hard cap — upgrade if you are below that version.

## Testing

```
go test ./...
./bench.sh
```

## License

MIT

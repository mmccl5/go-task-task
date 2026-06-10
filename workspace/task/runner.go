package task

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type Runner struct {
	mu              sync.RWMutex
	tasks           []*Task
	activeCount     int64 // Use atomic operations for this counter
	completedCount  int64 // Use atomic operations for this counter
	failedCount     int64 // Use atomic operations for this counter
}

func NewRunner() *Runner {
	return &Runner{
		tasks: make([]*Task, 0),
	}
}

func (r *Runner) AddTask(t *Task) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks = append(r.tasks, t)
}

func (r *Runner) GetActiveCount() int64 {
	return atomic.LoadInt64(&r.activeCount)
}

func (r *Runner) GetCompletedCount() int64 {
	return atomic.LoadInt64(&r.completedCount)
}

func (r *Runner) GetFailedCount() int64 {
	return atomic.LoadInt64(&r.failedCount)
}

func (r *Runner) GetTasks() []*Task {
	r.mu.RLock()
	defer r.mu.RUnlock()
	tasks := make([]*Task, len(r.tasks))
	copy(tasks, r.tasks)
	return tasks
}

func (r *Runner) Run(ctx context.Context) {
	r.mu.RLock()
	tasks := make([]*Task, len(r.tasks))
	copy(tasks, r.tasks)
	r.mu.RUnlock()

	var wg sync.WaitGroup
	for _, t := range tasks {
		wg.Add(1)
		go func(task *Task) {
			defer wg.Done()

			if ctx.Err() != nil {
				task.SetStateFailed(ctx.Err())
				atomic.AddInt64(&r.failedCount, 1)
				return
			}

			// Increment active counter
			atomic.AddInt64(&r.activeCount, 1)
			defer atomic.AddInt64(&r.activeCount, -1)

			// Atomically update state to running and set start time
			task.SetStateRunning()

			err := task.Action(ctx)

			// Atomically update final state and finish time
			if err != nil {
				task.SetStateFailed(err)
				atomic.AddInt64(&r.failedCount, 1)
			} else {
				task.SetStateCompleted()
				atomic.AddInt64(&r.completedCount, 1)
			}
		}(t)
	}
	wg.Wait()
}

func (r *Runner) RunWithTimeout(ctx context.Context, timeout time.Duration) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	
	r.Run(ctx)
	return ctx.Err()
}
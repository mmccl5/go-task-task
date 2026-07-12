package task

import (
	"context"
	"sync"
	"time"
)

type Runner struct {
	mu      sync.RWMutex
	tasks   []*Task
	running bool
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

func (r *Runner) Run(ctx context.Context) {
	r.mu.Lock()
	if r.running {
		r.mu.Unlock()
		return
	}
	r.running = true
	tasks := make([]*Task, len(r.tasks))
	copy(tasks, r.tasks)
	r.mu.Unlock()

	defer func() {
		r.mu.Lock()
		r.running = false
		r.mu.Unlock()
	}()

	var wg sync.WaitGroup
	for _, t := range tasks {
		wg.Add(1)
		go func(task *Task) {
			defer wg.Done()

			if ctx.Err() != nil {
				task.SetState(StateFailed)
				task.SetErr(ctx.Err())
				return
			}

			task.SetState(StateRunning)

			task.mu.Lock()
			task.StartedAt = time.Now()
			task.mu.Unlock()

			err := task.Action(ctx)

			task.mu.Lock()
			task.FinishedAt = time.Now()
			task.mu.Unlock()

			if err != nil {
				task.SetState(StateFailed)
				task.SetErr(err)
			} else {
				task.SetState(StateCompleted)
			}
		}(t)
	}
	wg.Wait()
}

package task

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestRunner_Run(t *testing.T) {
	runner := NewRunner()

	t1 := NewTask("1", func(ctx context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})
	t2 := NewTask("2", func(ctx context.Context) error {
		time.Sleep(10 * time.Millisecond)
		return errors.New("failed")
	})

	runner.AddTask(t1)
	runner.AddTask(t2)

	runner.Run(context.Background())

	if t1.GetState() != StateCompleted {
		t.Errorf("expected t1 to be Completed, got %s", t1.GetState())
	}
	if t2.GetState() != StateFailed {
		t.Errorf("expected t2 to be Failed, got %s", t2.GetState())
	}
}

func TestRunner_Run_Concurrent(t *testing.T) {
	runner := NewRunner()
	numTasks := 100

	var tasks []*Task
	for i := 0; i < numTasks; i++ {
		task := NewTask(fmt.Sprintf("%d", i), func(ctx context.Context) error {
			time.Sleep(5 * time.Millisecond)
			return nil
		})
		runner.AddTask(task)
		tasks = append(tasks, task)
	}

	stopChan := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				for _, task := range tasks {
					_ = task.GetState()
					_, _ = task.GetMetadata("key")
				}
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	runner.Run(context.Background())
	close(stopChan)
	wg.Wait()

	for _, task := range tasks {
		if state := task.GetState(); state != StateCompleted {
			t.Errorf("expected task %s to be Completed, got %s", task.ID, state)
		}
	}
}

func TestRunner_Run_Cancel(t *testing.T) {
	runner := NewRunner()
	ctx, cancel := context.WithCancel(context.Background())

	t1 := NewTask("1", func(ctx context.Context) error {
		time.Sleep(50 * time.Millisecond)
		return nil
	})

	runner.AddTask(t1)

	cancel()
	runner.Run(ctx)

	if state := t1.GetState(); state != StateFailed {
		t.Errorf("expected t1 to be Failed due to cancellation, got %s", state)
	}
	if err := t1.GetErr(); err != context.Canceled {
		t.Errorf("expected t1 error to be context.Canceled, got %v", err)
	}
}

func TestRunner_Run_StressWithCancel(t *testing.T) {
	runner := NewRunner()
	ctx, cancel := context.WithCancel(context.Background())
	numTasks := 100

	var tasks []*Task
	for i := 0; i < numTasks; i++ {
		task := NewTask(fmt.Sprintf("%d", i), func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
				return nil
			}
		})
		runner.AddTask(task)
		tasks = append(tasks, task)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for _, task := range tasks {
			task.SetMetadata("key", "value")
			_ = task.GetMetadata("key")
			_ = task.GetState()
			_ = task.GetHistory()
		}
	}()

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	runner.Run(ctx)
	wg.Wait()

	for _, task := range tasks {
		state := task.GetState()
		if state != StateCompleted && state != StateFailed {
			t.Errorf("task %s has invalid state %s", task.ID, state)
		}
	}
}
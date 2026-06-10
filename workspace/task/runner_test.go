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

func TestRunner_Run_StressTest(t *testing.T) {
	runner := NewRunner()
	numTasks := 1000

	var tasks []*Task
	for i := 0; i < numTasks; i++ {
		task := NewTask(fmt.Sprintf("%d", i), func(ctx context.Context) error {
			// Simulate variable execution time
			time.Sleep(time.Duration(i%10) * time.Millisecond)
			return nil
		})
		runner.AddTask(task)
		tasks = append(tasks, task)
	}

	// Multiple goroutines accessing task state concurrently
	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	// Goroutine 1: Reading states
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
					_ = task.GetHistory()
					_ = task.GetStartedAt()
					_ = task.GetFinishedAt()
				}
			}
		}
	}()

	// Goroutine 2: Reading metadata
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				for _, task := range tasks {
					_, _ = task.GetMetadata("test")
					_, _ = task.GetMetadata("status")
				}
			}
		}
	}()

	// Goroutine 3: Setting metadata
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				for _, task := range tasks {
					task.SetMetadata("test", "value")
				}
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	// Goroutine 4: Reading runner counters
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopChan:
				return
			default:
				_ = runner.GetActiveCount()
				_ = runner.GetCompletedCount()
				_ = runner.GetFailedCount()
				_ = runner.GetTasks()
			}
		}
	}()

	// Execute tasks
	runner.Run(context.Background())
	close(stopChan)
	wg.Wait()

	// Verify all tasks completed
	for _, task := range tasks {
		if state := task.GetState(); state != StateCompleted {
			t.Errorf("expected task %s to be Completed, got %s", task.ID, state)
		}
	}

	// Verify counters
	if runner.GetActiveCount() != 0 {
		t.Errorf("expected active count to be 0, got %d", runner.GetActiveCount())
	}
	if runner.GetCompletedCount() != int64(numTasks) {
		t.Errorf("expected completed count to be %d, got %d", numTasks, runner.GetCompletedCount())
	}
	if runner.GetFailedCount() != 0 {
		t.Errorf("expected failed count to be 0, got %d", runner.GetFailedCount())
	}
}

func TestRunner_Counters_RaceCondition(t *testing.T) {
	runner := NewRunner()
	numTasks := 500

	// Add tasks with varying success/failure
	for i := 0; i < numTasks; i++ {
		task := NewTask(fmt.Sprintf("%d", i), func(ctx context.Context) error {
			time.Sleep(time.Duration(i%5) * time.Millisecond)
			if i%10 == 0 {
				return errors.New("simulated error")
			}
			return nil
		})
		runner.AddTask(task)
	}

	// Monitor counters concurrently
	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	// Reader goroutines for counters
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stopChan:
					return
				default:
					active := runner.GetActiveCount()
					completed := runner.GetCompletedCount()
					failed := runner.GetFailedCount()
					
					// Sanity check: active count should never be negative
					if active < 0 {
						t.Errorf("active count is negative: %d", active)
					}
					
					// Total should not exceed number of tasks
					if completed+failed > int64(numTasks) {
						t.Errorf("total completed+failed (%d) exceeds numTasks (%d)", completed+failed, numTasks)
					}
				}
			}
		}()
	}

	// Execute tasks
	runner.Run(context.Background())
	close(stopChan)
	wg.Wait()

	// Final verification
	expectedFailed := int64(numTasks / 10) // Every 10th task fails
	if runner.GetFailedCount() != expectedFailed {
		t.Errorf("expected failed count to be %d, got %d", expectedFailed, runner.GetFailedCount())
	}
	
	expectedCompleted := int64(numTasks) - expectedFailed
	if runner.GetCompletedCount() != expectedCompleted {
		t.Errorf("expected completed count to be %d, got %d", expectedCompleted, runner.GetCompletedCount())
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

func TestRunner_Extreme_Concurrency(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping extreme concurrency test in short mode")
	}

	runner := NewRunner()
	numTasks := 2000
	numReaders := 50

	// Add a mix of fast and slow tasks
	for i := 0; i < numTasks; i++ {
		task := NewTask(fmt.Sprintf("task-%d", i), func(ctx context.Context) error {
			// Mix of execution times
			sleepTime := time.Duration(i%20) * time.Microsecond
			time.Sleep(sleepTime)
			
			// Some tasks fail randomly
			if i%13 == 0 {
				return fmt.Errorf("task %d failed", i)
			}
			return nil
		})
		runner.AddTask(task)
	}

	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	// Start many concurrent readers
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for {
				select {
				case <-stopChan:
					return
				default:
					// Continuously read from all tasks and runner
					tasks := runner.GetTasks()
					for _, task := range tasks {
						_ = task.GetState()
						_ = task.GetHistory()
						_ = task.GetErr()
						_, _ = task.GetMetadata("test")
						_ = task.GetStartedAt()
						_ = task.GetFinishedAt()
					}
					
					// Read runner stats
					_ = runner.GetActiveCount()
					_ = runner.GetCompletedCount()
					_ = runner.GetFailedCount()
				}
			}
		}(i)
	}

	// Start concurrent metadata writers
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(writerID int) {
			defer wg.Done()
			for {
				select {
				case <-stopChan:
					return
				default:
					tasks := runner.GetTasks()
					for _, task := range tasks {
						task.SetMetadata(fmt.Sprintf("writer-%d", writerID), time.Now())
					}
					time.Sleep(100 * time.Microsecond)
				}
			}
		}(i)
	}

	// Execute all tasks
	start := time.Now()
	runner.Run(context.Background())
	duration := time.Since(start)

	// Stop all readers/writers
	close(stopChan)
	wg.Wait()

	// Verify results
	expectedFailed := numTasks / 13 // Every 13th task should fail
	actualFailed := runner.GetFailedCount()
	actualCompleted := runner.GetCompletedCount()

	if actualFailed < int64(expectedFailed-1) || actualFailed > int64(expectedFailed+1) {
		t.Errorf("expected approximately %d failed tasks, got %d", expectedFailed, actualFailed)
	}

	if actualCompleted+actualFailed != int64(numTasks) {
		t.Errorf("completed (%d) + failed (%d) != total tasks (%d)", actualCompleted, actualFailed, numTasks)
	}

	if runner.GetActiveCount() != 0 {
		t.Errorf("expected 0 active tasks after completion, got %d", runner.GetActiveCount())
	}

	t.Logf("Executed %d tasks in %v with %d concurrent readers and 10 writers", numTasks, duration, numReaders)
}

func TestRunner_RunWithTimeout(t *testing.T) {
	runner := NewRunner()

	// Add a task that takes longer than the timeout
	longTask := NewTask("long", func(ctx context.Context) error {
		select {
		case <-time.After(100 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	runner.AddTask(longTask)

	// Run with a shorter timeout
	err := runner.RunWithTimeout(context.Background(), 50*time.Millisecond)

	// Should timeout
	if err != context.DeadlineExceeded {
		t.Errorf("expected context.DeadlineExceeded, got %v", err)
	}

	// Task should be marked as failed
	if state := longTask.GetState(); state != StateFailed {
		t.Errorf("expected task to be Failed due to timeout, got %s", state)
	}

	if taskErr := longTask.GetErr(); taskErr != context.DeadlineExceeded {
		t.Errorf("expected task error to be context.DeadlineExceeded, got %v", taskErr)
	}
}
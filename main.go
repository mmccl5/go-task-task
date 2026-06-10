package main

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"go-task-task/workspace/task"
)

func main() {
	fmt.Println("Race Condition Fix Demo - Concurrent Task Execution")
	fmt.Println(strings.Repeat("=", 60))

	demonstrateConcurrentExecution()
	demonstrateTimeoutHandling()
	demonstrateConcurrentStateAccess()
}

func demonstrateConcurrentExecution() {
	fmt.Println("\n1. Concurrent Task Execution Demo")
	fmt.Println(strings.Repeat("-", 40))

	runner := task.NewRunner()
	
	tasks := []*task.Task{
		task.NewTask("fast-success", func(ctx context.Context) error {
			time.Sleep(10 * time.Millisecond)
			return nil
		}),
		task.NewTask("slow-success", func(ctx context.Context) error {
			time.Sleep(50 * time.Millisecond)
			return nil
		}),
		task.NewTask("fast-failure", func(ctx context.Context) error {
			time.Sleep(5 * time.Millisecond)
			return fmt.Errorf("simulated fast failure")
		}),
		task.NewTask("context-aware", func(ctx context.Context) error {
			select {
			case <-time.After(30 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	}

	for _, t := range tasks {
		runner.AddTask(t)
	}

	start := time.Now()
	runner.Run(context.Background())
	duration := time.Since(start)

	fmt.Printf("Executed %d tasks in %v\n", len(tasks), duration)
	fmt.Printf("Active: %d, Completed: %d, Failed: %d\n", 
		runner.GetActiveCount(), runner.GetCompletedCount(), runner.GetFailedCount())

	for _, t := range tasks {
		fmt.Printf("Task %s: %s (started: %v, finished: %v)\n", 
			t.ID, t.GetState(), t.GetStartedAt().Format("15:04:05.000"), t.GetFinishedAt().Format("15:04:05.000"))
	}
}

func demonstrateTimeoutHandling() {
	fmt.Println("\n2. Timeout Handling Demo")
	fmt.Println(strings.Repeat("-", 40))

	runner := task.NewRunner()
	
	longTask := task.NewTask("long-running", func(ctx context.Context) error {
		select {
		case <-time.After(200 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	runner.AddTask(longTask)

	fmt.Println("Running task with 100ms timeout...")
	err := runner.RunWithTimeout(context.Background(), 100*time.Millisecond)
	
	if err == context.DeadlineExceeded {
		fmt.Println("Task correctly timed out")
		fmt.Printf("Task state: %s, Error: %v\n", longTask.GetState(), longTask.GetErr())
	} else {
		fmt.Printf("Unexpected result: %v\n", err)
	}
}

func demonstrateConcurrentStateAccess() {
	fmt.Println("\n3. Concurrent State Access Demo")
	fmt.Println(strings.Repeat("-", 40))

	runner := task.NewRunner()
	numTasks := 100

	for i := 0; i < numTasks; i++ {
		task := task.NewTask(fmt.Sprintf("concurrent-%d", i), func(ctx context.Context) error {
			sleepTime := time.Duration(rand.Intn(20)) * time.Millisecond
			time.Sleep(sleepTime)
			return nil
		})
		runner.AddTask(task)
	}

	var wg sync.WaitGroup
	stopChan := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		readCount := 0
		for {
			select {
			case <-stopChan:
				fmt.Printf("State reader performed %d reads\n", readCount)
				return
			default:
				_ = runner.GetActiveCount()
				_ = runner.GetCompletedCount()
				_ = runner.GetFailedCount()
				tasks := runner.GetTasks()
				
				for _, task := range tasks {
					_ = task.GetState()
					_ = task.GetHistory()
				}
				readCount++
			}
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		writeCount := 0
		for {
			select {
			case <-stopChan:
				fmt.Printf("Metadata writer performed %d writes\n", writeCount)
				return
			default:
				tasks := runner.GetTasks()
				for _, task := range tasks {
					task.SetMetadata("timestamp", time.Now())
				}
				writeCount++
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	fmt.Println("Running tasks with concurrent state access...")
	start := time.Now()
	runner.Run(context.Background())
	duration := time.Since(start)

	close(stopChan)
	wg.Wait()

	fmt.Printf("Successfully executed %d tasks in %v with concurrent state access\n", numTasks, duration)
	fmt.Printf("Final stats - Active: %d, Completed: %d, Failed: %d\n", 
		runner.GetActiveCount(), runner.GetCompletedCount(), runner.GetFailedCount())
}

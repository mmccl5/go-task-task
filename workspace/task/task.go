package task

import (
	"context"
	"sync"
	"time"
)

type State string

const (
	StatePending   State = "Pending"
	StateRunning   State = "Running"
	StateCompleted State = "Completed"
	StateFailed    State = "Failed"
)

type Task struct {
	mu         sync.RWMutex
	ID         string
	state      State
	Action     func(ctx context.Context) error
	err        error
	metadata   map[string]interface{}
	history    []State
	startedAt  time.Time
	finishedAt time.Time
}

func NewTask(id string, action func(ctx context.Context) error) *Task {
	return &Task{
		ID:       id,
		state:    StatePending,
		Action:   action,
		metadata: make(map[string]interface{}),
		history:  []State{StatePending},
	}
}

func (t *Task) GetState() State {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.state
}

func (t *Task) SetState(state State) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = state
	t.history = append(t.history, state)
}

func (t *Task) GetErr() error {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.err
}

func (t *Task) SetErr(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.err = err
}

func (t *Task) GetMetadata(key string) (interface{}, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	val, ok := t.metadata[key]
	return val, ok
}

func (t *Task) SetMetadata(key string, val interface{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.metadata[key] = val
}

func (t *Task) GetHistory() []State {
	t.mu.RLock()
	defer t.mu.RUnlock()
	h := make([]State, len(t.history))
	copy(h, t.history)
	return h
}

func (t *Task) GetStartedAt() time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.startedAt
}

func (t *Task) GetFinishedAt() time.Time {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.finishedAt
}

func (t *Task) Start() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = StateRunning
	t.startedAt = time.Now()
	t.history = append(t.history, StateRunning)
}

func (t *Task) Complete() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = StateCompleted
	t.finishedAt = time.Now()
	t.history = append(t.history, StateCompleted)
}

func (t *Task) Fail(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.state = StateFailed
	t.err = err
	t.finishedAt = time.Now()
	t.history = append(t.history, StateFailed)
}
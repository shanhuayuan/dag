package dag

import (
	"context"
	"sync"
)

type Checkpointer[S any] interface {
	Save(ctx context.Context, threadId string, step Step[S]) error
	Load(ctx context.Context, threadId string) (Step[S], bool, error)
}

type MemorySaver[S any] struct {
	mu      sync.Mutex
	threads map[string]Step[S]
}

func (m *MemorySaver[S]) Save(ctx context.Context, threadId string, step Step[S]) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.threads == nil {
		m.threads = map[string]Step[S]{}
	}

	m.threads[threadId] = step
	return nil
}

func (m *MemorySaver[S]) Load(_ context.Context, threadId string) (Step[S], bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	step, ok := m.threads[threadId]
	return step, ok, nil
}

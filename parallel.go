package dag

import (
	"context"
	"fmt"
	"sync"
)

// Parallel
//   - base 为执行并行节点前的原始状态
//   - results 为并行节点执行后返回的状态集合
//   - branches 为并行节点中的所有节点
func Parallel[S any](merge func(ctx context.Context, base S, results []S) (S, error), branches ...Node[S]) Node[S] {
	return func(ctx context.Context, state S) (S, error) {
		if merge == nil {
			return state, fmt.Errorf("Parallel with nil merge")
		}
		bctx, cancel := context.WithCancel(ctx)
		defer cancel()

		results := make([]S, len(branches))
		var (
			wg    sync.WaitGroup
			once  sync.Once
			first error
		)
		for i, branch := range branches {
			wg.Add(1)
			go func() {
				defer wg.Done()
				out, err := branch(bctx, state)
				if err != nil {
					once.Do(func() {
						first = fmt.Errorf("parallel branch %d: %w", i, err)
						cancel()
					})
					return
				}
				results[i] = out
			}()
		}
		wg.Wait()
		if first != nil {
			return state, first
		}
		return merge(ctx, state, results)
	}
}

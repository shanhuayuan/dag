package dag

import (
	"context"
	"fmt"
	"sync"
)

func Sequence[S any](ctx context.Context, nodes ...Node[S]) Node[S] {
	node := func(ctx context.Context, state S) (S, error) {
		var err error

		for i, n := range nodes {
			if n == nil {
				return state, fmt.Errorf("nil node at index %d", i)
			}

			if err = ctx.Err(); err != nil {
				return state, err
			}

			state, err = n(ctx, state)
			if err != nil {
				return state, fmt.Errorf("sequence node %d: %w", i, err)
			}
		}

		return state, nil
	}

	return node
}

// Parallel
//   - base 为执行并行节点前的原始状态
//   - results 为并行节点执行后返回的状态集合
//   - nodes 为并行节点中的所有节点
func Parallel[S any](
	merge func(ctx context.Context, base S, results []S) (S, error),
	nodes ...Node[S],
) Node[S] {
	parallelNode := func(ctx context.Context, state S) (S, error) {
		if merge == nil {
			return state, fmt.Errorf("Parallel with nil merge")
		}

		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		results := make([]S, len(nodes))

		var (
			wg    sync.WaitGroup
			once  sync.Once
			first error
		)

		execute := func(i int, node Node[S]) {
			result, err := node(ctx, state)
			if err != nil {
				once.Do(func() {
					first = fmt.Errorf("parallel node %d: %w", i, err)
					cancel()
				})
				return
			}

			results[i] = result
		}

		for i, node := range nodes {
			wg.Go(func() { execute(i, node) })
		}

		wg.Wait()

		if first != nil {
			return state, first
		}

		return merge(ctx, state, results)
	}

	return parallelNode
}

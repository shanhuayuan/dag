package dag

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"slices"
)

const (
	START = "__START__"
	END   = "__END__"
)

type Node[S any] func(ctx context.Context, state S) (S, error)

type Router[S any] func(ctx context.Context, state S) (string, error)

type edge[S any] struct {
	to     string
	router Router[S]
}

type Graph[S any] struct {
	nodes map[string]Node[S]
	edges map[string]edge[S]
	errs  []error
}

func NewGraph[S any]() *Graph[S] {
	return &Graph[S]{
		nodes: map[string]Node[S]{},
		edges: map[string]edge[S]{},
		errs:  make([]error, 0),
	}
}

func (g *Graph[S]) fail(format string, args ...any) *Graph[S] {
	g.errs = append(g.errs, fmt.Errorf(format, args...))
	return g
}

func (g *Graph[S]) AddNode(name string, fn Node[S]) *Graph[S] {
	if name == "" || name == START || name == END {
		return g.fail("AddNode: reserved or empty name %q", name)
	}

	if fn == nil {
		return g.fail("AddNode: %q: nil func", name)
	}

	if _, dup := g.nodes[name]; dup {
		return g.fail("AddNode: duplicate node %q", name)
	}

	g.nodes[name] = fn
	return g
}

func (g *Graph[S]) AddEdge(from, to string) *Graph[S] {
	if _, dup := g.edges[from]; dup {
		return g.fail("edge from %q already set", from)
	}

	g.edges[from] = edge[S]{to: to}
	return g
}

func (g *Graph[S]) AddRouter(from string, router Router[S]) *Graph[S] {
	if router == nil {
		return g.fail("AddRouter %q: nil router", from)
	}

	g.edges[from] = edge[S]{router: router}
	return g
}

type CompiledGraph[S any] struct {
	nodes map[string]Node[S]
	edges map[string]edge[S]

	MaxSteps int
}

func (g *Graph[S]) Compile() (*CompiledGraph[S], error) {
	errs := slices.Clone(g.errs)
	check := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	// 检查是否存在入口
	if _, ok := g.edges[START]; !ok {
		check("no entry edge: AddEdge(Start, ...) missing")
	}

	// 检查节点是否都有后继边
	for _, name := range slices.Sorted(maps.Keys(g.nodes)) {
		if _, ok := g.edges[name]; !ok {
			check("node %q has no outgoing edge (route it to End to finish)", name)
		}
	}

	// 检查边的起点是否合法
	for _, from := range slices.Sorted(maps.Keys(g.edges)) {
		e := g.edges[from]
		if _, ok := g.nodes[from]; !ok && from != START {
			check("edge from unknown node %q", from)
		}

		if e.router == nil && e.to != END {
			if _, ok := g.nodes[e.to]; !ok {
				check("edge %q -> %q: unknown target", from, e.to)
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	cp := &CompiledGraph[S]{
		nodes:    maps.Clone(g.nodes),
		edges:    maps.Clone(g.edges),
		MaxSteps: 5,
	}

	return cp, nil
}

type Step[S any] struct {
	Node  string
	State S
}

func (g *CompiledGraph[S]) Stream(ctx context.Context, state S) iter.Seq2[Step[S], error] {
	return g.StreamFrom(ctx, Step[S]{Node: START, State: state})
}

func (g *CompiledGraph[S]) route(ctx context.Context, at string, state S) (string, error) {
	e := g.edges[at]
	if e.router == nil { // 如果不存在路由函数
		return e.to, nil
	}

	// 根据路由函数选择下一节点
	to, err := e.router(ctx, state)
	if err != nil {
		return "", fmt.Errorf("edge from %q: %w", at, err)
	}

	if _, ok := g.nodes[to]; !ok && to != END { // 如果不存在目标节点
		return "", fmt.Errorf("edge from %q: routed to unknown node %q", at, to)
	}

	return to, nil
}

func (g *CompiledGraph[S]) StreamFrom(ctx context.Context, from Step[S]) iter.Seq2[Step[S], error] {
	return func(yield func(Step[S], error) bool) {
		at, state := from.Node, from.State
		// 既不是开始节点也没登记在册
		if _, ok := g.nodes[at]; !ok && at != START {
			yield(Step[S]{Node: at, State: state}, fmt.Errorf("resume from unknown node %q", at))
			return
		}

		for steps := 0; ; steps++ {
			if err := ctx.Err(); err != nil {
				yield(Step[S]{Node: at, State: state}, err)
				return
			}

			next, err := g.route(ctx, at, state)
			if err != nil {
				yield(Step[S]{Node: at, State: state}, err)
				return
			}

			if next == END {
				return
			}

			if steps >= g.MaxSteps {
				yield(Step[S]{Node: at, State: state}, fmt.Errorf("aaa", err))
				return
			}

			out, err := g.nodes[next](ctx, state)

			if intr := (*Interrupt)(nil); errors.As(err, &intr) {
				yield(Step[S]{Node: next, State: out}, &Interrupt{Payload: intr.Payload, Node: next})
				return
			}

			if err != nil {
				yield(Step[S]{Node: at, State: state}, fmt.Errorf("node %q: %w", next, err))
				return
			}

			state = out
			if !yield(Step[S]{Node: next, State: state}, nil) {
				return
			}

			at = next
		}
	}
}

func (g *CompiledGraph[S]) InvokeFrom(ctx context.Context, from Step[S]) (S, error) {
	final := from.State
	for step, err := range g.StreamFrom(ctx, from) {
		final = step.State
		if err != nil {
			return final, err
		}
	}
	return final, nil
}

func (g *CompiledGraph[S]) Invoke(ctx context.Context, state S) (S, error) {
	return g.InvokeFrom(ctx, Step[S]{Node: START, State: state})
}

func (g *CompiledGraph[S]) StreamThread(ctx context.Context, saver Checkpointer[S], threadId string, initial S) iter.Seq2[Step[S], error] {
	return func(yield func(Step[S], error) bool) {
		from := Step[S]{Node: START, State: initial}
		cp, ok, err := saver.Load(ctx, threadId)

		if err != nil {
			yield(from, fmt.Errorf("load thread %q: %w", threadId, err))
			return
		}

		if ok {
			from = cp
		}

		for step, err := range g.StreamFrom(ctx, from) {
			if err != nil && !errors.As(err, new(*Interrupt)) {
				yield(step, err)
				return
			}

			if err := saver.Save(ctx, threadId, step); err != nil {
				yield(step, fmt.Errorf("save thread %q: %w", threadId, err))
				return
			}

			if !yield(step, err) {
				return
			}
		}
	}
}

func (g *CompiledGraph[S]) InvokeThread(ctx context.Context, saver Checkpointer[S], threadId string, initial S) (S, error) {
	final := initial

	if cp, ok, err := saver.Load(ctx, threadId); err != nil && ok {
		final = cp.State
	}

	for step, err := range g.StreamThread(ctx, saver, threadId, initial) {
		final = step.State
		if err != nil {
			return final, err
		}
	}

	return final, nil
}

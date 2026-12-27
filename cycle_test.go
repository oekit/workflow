package workflow

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// assertSelfAddRejected 在 goroutine 中执行一次装配调用并断言 2s 内
// loud panic 且消息含 flow contains itself（#262：修复前永久挂死）。
func assertSelfAddRejected(t *testing.T, name string, add func()) {
	t.Helper()
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		add()
	}()
	select {
	case r := <-done:
		if r == nil {
			t.Fatalf("%s: expected panic (flow contains itself), got normal return", name)
		}
		msg := fmt.Sprint(r)
		if !strings.Contains(msg, "flow contains itself") {
			t.Fatalf("%s: panic = %q, want mentioning flow contains itself", name, msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("%s: 2s 未返回（死锁，#262）", name)
	}
}

// TestFlow_AddSelfPanics 回归钉（#262）：把流程加进自身必须在装配期
// loud failure（panic）且不污染成员表——修复前 flowBase.add 已持本流程
// mu，又经 setHookManagerByRunnable 对同一把不可重入 sync.Mutex 再加锁，
// 调用 goroutine 永久静默挂死，无 panic 无报错。
func TestFlow_AddSelfPanics(t *testing.T) {
	t.Run("pipe", func(t *testing.T) {
		p := NewPipe()
		assertSelfAddRejected(t, "PipeFlow.Add(自身)", func() { p.Add(p) })
		if got := len(p.runnables); got != 0 {
			t.Fatalf("rejected self Add must not mutate tasks, got %d", got)
		}
		// 拒绝后仍可继续装配与传播 HookManager，不残留锁副作用
		p.SetHookManager(NewHookManager())
		if err := p.Run(context.Background()); err != nil {
			t.Fatalf("Run after rejected self Add: %v", err)
		}
	})
	t.Run("parallel", func(t *testing.T) {
		p := NewParallel(2)
		assertSelfAddRejected(t, "ParallelFlow.Add(自身)", func() { p.Add(p) })
		if got := len(p.runnables); got != 0 {
			t.Fatalf("rejected self Add must not mutate tasks, got %d", got)
		}
		p.SetHookManager(NewHookManager())
		if err := p.Run(context.Background()); err != nil {
			t.Fatalf("Run after rejected self Add: %v", err)
		}
	})
	t.Run("async", func(t *testing.T) {
		a := NewAsync(2)
		assertSelfAddRejected(t, "AsyncFlow.Add(自身)", func() { a.Add(a) })
		if got := len(a.runnables); got != 0 {
			t.Fatalf("rejected self Add must not mutate tasks, got %d", got)
		}
		a.SetHookManager(NewHookManager())
		if err := a.Run(context.Background()); err != nil {
			t.Fatalf("Run after rejected self Add: %v", err)
		}
	})
}

// TestFlow_AddIndirectCyclePanics 回归钉（#262）：a.Add(b) 后再 c.Add(a)
// （任意深度的环）同样在装配期 panic——仅比较直接接收者身份抓不住间接环；
// 拒绝时不得把 a 写入 c 的成员表，后续 SetHookManager 传播不得挂死。
func TestFlow_AddIndirectCyclePanics(t *testing.T) {
	a := NewPipe()
	b := NewPipe()
	c := NewPipe()
	a.Add(b)
	b.Add(c)

	assertSelfAddRejected(t, "C.Add(祖先 a)", func() { c.Add(a) })
	if got := len(c.runnables); got != 0 {
		t.Fatalf("rejected cycle Add must not mutate tasks, got %d", got)
	}

	// 环被拒绝后图仍为 DAG：hook 传播正常收尾且到达全部节点
	hm := NewHookManager()
	hm.Add(&mockHook{})
	a.SetHookManager(hm)
	for name, flow := range map[string]Flow{"a": a, "b": b, "c": c} {
		if got := flow.Hooks(); got != hm {
			t.Errorf("%s HookManager not propagated: got %p, want %p", name, got, hm)
		}
	}
}

// TestSwitchFlow_CaseSelfRejected 回归钉（#262）：Case(key, 自身) 走与
// Case(key, nil) 相同的装配期 error 形态（#243 约定），不入分支表，
// 分支表保持原状且后续合法装配照常可用。
func TestSwitchFlow_CaseSelfRejected(t *testing.T) {
	sw := mustSwitch(t, func(context.Context) string { return "self" })

	got, err := sw.Case("self", sw)
	if err == nil {
		t.Fatal("Case(key, self) must fail at assembly (#262)")
	}
	if !strings.Contains(err.Error(), "flow contains itself") {
		t.Fatalf("error = %q, want mentioning flow contains itself", err)
	}
	if got != sw {
		t.Fatal("Case error must return the unmodified flow for continued assembly")
	}
	if _, exists := sw.runnables["self"]; exists {
		t.Fatal("rejected self Case must not pollute branch table")
	}
	if runErr := sw.Run(context.Background()); runErr == nil {
		t.Fatal("expected no-such-branch error after rejected self Case")
	}
	sw, err = sw.Case("self", &okTask{})
	if err != nil {
		t.Fatalf("Case after rejected self: %v", err)
	}
	if err := sw.Run(context.Background()); err != nil {
		t.Fatalf("Run after valid Case: %v", err)
	}
}

// TestSwitchFlow_CaseIndirectCycleRejected 回归钉（#262）：候选分支经
// 内置 Flow 成员关系间接可达本 SwitchFlow 时同样拒绝（不只直接身份）。
func TestSwitchFlow_CaseIndirectCycleRejected(t *testing.T) {
	sw := mustSwitch(t, func(context.Context) string { return "q" })
	q := NewPipe()
	q.Add(sw) // q -> sw

	_, err := sw.Case("q", q) // sw -> q 会成环
	if err == nil {
		t.Fatal("Case creating an indirect cycle must fail at assembly (#262)")
	}
	if !strings.Contains(err.Error(), "flow contains itself") {
		t.Fatalf("error = %q, want mentioning flow contains itself", err)
	}
	if _, exists := sw.runnables["q"]; exists {
		t.Fatal("rejected cycle Case must not pollute branch table")
	}
}

// TestFlow_AddCrossTypeCyclePanics：跨类型（pipe/switch）成环同样拒绝。
func TestFlow_AddCrossTypeCyclePanics(t *testing.T) {
	p := NewPipe()
	sw := mustSwitch(t, func(context.Context) string { return "p" })
	mustCase(t, sw, "p", p)

	assertSelfAddRejected(t, "Pipe.Add(包含自身的 Switch)", func() { p.Add(sw) })
	if got := len(p.runnables); got != 0 {
		t.Fatalf("rejected cross-type cycle must not mutate tasks, got %d", got)
	}
}

// TestFlow_ConcurrentCrossAddNoDeadlock 回归钉（#262）：a.Add(b) 与 b.Add(a)
// 并发执行时锁序反转不得互锁；环检测+成员写入原子化后恰有一方成功、
// 另一方 loud panic，图保持无环且后续 SetHookManager 正常返回。
func TestFlow_ConcurrentCrossAddNoDeadlock(t *testing.T) {
	for i := 0; i < 20; i++ {
		a := NewPipe()
		b := NewPipe()

		start := make(chan struct{})
		panics := make(chan string, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					panics <- fmt.Sprint(r)
				}
			}()
			<-start
			a.Add(b)
		}()
		go func() {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					panics <- fmt.Sprint(r)
				}
			}()
			<-start
			b.Add(a)
		}()
		close(start)

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(panics)
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("iteration %d: concurrent cross Add hung (deadlock, #262)", i)
		}

		var msgs []string
		for msg := range panics {
			msgs = append(msgs, msg)
		}
		if len(msgs) != 1 {
			t.Fatalf("iteration %d: want exactly 1 rejected cross Add, got %d (%v)", i, len(msgs), msgs)
		}
		if !strings.Contains(msgs[0], "flow contains itself") {
			t.Fatalf("iteration %d: panic = %q, want mentioning flow contains itself", i, msgs[0])
		}
		if total := len(a.runnables) + len(b.runnables); total != 1 {
			t.Fatalf("iteration %d: want exactly one committed edge, got %d", i, total)
		}
		// 竞争结束后 hook 传播不得挂死或漏达
		hm := NewHookManager()
		a.SetHookManager(hm)
		b.SetHookManager(hm)
		if a.Hooks() != hm || b.Hooks() != hm {
			t.Fatalf("iteration %d: HookManager propagation incomplete after concurrent Add", i)
		}
	}
}

// TestFlow_SharedChildDAGAllowed 钉住共享子流程（DAG）不是环：同一子流程
// 可被多个父流程包含，且共享节点上的 hook 传播必须正常终止（visited 去重）。
func TestFlow_SharedChildDAGAllowed(t *testing.T) {
	shared := NewPipe()
	shared.Add(&okTask{})
	a := NewPipe()
	a.Add(shared)
	b := NewPipe()
	b.Add(shared)

	b.Add(a) // b -> a -> shared 与 b -> shared，无环

	hm := NewHookManager()
	hm.Add(&mockHook{})
	b.SetHookManager(hm)

	for name, flow := range map[string]Flow{"shared": shared, "a": a, "b": b} {
		if got := flow.Hooks(); got != hm {
			t.Errorf("%s HookManager not propagated: got %p, want %p", name, got, hm)
		}
	}
}

// sliceFlow 是以值接收者实现 Flow（与 flowChildren）的切片类型——#262 的
// sameRunnable 注释点名的「不可比较动态类型」。接口值不可作 map 键。
type sliceFlow []Runnable

func (s sliceFlow) Run(ctx context.Context) error {
	for _, r := range s {
		if err := r.Run(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s sliceFlow) Hooks() *HookManager         { return nil }
func (s sliceFlow) SetHookManager(*HookManager) {}
func (s sliceFlow) childRunnables() []Runnable  { return s }

// TestFlow_AddNestedSliceFlowNoPanic 回归钉：把嵌套的切片型 Flow 加入 Pipe
// 不得 panic。旧实现 flowReaches 用 map[Runnable]struct{} 做 visited 去重，
// 遇到不可比较动态类型直接 panic「hash of unhashable type」——而同文件的
// sameRunnable 正是为这类类型做了反射规避，环检测的去重却把它绕了回来；
// 只要外层流程的成员里有内层切片型 Flow（无需成环）就崩。
func TestFlow_AddNestedSliceFlowNoPanic(t *testing.T) {
	inner := sliceFlow{&okTask{}}
	outer := sliceFlow{inner}
	p := NewPipe()

	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("Add(nested sliceFlow) panicked: %v", r)
			}
		}()
		p.Add(outer)
	}()

	if got := len(p.runnables); got != 1 {
		t.Fatalf("Add(nested sliceFlow) member count = %d, want 1", got)
	}
	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("Run after Add(nested sliceFlow): %v", err)
	}
}

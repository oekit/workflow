package workflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// startedGateTask 首次执行时关闭 started 通知「Run 已持有快照并开始执行」，
// 随后阻塞在 gate 上直至放行或 ctx 取消；每次执行计数。
// #46 用例专用：把并发 Add/Case/SetHookManager 精确钉在
// 「快照已取、Run 未结束」的窗口内（不靠 sleep 凑重叠）。
type startedGateTask struct {
	startedOnce sync.Once
	started     chan struct{}
	gate        chan struct{}
	runs        atomic.Int32
}

func newStartedGateTask() *startedGateTask {
	return &startedGateTask{
		started: make(chan struct{}),
		gate:    make(chan struct{}),
	}
}

func (t *startedGateTask) Run(ctx context.Context) error {
	t.runs.Add(1)
	t.startedOnce.Do(func() { close(t.started) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.gate:
		return nil
	}
}

// TestPipeFlow_ConcurrentAddDuringRun 回归测试（#46）：Run 期间并发 Add 与
// SetHookManager 不再是数据竞争（修复前 Add 的 append 与 Run 遍历同一
// slice，-race 直接告警）。语义：Run 以启动瞬间快照执行，期间新增的步骤
// 与替换的 HookManager 不影响本次执行、下次 Run 生效。
func TestPipeFlow_ConcurrentAddDuringRun(t *testing.T) {
	// hm1 在 Run 前挂上；Run 期间被替换——本次执行必须仍用快照 hm1
	hm1 := NewHookManager()
	hook1 := &mockHook{}
	hm1.Add(hook1)

	gateTask := newStartedGateTask()
	added := &atomic.Int32{}
	pipe := NewPipe()
	pipe.SetHookManager(hm1)
	pipe.Add(gateTask)

	runDone := make(chan error, 1)
	go func() { runDone <- pipe.Run(context.Background()) }()
	<-gateTask.started // 快照已取（首步已在执行）且本次 Run 未结束

	// Run 执行期间并发 Add + 替换 HookManager
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			pipe.Add(&mockRunnable{name: fmt.Sprintf("added-%d", i), counter: added})
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		pipe.SetHookManager(NewHookManager())
	}()
	wg.Wait()
	close(gateTask.gate)

	if err := <-runDone; err != nil {
		t.Fatalf("Run: %v", err)
	}
	// 快照语义：本次 Run 只执行快照内的任务
	if got := gateTask.runs.Load(); got != 1 {
		t.Errorf("first Run should execute only the snapshot task, got %d runs", got)
	}
	// 本次执行使用快照 hm1：hook 对首步前后各触发一次
	if got := hook1.beforeCount.Load(); got != 1 {
		t.Errorf("in-flight run must use snapshot hook manager, hook1 before=%d (want 1)", got)
	}
	if got := hook1.afterCount.Load(); got != 1 {
		t.Errorf("in-flight run must use snapshot hook manager, hook1 after=%d (want 1)", got)
	}

	// 下次 Run 生效：拾取并发新增的 8 个任务，且被替换的（空）manager 接管
	if err := pipe.Run(context.Background()); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if got := gateTask.runs.Load(); got != 2 {
		t.Errorf("second Run should re-execute gate task, got %d runs", got)
	}
	if got := added.Load(); got != 8 {
		t.Errorf("second Run should pick up 8 concurrently added steps, got %d", got)
	}
	if got := hook1.beforeCount.Load(); got != 1 {
		t.Errorf("second Run must use replaced hook manager, hook1 before=%d (want 1)", got)
	}
}

// TestParallelFlow_ConcurrentAddDuringRun 回归测试（#46）：Run 期间并发
// Add 无数据竞争，且本次 Run 只执行快照内任务，下次 Run 拾取新增任务。
func TestParallelFlow_ConcurrentAddDuringRun(t *testing.T) {
	gateTask := newStartedGateTask()
	counter := &atomic.Int32{}
	p := NewParallel(2)
	p.Add(gateTask, &mockRunnable{name: "quick", counter: counter})

	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(context.Background()) }()
	<-gateTask.started

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.Add(&mockRunnable{name: "added", counter: counter})
		}()
	}
	wg.Wait()
	close(gateTask.gate)

	if err := <-runDone; err != nil {
		t.Fatalf("Run: %v", err)
	}
	// quick 计 1 次（gateTask 用自身 runs 计数）；并发 Add 的任务不在本次快照内
	if got := counter.Load(); got != 1 {
		t.Errorf("first Run should execute only snapshot tasks (quick=1), got %d", got)
	}
	if got := gateTask.runs.Load(); got != 1 {
		t.Errorf("first Run should execute gate task once, got %d runs", got)
	}

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	// 第二次快照 = 2 个初始 + 8 个新增：quick 再计 1 + 新增 8 → 总计 1+1+8 = 10
	if got := counter.Load(); got != 10 {
		t.Errorf("second Run should pick up added tasks, got %d total executions (want 10)", got)
	}
	if got := gateTask.runs.Load(); got != 2 {
		t.Errorf("gate task should run twice, got %d runs", got)
	}
}

// TestAsyncFlow_ConcurrentAddDuringRunAsync 回归测试（#46）：RunAsync 期间
// 并发 Add 无数据竞争；快照语义一致，二次执行（走 RunAsyncWithResults，
// 顺带覆盖其快照路径）拾取新增任务。
func TestAsyncFlow_ConcurrentAddDuringRunAsync(t *testing.T) {
	gateTask := newStartedGateTask()
	counter := &atomic.Int32{}
	a := NewAsync(2)
	a.Add(gateTask, &mockRunnable{name: "quick", counter: counter})

	future := a.RunAsync(context.Background())
	<-gateTask.started

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.Add(&mockRunnable{name: "added", counter: counter})
		}()
	}
	wg.Wait()
	close(gateTask.gate)

	if err := future.Wait(context.Background()); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	// quick 计 1 次（gateTask 用自身 runs 计数）；并发 Add 的任务不在本次快照内
	if got := counter.Load(); got != 1 {
		t.Errorf("RunAsync should execute only snapshot tasks (quick=1), got %d", got)
	}
	if got := gateTask.runs.Load(); got != 1 {
		t.Errorf("RunAsync should execute gate task once, got %d runs", got)
	}

	nResults := 0
	for r := range a.RunAsyncWithResults(context.Background()) {
		nResults++
		if r.Error != nil {
			t.Errorf("task %d: unexpected error %v", r.Index, r.Error)
		}
	}
	// 第二次快照 = 2 个初始 + 8 个新增 = 10 条结果；quick 再计 1 + 新增 8 → 总计 10
	if nResults != 10 {
		t.Errorf("second execution should produce 10 results, got %d", nResults)
	}
	if got := counter.Load(); got != 10 {
		t.Errorf("total executions want 10, got %d", got)
	}
}

// TestNestedFlow_SetHookManagerDuringRun_NoPenetration 是 #83 的回归钉：
// #46 的快照契约「与 Run 并发调用是安全的：本次 Run 继续使用快照中的旧
// manager」必须对嵌套层同样成立。修复前 SetHookManager 立即向子流程递归
// 传播（写穿子流程自己的 manager 字段），而子流程稍后启动的执行读的是
// 自己字段的快照——同一 Run 混用两套 hook（外层 hm1、子层 hm2），
// 审计/追踪覆盖撕裂（无数据竞争，-race 抓不到，纯语义违约）。
func TestNestedFlow_SetHookManagerDuringRun_NoPenetration(t *testing.T) {
	newCounting := func() (*HookManager, *mockHook) {
		hm := NewHookManager()
		h := &mockHook{}
		hm.Add(h)
		return hm, h
	}

	subtests := []struct {
		name string
		// child 构造子流程，返回子流程与其内部步骤数
		// （hook 在每层容器/步骤各触发一次）。
		child func() (Runnable, int32)
	}{
		{"pipe", func() (Runnable, int32) {
			c := NewPipe()
			c.Add(&mockRunnable{name: "stepA"}, &mockRunnable{name: "stepB"})
			return c, 2
		}},
		{"async", func() (Runnable, int32) {
			c := NewAsync(2)
			c.Add(&mockRunnable{name: "taskA"}, &mockRunnable{name: "taskB"})
			return c, 2
		}},
		{"switch", func() (Runnable, int32) {
			c := mustSwitch(t, func(ctx context.Context) string { return "go" })
			return mustCase(t, c, "go", &mockRunnable{name: "branch"}), 1
		}},
	}
	for _, tc := range subtests {
		t.Run(tc.name, func(t *testing.T) {
			hm1, h1 := newCounting()
			hm2, h2 := newCounting()

			gateTask := newStartedGateTask()
			child, childSteps := tc.child()

			pipe := NewPipe()
			pipe.SetHookManager(hm1)
			pipe.Add(gateTask, child)

			runDone := make(chan error, 1)
			go func() { runDone <- pipe.Run(context.Background()) }()
			<-gateTask.started // 父 Run 已快照 hm1 且执行中

			pipe.SetHookManager(hm2) // 穿透企图：递归写穿子流程字段
			close(gateTask.gate)

			if err := <-runDone; err != nil {
				t.Fatalf("Run: %v", err)
			}
			// 契约预期：本次 Run 全程 hm1（父层 gate+子容器 2 次 + 子层
			// childSteps 次），hm2 本次 Run 一次都不触发
			want := 2 + childSteps
			if got := h1.beforeCount.Load(); got != want {
				t.Errorf("hm1 before=%d (want %d：本次 Run 全程用快照 manager，#83)", got, want)
			}
			if got := h1.afterCount.Load(); got != want {
				t.Errorf("hm1 after=%d (want %d)", got, want)
			}
			if got := h2.beforeCount.Load(); got != 0 {
				t.Errorf("hm2 before=%d (want 0：Run 期间替换的 manager 不得穿透嵌套快照，#83)", got)
			}
			if got := h2.afterCount.Load(); got != 0 {
				t.Errorf("hm2 after=%d (want 0)", got)
			}
		})
	}
}

// TestSwitchFlow_ConcurrentCaseDuringRun 回归测试（#46）：Run 期间并发 Case
// 不再是数据竞争（修复前并发写 map 与 Run 读直接构成竞争，Go runtime 对
// 并发写 map 会 fatal）。本次 Run 执行选中的快照分支，下次 Run 拾取新分支。
func TestSwitchFlow_ConcurrentCaseDuringRun(t *testing.T) {
	key := "main"
	gateTask := newStartedGateTask()
	extraRan := &atomic.Int32{}
	sw := mustSwitch(t, func(ctx context.Context) string { return key })
	sw, _ = sw.Case("main", gateTask)

	runDone := make(chan error, 1)
	go func() { runDone <- sw.Run(context.Background()) }()
	<-gateTask.started

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			sw.Case(fmt.Sprintf("extra-%d", i), &mockRunnable{name: "extra", counter: extraRan})
		}()
	}
	wg.Wait()
	close(gateTask.gate)

	if err := <-runDone; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := gateTask.runs.Load(); got != 1 {
		t.Errorf("first Run should execute the snapshot branch, got %d runs", got)
	}
	if got := extraRan.Load(); got != 0 {
		t.Errorf("branches added during Run must not execute in that run, got %d", got)
	}

	// 下次 Run 拾取新增分支（key 变更与读取均在测试 goroutine 内先后发生）
	key = "extra-0"
	if err := sw.Run(context.Background()); err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if got := extraRan.Load(); got != 1 {
		t.Errorf("second Run should pick up the branch added during first run, got %d", got)
	}
}

// ---- #243：无界档首跑 WARN / 取消收尾宽限 option / Case 拒 nil ----

// blindTask 启动后忽略 ctx、阻塞到放行：不合作任务（不响应取消的阻塞），
// 用于验证取消收尾宽限窗口的行为。
type blindTask struct {
	started chan struct{}
	release chan struct{}
}

func newBlindTask() *blindTask {
	return &blindTask{started: make(chan struct{}), release: make(chan struct{})}
}

func (b *blindTask) Run(ctx context.Context) error {
	close(b.started)
	<-b.release // 无视 ctx：唯一出口是放行
	return nil
}

// TestUnboundedConcurrency_FirstRunWarnsOnce 钉住 #243 P2：显式无界哨兵
// UnboundedConcurrency 在每个流程实例的首次执行时 WARN 一次（原子去重）；
// 显式上限不告警。无界执行语义本身不变（缺省行为不回退）。
func TestUnboundedConcurrency_FirstRunWarnsOnce(t *testing.T) {
	if UnboundedConcurrency == 0 {
		t.Fatal("UnboundedConcurrency must be a non-zero sentinel")
	}
	a := NewAsync(UnboundedConcurrency)
	a.Add(&okTask{})
	if err := a.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !a.unbounded.warned.Load() {
		t.Fatal("unbounded concurrency must WARN on first run (#243)")
	}

	// RunAsync / RunAsyncWithResults 两入口同面
	a2 := NewAsync(UnboundedConcurrency)
	a2.Add(&okTask{})
	if err := a2.RunAsync(context.Background()).Wait(context.Background()); err != nil {
		t.Fatalf("RunAsync: %v", err)
	}
	if !a2.unbounded.warned.Load() {
		t.Fatal("RunAsync must WARN for unbounded concurrency")
	}
	a3 := NewAsync(UnboundedConcurrency)
	a3.Add(&okTask{})
	for range a3.RunAsyncWithResults(context.Background()) {
	}
	if !a3.unbounded.warned.Load() {
		t.Fatal("RunAsyncWithResults must WARN for unbounded concurrency")
	}

	p := NewParallel(UnboundedConcurrency)
	p.Add(&okTask{})
	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !p.unbounded.warned.Load() {
		t.Fatal("ParallelFlow unbounded concurrency must WARN on first run")
	}

	// 显式上限：不告警
	bounded := NewAsync(2)
	bounded.Add(&okTask{})
	if err := bounded.Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if bounded.unbounded.warned.Load() {
		t.Fatal("explicit limit must not WARN")
	}
}

// TestNewFlow_InvalidMaxProcsPanics 钉住零值 0 / 非法负值构造期 fail-fast：
// 0 不再隐式表示无界，仅显式哨兵 UnboundedConcurrency 合法。
func TestNewFlow_InvalidMaxProcsPanics(t *testing.T) {
	cases := []struct {
		name string
		fn   func()
	}{
		{"NewAsync(0)", func() { NewAsync(0) }},
		{"NewAsync(-2)", func() { NewAsync(-2) }},
		{"NewParallel(0)", func() { NewParallel(0) }},
		{"NewParallel(-2)", func() { NewParallel(-2) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("%s must panic", tc.name)
				}
				if msg, ok := r.(string); !ok || !strings.Contains(msg, "maxProcs") {
					t.Fatalf("%s panic = %v, want message mentioning maxProcs", tc.name, r)
				}
			}()
			tc.fn()
		})
	}
	// 显式哨兵与正数合法（不 panic）
	_ = NewAsync(UnboundedConcurrency)
	_ = NewParallel(UnboundedConcurrency)
	_ = NewAsync(1)
	_ = NewParallel(1)
}

// TestFlow_AddNilRunnablePanics 钉住 flowBase.add 对 nil Runnable 的构造期
// fail-fast panic（此前 nil 延迟到 Run 时在 safeRun 内 panic），且不污染
// 既有任务表。
func TestFlow_AddNilRunnablePanics(t *testing.T) {
	t.Run("pipe", func(t *testing.T) {
		p := NewPipe()
		p.Add(&okTask{})
		expectPanicContains(t, "nil Runnable", func() { p.Add(&okTask{}, nil) })
		if got := len(p.runnables); got != 1 {
			t.Fatalf("rejected Add must not mutate tasks, got %d", got)
		}
	})
	t.Run("parallel", func(t *testing.T) {
		p := NewParallel(2)
		expectPanicContains(t, "nil Runnable", func() { p.Add(nil) })
		if got := len(p.runnables); got != 0 {
			t.Fatalf("rejected Add must not mutate tasks, got %d", got)
		}
	})
	t.Run("async", func(t *testing.T) {
		a := NewAsync(2)
		expectPanicContains(t, "nil Runnable", func() { a.Add(&okTask{}, nil) })
		if got := len(a.runnables); got != 0 {
			t.Fatalf("rejected Add must not mutate tasks, got %d", got)
		}
	})
}

// TestSwitchFlow_SnapshotAtRunStart 钉住 Run 启动即快照分支表：switchFunc
// 阻塞选择期间的新增/覆盖分支不得影响本次 Run（此前 switchFunc 返回后读
// 实时 map，与快照文档矛盾）。
func TestSwitchFlow_SnapshotAtRunStart(t *testing.T) {
	t.Run("override selected key during selection", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		originalRan := &atomic.Int32{}
		overrideRan := &atomic.Int32{}
		sw := mustSwitch(t, func(context.Context) string {
			once.Do(func() { close(entered) })
			<-release
			return "main"
		})
		mustCase(t, sw, "main", &mockRunnable{name: "original", counter: originalRan})

		runDone := make(chan error, 1)
		go func() { runDone <- sw.Run(context.Background()) }()
		<-entered // 快照已取、正在 switchFunc 内
		mustCase(t, sw, "main", &mockRunnable{name: "override", counter: overrideRan})
		close(release)

		if err := <-runDone; err != nil {
			t.Fatalf("Run: %v", err)
		}
		if got := originalRan.Load(); got != 1 {
			t.Errorf("in-flight Run must use snapshotted branch, original ran %d times", got)
		}
		if got := overrideRan.Load(); got != 0 {
			t.Errorf("branch overridden during selection must not run in-flight, ran %d times", got)
		}

		// 下次 Run 生效（release 已关闭，switchFunc 立即返回）
		if err := sw.Run(context.Background()); err != nil {
			t.Fatalf("second Run: %v", err)
		}
		if got := overrideRan.Load(); got != 1 {
			t.Errorf("second Run must use overridden branch, ran %d times", got)
		}
	})

	t.Run("new branch added during selection", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		lateRan := &atomic.Int32{}
		sw := mustSwitch(t, func(context.Context) string {
			once.Do(func() { close(entered) })
			<-release
			return "late"
		})

		runDone := make(chan error, 1)
		go func() { runDone <- sw.Run(context.Background()) }()
		<-entered
		mustCase(t, sw, "late", &mockRunnable{name: "late", counter: lateRan})
		close(release)

		if err := <-runDone; err == nil {
			t.Fatal("in-flight Run must not see branch added during selection")
		}
		if got := lateRan.Load(); got != 0 {
			t.Errorf("late branch must not run in-flight, ran %d times", got)
		}

		// 下次 Run 生效
		if err := sw.Run(context.Background()); err != nil {
			t.Fatalf("second Run: %v", err)
		}
		if got := lateRan.Load(); got != 1 {
			t.Errorf("second Run must pick up late branch, ran %d times", got)
		}
	})
}

// TestSwitchFlow_ZeroValueCasePanicsClearly 钉住零值 SwitchFlow.Case 不得
// 写入 nil map 抛运行时裸 panic，而是明确提示使用 NewSwitch。
func TestSwitchFlow_ZeroValueCasePanicsClearly(t *testing.T) {
	var zero SwitchFlow
	expectPanicContains(t, "use NewSwitch", func() {
		_, _ = zero.Case("k", &okTask{})
	})
}

func expectPanicContains(t *testing.T, want string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("expected panic containing %q, got no panic", want)
		}
		msg := fmt.Sprint(r)
		if !strings.Contains(msg, want) {
			t.Fatalf("panic = %q, want containing %q", msg, want)
		}
	}()
	fn()
}

// TestWithCancelDrainGrace_BoundsCancelWait 钉住 #243 P3：取消收尾宽限提为
// 流程级 option——极短窗口下「父 ctx 取消 + 不合作任务」的 Run 有界返回
// （旧形态写死 500ms，旋钮缺省行为不变）。
func TestWithCancelDrainGrace_BoundsCancelWait(t *testing.T) {
	blind := newBlindTask()
	p := NewParallel(2).WithCancelDrainGrace(20 * time.Millisecond)
	p.Add(blind)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- p.Run(ctx) }()
	<-blind.started
	cancel()

	start := time.Now()
	select {
	case err := <-runDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within the configured drain grace window")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancel wait took %v, want bounded by the 20ms grace", elapsed)
	}
	close(blind.release)
}

// TestWithCancelDrainGrace_ZeroFallsBackToDefault 钉住零值语义：d<=0 = 未
// 提供，回退 DefaultCancelDrainGrace（构造期非法值总则②）。
func TestWithCancelDrainGrace_ZeroFallsBackToDefault(t *testing.T) {
	if DefaultCancelDrainGrace <= 0 {
		t.Fatalf("DefaultCancelDrainGrace = %v, want > 0", DefaultCancelDrainGrace)
	}
	a := NewAsync(2)
	if got := a.drainGrace(); got != DefaultCancelDrainGrace {
		t.Fatalf("default drainGrace = %v, want %v", got, DefaultCancelDrainGrace)
	}
	a.WithCancelDrainGrace(2 * time.Second)
	if got := a.drainGrace(); got != 2*time.Second {
		t.Fatalf("WithCancelDrainGrace(2s) not applied: %v", got)
	}
	a.WithCancelDrainGrace(0)
	if got := a.drainGrace(); got != DefaultCancelDrainGrace {
		t.Fatalf("WithCancelDrainGrace(0) must fall back to default, got %v", got)
	}

	p := NewParallel(2).WithCancelDrainGrace(50 * time.Millisecond)
	if got := p.drainGrace(); got != 50*time.Millisecond {
		t.Fatalf("ParallelFlow drainGrace = %v, want 50ms", got)
	}
}

// TestSwitchFlow_CaseNilRejected 钉住 #243 P3：Case(key, nil) 构造期报错、
// 不入分支表——nil 分支不再是运行期地雷（选中即 nil 接口 panic）。
func TestSwitchFlow_CaseNilRejected(t *testing.T) {
	sw := mustSwitch(t, func(context.Context) string { return "go" })

	got, err := sw.Case("go", nil)
	if err == nil {
		t.Fatal("Case(key, nil) must fail at construction (#243)")
	}
	if got != sw {
		t.Fatal("Case error must return the unmodified flow for continued assembly")
	}
	// 分支表未被污染：选中该 key 报 "no such branch" 而非 nil panic
	if runErr := sw.Run(context.Background()); runErr == nil {
		t.Fatal("expected no-such-branch error after rejected nil case")
	}
	// 检错后继续装配其余分支照常可用
	sw, err = sw.Case("go", &okTask{})
	if err != nil {
		t.Fatalf("Case after rejected nil: %v", err)
	}
	if err := sw.Run(context.Background()); err != nil {
		t.Fatalf("Run after valid Case: %v", err)
	}
}

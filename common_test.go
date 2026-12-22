package workflow

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// okTask 恒成功的 Runnable，ran 非空时记录执行。
type okTask struct {
	ran *bool
}

func (t *okTask) Run(context.Context) error {
	if t.ran != nil {
		*t.ran = true
	}
	return nil
}

// panickyAfterHook 在 After 阶段 panic 的钩子。
type panickyAfterHook struct{}

func (h *panickyAfterHook) Before(context.Context, Runnable) error       { return nil }
func (h *panickyAfterHook) After(context.Context, Runnable, error) error { panic("after hook boom") }

// TestSafeRun_AfterHookPanic 回归：safeRun 外层 recover 消费后调 After——
// After 再 panic 时已无 recover 保护：Pipe 路径炸穿调用方；GoSafe 路径被
// 顶层吞掉且 resultFn 永不执行（Parallel/Async 静默丢任务错误）。
// 钉住：After panic 被收编转为 error。
func TestSafeRun_AfterHookPanic(t *testing.T) {
	hm := NewHookManager()
	hm.Add(&panickyAfterHook{})

	err := safeRun(context.Background(), &okTask{}, hm)
	if err == nil {
		t.Fatal("After hook panic must be converted to error, not propagate")
	}
	if !strings.Contains(err.Error(), "after hook panic") {
		t.Errorf("error should mention after hook panic, got %v", err)
	}
}

// TestSafeRun_AfterHookPanic_JoinsTaskError 是 #62 的回归钉：任务真实错误
// 与 After hook panic 并存时必须 join 而非整体替换——此前 hook 的 infra
// 噪音顶掉根因错误（errors.Is(err, taskErr) 不再成立），排障主线索被
// 永久丢弃。钉住：任务错误链保留（errors.Is 成立）+ hook panic 仍可见。
func TestSafeRun_AfterHookPanic_JoinsTaskError(t *testing.T) {
	hm := NewHookManager()
	hm.Add(&panickyAfterHook{})

	taskErr := errors.New("payment gateway 503")
	err := safeRun(context.Background(), &errTask{err: taskErr}, hm)
	if err == nil {
		t.Fatal("expected joined error, got nil")
	}
	if !errors.Is(err, taskErr) {
		t.Fatalf("task real error must survive after-hook panic (join, not replace, #62): got %v", err)
	}
	if !strings.Contains(err.Error(), "after hook panic") {
		t.Errorf("after hook panic must still be reported alongside task error, got %v", err)
	}
}

// TestSafeRun_TaskPanicThenAfterHookPanic_Joins 两个 panic 叠加态：任务
// panic 转义的错误与 After hook panic 也必须 join（#62 同根因）。
func TestSafeRun_TaskPanicThenAfterHookPanic_Joins(t *testing.T) {
	hm := NewHookManager()
	hm.Add(&panickyAfterHook{})

	err := safeRun(context.Background(), &panickyTask{}, hm)
	if err == nil {
		t.Fatal("expected joined error, got nil")
	}
	if !strings.Contains(err.Error(), "workflow: panic") {
		t.Errorf("task panic must survive after-hook panic (join, not replace, #62): got %v", err)
	}
	if !strings.Contains(err.Error(), "after hook panic") {
		t.Errorf("after hook panic must still be reported, got %v", err)
	}
}

// panickyTask 在 Run 阶段 panic 的 Runnable（#62 叠加态用例）。
type panickyTask struct{}

func (t *panickyTask) Run(context.Context) error { panic("task boom") }

// TestSafeRun_AfterPanicDoesNotTruncateLaterHooks 是 #81 次生缺陷的回归钉：
// After 循环逐 hook recover——任一 hook 的 After panic 不得截断后续 hook 的
// After（配对进一步撕裂）；panic 聚合为错误、按 #62 口径与任务错误 join。
func TestSafeRun_AfterPanicDoesNotTruncateLaterHooks(t *testing.T) {
	later := &mockHook{}
	hm := NewHookManager()
	hm.Add(&panickyAfterHook{}, later)

	taskErr := errors.New("payment declined")
	err := safeRun(context.Background(), &errTask{err: taskErr}, hm)
	if err == nil {
		t.Fatal("expected joined error, got nil")
	}
	if !errors.Is(err, taskErr) {
		t.Fatalf("task error must survive after-hook panic (join, #62): got %v", err)
	}
	if !strings.Contains(err.Error(), "after hook panic") {
		t.Errorf("after hook panic must be reported, got %v", err)
	}
	if got := later.beforeCount.Load(); got != 1 {
		t.Errorf("later hook before=%d (want 1)", got)
	}
	if got := later.afterCount.Load(); got != 1 {
		t.Errorf("later hook after=%d (want 1：After panic 不得截断后续 hook 的 After，#81)", got)
	}
}

// errAfterHook 在 After 阶段返回指定错误的钩子。
type errAfterHook struct{ err error }

func (h *errAfterHook) Before(context.Context, Runnable) error { return nil }
func (h *errAfterHook) After(context.Context, Runnable, error) error {
	return h.err
}

// TestHookManager_AfterReturnsError 回归：Hook.After 改为返回 error 后，
// HookManager.After 必须把 hook 失败透传出来，而非静默丢弃。
func TestHookManager_AfterReturnsError(t *testing.T) {
	afterErr := errors.New("audit flush failed")
	hm := NewHookManager()
	hm.Add(&errAfterHook{err: afterErr})

	err := hm.After(context.Background(), &okTask{}, nil)
	if !errors.Is(err, afterErr) {
		t.Fatalf("HookManager.After must surface hook error: got %v", err)
	}
}

// TestFlowRun_AfterHookErrorSurfaces 回归：Flow.Run 路径的 After 失败必须
// 并入 Run 返回的错误（任务成功时错误面 = After 失败）。
func TestFlowRun_AfterHookErrorSurfaces(t *testing.T) {
	afterErr := errors.New("metrics flush failed")
	hm := NewHookManager()
	hm.Add(&errAfterHook{err: afterErr})

	pipe := NewPipe()
	pipe.SetHookManager(hm)
	pipe.Add(&okTask{})

	err := pipe.Run(context.Background())
	if !errors.Is(err, afterErr) {
		t.Fatalf("PipeFlow.Run must surface After hook error: got %v", err)
	}
}

// TestSafeRun_AfterHookErrorJoinsTaskError 回归：任务错误与 After error 并存
// 时按 #62 口径 join——两个错误身份都可达，根因不被顶掉且 hook 失败不丢。
func TestSafeRun_AfterHookErrorJoinsTaskError(t *testing.T) {
	taskErr := errors.New("payment declined")
	afterErr := errors.New("audit flush failed")
	hm := NewHookManager()
	hm.Add(&errAfterHook{err: afterErr})

	err := safeRun(context.Background(), &errTask{err: taskErr}, hm)
	if err == nil {
		t.Fatal("expected joined error, got nil")
	}
	if !errors.Is(err, taskErr) {
		t.Fatalf("task error must survive After hook error (join, #62): got %v", err)
	}
	if !errors.Is(err, afterErr) {
		t.Fatalf("After hook error must be reported alongside task error: got %v", err)
	}
}

// TestHookManager_AfterAggregatesErrorsAndPanics 回归：多个 After error 与
// panic 必须全部聚合进返回错误，且任一 hook 失败/panic 不截断其余 hook。
func TestHookManager_AfterAggregatesErrorsAndPanics(t *testing.T) {
	errFirst := errors.New("first after failed")
	errLast := errors.New("last after failed")
	hm := NewHookManager()
	// 逆序执行：third -> panicHook -> first，两个 error 都返回说明
	// panic 没有截断后续 hook。
	hm.Add(&errAfterHook{err: errFirst}, &panickyAfterHook{}, &errAfterHook{err: errLast})

	err := hm.After(context.Background(), &okTask{}, nil)
	if err == nil {
		t.Fatal("expected aggregated error, got nil")
	}
	if !errors.Is(err, errFirst) {
		t.Errorf("first hook error missing from aggregate: got %v", err)
	}
	if !errors.Is(err, errLast) {
		t.Errorf("last hook error missing from aggregate: got %v", err)
	}
	if !strings.Contains(err.Error(), "after hook panic") {
		t.Errorf("panic must be aggregated alongside hook errors: got %v", err)
	}
}

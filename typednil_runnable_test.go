package workflow

import (
	"context"
	"strings"
	"testing"
)

// TestTypedNilRunnable_AddRejected 回归 workflow#272：Add 的 nil 守卫必须与
// untyped nil 同判——typed-nil（(*PipeFlow)(nil)）应在装配期得到与 Add(nil)
// 同款的受控 panic 文案；此前绕过守卫进环检测，对 nil 接收者调 childRunnables
// 在 b.mu.Lock() 上裸 nil-deref panic。
func TestTypedNilRunnable_AddRejected(t *testing.T) {
	var typedNil Runnable = (*PipeFlow)(nil)
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("Add(typed-nil) 应受控 panic，但未 panic")
		}
		msg, ok := r.(string)
		if !ok || !strings.Contains(msg, "nil Runnable at index 0") {
			t.Fatalf("Add(typed-nil) panic = %v，期望受控文案含 nil Runnable at index 0", r)
		}
	}()
	_ = NewPipe().Add(typedNil)
}

// TestTypedNilRunnable_CaseRejected 回归 workflow#272：SwitchFlow.Case 的
// error 契约对 typed-nil 同样生效（返回 nil runnable 装配 error，而非 panic）。
func TestTypedNilRunnable_CaseRejected(t *testing.T) {
	var typedNil Runnable = (*PipeFlow)(nil)
	sw, err := NewSwitch(func(context.Context) string { return "a" })
	if err != nil {
		t.Fatalf("NewSwitch: %v", err)
	}
	if _, err := sw.Case("a", typedNil); err == nil {
		t.Fatal("Case(typed-nil) 应返回装配 error，但 err == nil")
	} else if !strings.Contains(err.Error(), "nil runnable") {
		t.Fatalf("Case(typed-nil) err = %v，期望含 nil runnable", err)
	}
}

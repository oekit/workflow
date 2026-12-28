package workflow

import (
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"
)

// flowHooks 是全部 Flow 类型共享的锁 + HookManager 座（#94）。
// 切片型 Flow（PipeFlow/ParallelFlow/AsyncFlow）经 flowBase 间接内嵌；
// SwitchFlow 的成员是 map（Case 覆盖语义），只内嵌本层并保留自己的
// 传播循环。
//
// 并发契约（#46）：mu 保护 hookManager——Hooks/SetHookManager 与各执行
// 方法（Run/RunAsync/RunAsyncWithResults）并发调用不构成数据竞争，各
// 执行方法以启动瞬间的快照为准。
type flowHooks struct {
	mu          sync.Mutex
	hookManager *HookManager
}

// Hooks 获取 Hook 管理器。
// 与各执行方法并发调用是安全的：本次执行继续使用快照中的旧 manager。
func (h *flowHooks) Hooks() *HookManager {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.hookManager
}

// flowBase 是切片型 Flow 的公共基座（#94）：此前 Add/Hooks/SetHookManager/
// snapshot 四个方法在 PipeFlow/ParallelFlow/AsyncFlow 中逐字复制，收敛为
// 此处一次实现、经内嵌方法集提升到各具体 Flow——公开 API 形状不变。
// SwitchFlow 不内嵌本层（避免携带无用的切片成员），只内嵌 flowHooks。
type flowBase struct {
	flowHooks
	runnables []Runnable
	// cancelDrainGrace 是「调用方 context 取消后等待任务收尾」的宽限窗口
	// （#243，WithCancelDrainGrace 写入）；0 = 未提供，读取面回退
	// DefaultCancelDrainGrace。受 mu 保护：setter 与 Run 并发调用不构成
	// 数据竞争（对齐 #46 契约）。
	cancelDrainGrace time.Duration
}

// setCancelDrainGrace 写入宽限窗口（WithCancelDrainGrace 的基座实现）。
func (b *flowBase) setCancelDrainGrace(d time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.cancelDrainGrace = d
}

// drainGrace 读取本次执行生效的宽限窗口：未提供（<=0）回退缺省
// DefaultCancelDrainGrace（构造期非法值总则②：零值 = 显式回退默认）。
func (b *flowBase) drainGrace() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancelDrainGrace <= 0 {
		return DefaultCancelDrainGrace
	}
	return b.cancelDrainGrace
}

// flowAssemblyMu 串行化内置 Flow 的结构变更（Add/Case）与其环检测，
// 让「可达性检查 + 成员写入」成为原子步骤（#262）：并发 a.Add(b) 与
// b.Add(a) 不会双双通过检测把环写进流程图。加锁顺序恒为
// flowAssemblyMu → flow.mu（结构提交后、hook 传播前即释放装配锁，
// 保留原有持自身 mu 传播语义），不存在反向加锁路径。
var flowAssemblyMu sync.Mutex

// flowChildren 由内置 Flow 实现：返回子成员快照，供环检测遍历使用。
// 外部自定义 Flow 视为不透明叶子，仅按身份判定直接自引用。
type flowChildren interface {
	childRunnables() []Runnable
}

// childRunnables 返回任务切片快照（flowBase 侧）。
func (b *flowBase) childRunnables() []Runnable {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.runnables)
}

// sameRunnable 按动态类型与值判断两个对象是否同一（#262）。经反射规避
// 不可比较动态类型（例如以值接收者实现 Flow 的切片类型）在接口比较时
// 的运行时 panic。
func sameRunnable(a, b any) bool {
	if a == nil || b == nil {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.Type() != vb.Type() || !va.Type().Comparable() {
		return false
	}
	return a == b
}

// isNilRunnable 判定 r 是否为 nil（含 typed-nil）：接口恒等判定（r == nil）
// 只挡无类型 nil，挡不住装了 nil 指针的接口值（如 (*PipeFlow)(nil)）——
// 放行后环检测会对 nil 接收者调 childRunnables，在 b.mu.Lock() 上裸
// nil-deref panic（workflow#272）。可 nil 的底层种类按 reflect.IsNil 同判。
func isNilRunnable(r Runnable) bool {
	if r == nil {
		return true
	}
	v := reflect.ValueOf(r)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// flowReaches 报告从 start 出发沿内置 Flow 的成员关系是否可达 target
// （含 start == target 的直接自环，以及任意深度的间接环）。遍历经
// childRunnables 逐节点短暂取锁，绝不嵌套持有两把 flow.mu；调用方
// 持有 flowAssemblyMu 保证结构稳定。visited 兼容共享子流程（DAG）。
func flowReaches(start Runnable, target Flow) bool {
	if sameRunnable(start, target) {
		return true
	}
	root, ok := start.(flowChildren)
	if !ok {
		return false
	}
	// visited 用切片 + sameRunnable 去重（身份判定单源）：此前是
	// map[Runnable]struct{}，对不可比较动态类型（以值接收者实现 Flow 的
	// 切片类型——正是 #262 引入 sameRunnable 要支持的形态）做键会 panic
	// 「hash of unhashable type」，嵌套即崩。子流程数量级很小，线性查找
	// 的代价可忽略。
	var visited []Runnable
	stack := root.childRunnables()
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if sameRunnable(cur, target) {
			return true
		}
		children, ok := cur.(flowChildren)
		if !ok {
			continue
		}
		seen := false
		for _, v := range visited {
			if sameRunnable(v, cur) {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		visited = append(visited, cur)
		stack = append(stack, children.childRunnables()...)
	}
	return false
}

// add 注册任务并把当前 HookManager 传播给新成员，被各具体 Flow 的 Add
// 包装成链式签名（Go 方法不支持类型参数，返回具体类型的链式入口须在
// 具体类型上收口）。
// 与各执行方法并发调用是安全的：本次执行以启动瞬间的任务快照为准（#46），
// 并发新增的任务不影响本次执行（下次执行生效）。
//
// 环引用（直接自加或间接构成环，含并发互加）在装配期 panic（#262）：
// 修复前临界区内对自身再取不可重入的 mu 会永久静默挂死。
func (b *flowBase) add(self Flow, tasks ...Runnable) {
	for i, r := range tasks {
		if isNilRunnable(r) {
			panic(fmt.Sprintf("workflow: Add: nil Runnable at index %d", i))
		}
	}
	flowAssemblyMu.Lock()
	assemblyHeld := true
	defer func() {
		if assemblyHeld {
			flowAssemblyMu.Unlock()
		}
	}()
	for _, r := range tasks {
		if flowReaches(r, self) {
			panic("workflow: Add: flow contains itself")
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.runnables = append(b.runnables, tasks...)
	hm := b.hookManager
	// 结构已提交：释放装配锁后再做 hook 传播（保持自身 mu 持有，原语义）。
	flowAssemblyMu.Unlock()
	assemblyHeld = false
	for _, r := range tasks {
		setHookManagerByRunnable(r, hm)
	}
}

// SetHookManager 设置 HookManager（用于嵌套传播），并递归传播到已注册的
// 子流程——"先 SetHookManager 后 Add"与"先 Add 后 SetHookManager"两种
// 顺序下 hook 均生效（2026-09-06 复审修复的传播时序契约）。
// 与各执行方法并发调用是安全的：本次执行继续使用快照中的旧 manager。
func (b *flowBase) SetHookManager(hm *HookManager) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.hookManager = hm
	for _, r := range b.runnables {
		setHookManagerByRunnable(r, hm)
	}
}

// snapshot 返回任务集合与 HookManager 的快照（#46）。
// 各执行方法经快照执行：与并发 Add/SetHookManager 互不构成数据竞争，
// 且本次执行不受快照之后变更的影响。
func (b *flowBase) snapshot() ([]Runnable, *HookManager) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.Clone(b.runnables), b.hookManager
}

package workflow

import (
	"context"
	"fmt"

	pkgerrors "github.com/oekit/pkg/errors"
)

// SwitchFunc 条件路由函数。
// 根据 context 返回要执行的分支 key。
type SwitchFunc func(ctx context.Context) string

// SwitchFlow 条件分支流程。
// 根据 SwitchFunc 返回的 key 选择执行路径。
//
// 并发契约（#46）：Case/Hooks/SetHookManager 内部加锁，与 Run 并发调用
// 不构成数据竞争。Run 在选定 key 后以加锁读取瞬间的分支表执行，Run
// 期间新增的分支不影响本次执行（下次 Run 生效）。
type SwitchFlow struct {
	flowHooks
	runnables  map[string]Runnable
	switchFunc SwitchFunc
}

// NewSwitch 创建一个条件分支流程。
//
// switchFunc 为 nil 构造期报错（#243）：装配错误延迟到 Run 才报（旧形态）
// 会把「忘了装选择器」的配置错误埋到运行期，且报错点远离装配点。本仓非
// 测试代码零 panic 先例，构造期拒 nil 走 error 形态（对齐同矩阵
// fairness.NewPicker；supervisor.NewGroup 同形问题走 panic，两仓错误面
// 形态各自同仓内一致）。
//
// ⚠️ BREAKING（#243，0.x 允许）：签名由 `*SwitchFlow` 改为 `(*SwitchFlow,
// error)`。
func NewSwitch(switchFunc SwitchFunc) (*SwitchFlow, error) {
	if switchFunc == nil {
		return nil, pkgerrors.New("workflow: NewSwitch: nil switch function")
	}
	s := &SwitchFlow{
		runnables:  make(map[string]Runnable),
		switchFunc: switchFunc,
	}
	s.hookManager = NewHookManager()
	return s, nil
}

// Case 添加一个分支。
//
// runnable 为 nil（含 typed-nil）构造期报错、不入分支表（#243/#272）：nil 分支被选中时旧形态
// 靠 safeRun 的 recover 把 nil 接口 panic 转成晦涩错误——装配错误应在装配
// 期拒绝，且不污染分支表（分支表里躺着必炸的分支是运行期地雷）。返回值
// 在出错时仍是原流程（未修改），调用方检错后可继续装配其余分支。
//
// 环引用（分支自身即本流程，或经内置 Flow 成员关系可达本流程）同样在
// 装配期报错、不入分支表（#262）：修复前临界区内对自身再取不可重入的
// mu 会永久静默挂死。与 Run 并发调用是安全的：本次 Run 不感知并发新增的
// 分支（快照语义）。
//
// 重复 key 后者覆盖前者（覆盖时 Warn 留痕——2026-12-10 第五波，对齐
// setHookManagerByRunnable 的「遮蔽必须可见」先例：静默覆盖让分支表
// 漂移成为盲区，godoc 的「静默」承诺由 Warn 升级为可观测）。
// 若分支本身是子流程,当前 HookManager 会同步传播给它(2026-09-06 复审修复)。
//
// ⚠️ BREAKING（#243，0.x 允许）：签名由 `*SwitchFlow` 改为
// `(*SwitchFlow, error)`——链式装配变为逐环检错。
func (s *SwitchFlow) Case(key string, runnable Runnable) (*SwitchFlow, error) {
	if isNilRunnable(runnable) {
		return s, pkgerrors.Newf("workflow: Case %q: nil runnable", key)
	}
	flowAssemblyMu.Lock()
	assemblyHeld := true
	defer func() {
		if assemblyHeld {
			flowAssemblyMu.Unlock()
		}
	}()
	s.mu.Lock()
	initialized := s.runnables != nil
	s.mu.Unlock()
	if !initialized {
		panic("workflow: SwitchFlow.Case called on zero-value SwitchFlow; use NewSwitch")
	}
	if flowReaches(runnable, s) {
		return s, pkgerrors.Newf("workflow: Case %q: flow contains itself", key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, dup := s.runnables[key]; dup {
		flowLog.Warn("switch case key overridden by later Case call",
			"key", key, "new_type", fmt.Sprintf("%T", runnable))
	}
	s.runnables[key] = runnable
	hm := s.hookManager
	// 结构已提交：释放装配锁后再做 hook 传播（保持自身 mu 持有，原语义）。
	flowAssemblyMu.Unlock()
	assemblyHeld = false
	setHookManagerByRunnable(runnable, hm)
	return s, nil
}

// childRunnables 返回分支表快照（SwitchFlow 侧，供环检测遍历）。
func (s *SwitchFlow) childRunnables() []Runnable {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Runnable, 0, len(s.runnables))
	for _, r := range s.runnables {
		out = append(out, r)
	}
	return out
}

// SetHookManager 设置 HookManager（用于嵌套传播）。
// 与 Run 并发调用是安全的：本次 Run 继续使用加锁读取到的旧 manager。
// 递归传播到子流程（成员是 map，传播循环无法与切片型 Flow 共用，#94）。
func (s *SwitchFlow) SetHookManager(hm *HookManager) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hookManager = hm
	for _, r := range s.runnables {
		setHookManagerByRunnable(r, hm)
	}
}

// Run 根据 SwitchFunc 选择并执行分支。
// 如果 SwitchFunc 返回的 key 不存在，返回错误。
// SwitchFunc 自身的 panic 同样被捕获转为 error（与 PipeFlow 的
// "Hook 或 Runnable 的 panic 会被捕获"契约对齐,2026-09-06 复审修复:
// 原实现裸调 switchFunc,分支选择函数 panic 直接炸穿调用方）。
func (s *SwitchFlow) Run(ctx context.Context) error {
	return s.runWithHooks(ctx, nil)
}

// runWithHooks 以显式 HookManager 执行本次流程（#83，见 PipeFlow 同名
// 方法注释）：嵌套执行用父流程快照的 manager，不受 SetHookManager 穿透。
func (s *SwitchFlow) runWithHooks(ctx context.Context, hm *HookManager) error {
	ctx = orBackground(ctx)
	// 启动瞬间在锁内快照分支表与 HookManager：switchFunc 返回后只查
	// 快照，Run 期间新增/覆盖的分支不影响本次执行（下次 Run 生效）。
	branches, ownHM := s.snapshot()
	// 检查 context
	if err := ctx.Err(); err != nil {
		return pkgerrors.Wrapf(err, "workflow: cancelled")
	}

	// 获取分支 key（panic 转 error）
	key, err := s.selectBranch(ctx)
	if err != nil {
		return err
	}

	// 查找分支（快照语义，与并发 Case/SetHookManager 互不构成数据竞争）
	runnable, exists := branches[key]
	if !exists {
		return pkgerrors.Newf("workflow: no such branch: %s", key)
	}
	if hm == nil {
		hm = ownHM
	}

	return safeRun(ctx, runnable, hm)
}

// snapshot 在锁内克隆分支表并读取当前 HookManager（#46 快照语义）。
func (s *SwitchFlow) snapshot() (map[string]Runnable, *HookManager) {
	s.mu.Lock()
	defer s.mu.Unlock()
	branches := make(map[string]Runnable, len(s.runnables))
	for key, runnable := range s.runnables {
		branches[key] = runnable
	}
	return branches, s.hookManager
}

// selectBranch 调 switchFunc 并捕获 panic（#97：经 pkg errors.Recovered
// 单源收编，panic 值是 error 时身份透传）。
func (s *SwitchFlow) selectBranch(ctx context.Context) (key string, err error) {
	defer func() {
		if r := recover(); r != nil {
			key = ""
			err = panicError("switch func panic", r)
		}
	}()
	return s.switchFunc(ctx), nil
}

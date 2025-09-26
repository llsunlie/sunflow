package sunflow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Node 工作流的基础执行单元
type Node struct {
	id        string        // 组件 ID
	monitor   *Monitor      // 参数监听器
	emitter   *Emitter      // 结果发射器
	runner    Runner        // 核心逻辑执行器
	retryCnt  int           // 核心逻辑最大重试次数
	retryWait time.Duration // 核心逻辑重试间隔
	timeout   time.Duration // 核心逻辑超时时间（0表示无超时）
	status    Status        // 组件运行状态
	localCtx  ParamContext  // 内部参数上下文
	mu        sync.RWMutex  // 状态/数据锁
}

// BackupNodeCfg 备份配置
var BackupNodeCfg NodeCfg

// NewNode 创建 Node 实例
func NewNode(cfg NodeCfg) (*Node, error) {
	BackupNodeCfg = cfg
	// 基础配置校验
	if cfg.ID == "" || strings.Contains(cfg.ID, ".") {
		return nil, ErrCompID()
	}
	if cfg.Runner == nil {
		return nil, ErrRunnerEmpty(cfg.ID)
	}

	return &Node{
		id:        cfg.ID,
		monitor:   NewMonitor(cfg.MonitorMap),
		emitter:   NewEmitter(cfg.EmitterMap),
		runner:    cfg.Runner,
		retryCnt:  cfg.RetryCount,
		retryWait: cfg.RetryWait,
		timeout:   cfg.Timeout,
		status:    StatusIdle, // 初始状态：空闲
		localCtx:  NewBaseCtx(cfg.ID, ComponentNode),
	}, nil
}

// -------------------- Executable 接口实现 --------------------

// Execute 执行 Node
func (n *Node) Execute(parentCtx ParamContext) error {
	var err error
	defer func() {
		// 确保异常退出时更新状态
		if err != nil {
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				n.setStatus(StatusTimeout)
				n.localCtx.AppendExecLog(StatusTimeout, "执行超时")
			case errors.Is(err, context.Canceled):
				n.setStatus(StatusStopped)
				n.localCtx.AppendExecLog(StatusStopped, "执行被取消")
			default:
				n.setStatus(StatusFailed)
				n.localCtx.AppendExecLog(StatusFailed,
					fmt.Sprintf("执行失败，错误信息: %v", err))
			}
		} else {
			n.setStatus(StatusSuccess)
			n.localCtx.AppendExecLog(StatusSuccess, "执行成功")
		}
		// 确保停止自身
		n.Stop()
	}()

	// 0. 继承父组件的参数和生命周期控制
	n.localCtx.InheritCtx(parentCtx.Context())

	// 1. 检查是否被执行过
	if n.GetStatus() != StatusIdle {
		return ErrCompHasBeenExecuted(n.id)
	}
	// 记录组件调用链
	n.localCtx.SetCompChain(parentCtx)

	// 2. 等待依赖参数就绪
	n.setStatus(StatusWaiting)
	n.localCtx.AppendExecLog(StatusWaiting, "等待依赖参数就绪")
	err = n.monitor.Wait(parentCtx, n.localCtx)
	if err != nil {
		return err
	}
	n.localCtx.AppendExecLog(StatusWaiting, "依赖参数就绪")

	// 3. 执行业务逻辑
	n.setStatus(StatusRunning)
	// 添加主逻辑超时控制
	n.localCtx.AddTimeoutCtrl(n.timeout)
	defer n.localCtx.Cancel()
	// 执行主逻辑
	n.localCtx.AppendExecLog(StatusRunning, "主逻辑开始执行")
	var result map[string]any
	result, err = n.runWithCtx(n.localCtx.Context(), n.localCtx.Data())
	if err != nil {
		return err
	}
	// 存储执行结果
	n.localCtx.SetMultiple(result)
	n.localCtx.AppendExecLog(StatusRunning, "主逻辑执行完成")

	// 4. 发射执行结果到父上下文（供其他组件使用）
	n.localCtx.AppendExecLog(StatusEmitStage, "准备发射执行结果")
	err = n.emitter.Emit(parentCtx, n.localCtx)
	if err != nil {
		return err
	}
	n.localCtx.AppendExecLog(StatusEmitStage, "发射执行结果完毕")
	return nil
}

// GetStatus 获取当前 Node 状态
func (n *Node) GetStatus() Status {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.status
}

// Stop 强制停止 Node
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if !IsStatusCompleted(n.status) {
		n.localCtx.Cancel()
		n.status = StatusStopped
	}
}

// Reset 重置 Node 状态
func (n *Node) Reset() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.status != StatusIdle {
		n.localCtx.Cancel()
		var err error
		n, err = NewNode(BackupNodeCfg)
		return err
	}
	return nil
}

// GetID 获取 Node ID
func (n *Node) GetID() string {
	return n.id
}

// GetEmittedParams 获取节点要发射的外部参数列表
func (n *Node) GetEmittedParams() []string {
	return n.emitter.GetEmitParams()
}

// GetDependencyParams 获取节点依赖的外部参数列表
func (n *Node) GetDependencyParams() []string {
	return n.monitor.GetDependencyParams()
}

// GetRequiredIntParams 获取组件核心逻辑执行所需的内部参数列表
func (n *Node) GetRequiredIntParams() []string {
	return n.monitor.GetRequiredIntParams()
}

// GetEmittedIntParams 获取组件要发射所需的内部参数列表
func (n *Node) GetEmittedIntParams() []string {
	return n.emitter.GetRequiredIntParams()
}

// -------------------- 核心逻辑辅助方法 --------------------

// setStatus 更新 Node 状态
func (n *Node) setStatus(status Status) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.status = status
}

// runWithCtx 核心逻辑执行
func (n *Node) runWithCtx(
	ctx context.Context, input map[string]any) (map[string]any, error) {

	type Res struct {
		result map[string]any
		err    error
	}
	resChan := make(chan Res, 1)

	go func() {
		res, err := n.run(ctx, input)
		resChan <- Res{res, err}
	}()

	select {
	case res := <-resChan:
		return res.result, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// run 核心逻辑执行
func (n *Node) run(
	ctx context.Context, input map[string]any) (map[string]any, error) {

	// 1. 预处理阶段
	n.localCtx.AppendExecLog(StatusPrepStage, "预处理阶段开始执行")
	prepOut, err := n.runner.Prep(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("预处理失败: %w", err)
	}
	n.localCtx.AppendExecLog(StatusPrepStage, "预处理阶段执行完成")
	input = prepOut

	// 2. 核心逻辑（带重试：核心逻辑需保证幂等性）
	n.localCtx.AppendExecLog(StatusExecStage, "核心逻辑阶段开始执行")
	var execOut map[string]any
	for attempt := 0; attempt <= n.retryCnt; attempt++ {
		out, err := n.runner.Exec(ctx, input)
		if err == nil {
			execOut = out
			break // 执行成功，退出重试
		}

		// 最后一次尝试失败，返回最后一次错误
		if attempt == n.retryCnt {
			return nil, fmt.Errorf(
				"核心逻辑执行失败（重试了%d次）: %w", n.retryCnt, err)
		}

		// 重试间隔
		time.Sleep(n.retryWait)
		n.localCtx.AppendExecLog(StatusExecStage,
			fmt.Sprintf("核心逻辑阶段第%v次重试执行", attempt+1))
	}
	n.localCtx.AppendExecLog(StatusExecStage, "核心逻辑阶段执行完成")

	// 3. 后处理阶段
	n.localCtx.AppendExecLog(StatusPostStage, "后处理阶段开始执行")
	postOut, err := n.runner.Post(ctx, execOut)
	if err != nil {
		return nil, fmt.Errorf("后处理失败: %w", err)
	}
	n.localCtx.AppendExecLog(StatusPostStage, "后处理阶段执行完成")

	return postOut, nil
}

// -------------------- 可视化结构 --------------------

// GetComponentVisual 获取 Node 的可视化结构
func (n *Node) GetComponentVisual(
	parentCtx ParamContext, parentComponent *ComponentVisual) *ComponentVisual {

	if parentComponent == nil {
		parentComponent = HiddenComponentVisual
	}
	return &ComponentVisual{
		Type:              ComponentNode,
		ID:                n.id,
		Status:            n.GetStatus(),
		ExtParamsToIntMap: n.getExtParamsToIntMap(parentCtx),
		IntParamsToExtMap: n.getIntParamsToExtMap(parentCtx),
		ParamContext:      nil,
		SubComponents:     nil,
		ParentComponent:   parentComponent,
		VisualLevel:       parentComponent.VisualLevel + 1,
	}
}

// getExtParamsToIntMap 获取外部参数名到内部参数名的映射
func (n *Node) getExtParamsToIntMap(parentCtx ParamContext) map[string]string {
	extParamsToIntMap := map[string]string{}
	for extKey, intKey := range n.monitor.GetExtParamsToIntMap() {
		extKeyVisual := parentCtx.GetID() + "." + extKey
		intKeyVisual := n.GetID() + "." + intKey
		extParamsToIntMap[extKeyVisual] = intKeyVisual
	}
	return extParamsToIntMap
}

// getIntParamsToExtMap 获取内部参数名到外部参数名的映射
func (n *Node) getIntParamsToExtMap(parentCtx ParamContext) map[string]string {
	intParamsToExtMap := map[string]string{}
	for intKey, extKey := range n.emitter.GetIntParamsToExtMap() {
		intKeyVisual := n.GetID() + "." + intKey
		extKeyVisual := parentCtx.GetID() + "." + extKey
		intParamsToExtMap[intKeyVisual] = extKeyVisual
	}
	return intParamsToExtMap
}

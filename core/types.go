package sunflow

import (
	"context"
	"time"
)

// -------------------- 可执行组件接口 --------------------

// Component 所有组件必须实现的接口
type Component interface {
	// Component 执行组件完整生命周期（参数等待→业务逻辑→结果发射）
	// parentCtx：父组件的参数上下文，用于参数传递和生命周期控制
	Execute(parentCtx ParamContext) error

	// GetStatus 获取组件当前运行状态
	GetStatus() Status

	// Stop 强制停止组件执行
	Stop()

	// Reset 重置组件状态
	Reset() error

	// GetID 获取组件 ID（同一 Flow 内名称必须唯一）
	GetID() string

	// GetEmittedParams 获取组件要发射的外部参数列表
	GetEmittedParams() []string

	// GetDependencyParams 获取组件依赖的外部参数列表
	GetDependencyParams() []string

	// GetRequiredIntParams 获取组件核心逻辑执行所需的内部参数列表
	GetRequiredIntParams() []string

	// GetEmittedIntParams 获取组件要发射所需的内部参数列表
	GetEmittedIntParams() []string

	// GetComponentVisual 获取组件可视化拓扑结构
	GetComponentVisual(
		parentCtx ParamContext, parentComponent *ComponentVisual,
	) *ComponentVisual
}

// -------------------- 组件类型常量 --------------------

// ComponentType 组件类型
type ComponentType string

const (
	ComponentNode ComponentType = "node" // Node
	ComponentFlow ComponentType = "flow" // Flow
)

// -------------------- 组件状态常量 --------------------

// Status 定义组件状态
type Status string

const (
	StatusIdle      Status = "idle"                // 空闲：未启动（初始状态）
	StatusWaiting   Status = "waiting"             // 等待：依赖参数未就绪
	StatusRunning   Status = "running"             // 运行中：主逻辑执行中
	StatusPrepStage Status = "running(prep stage)" // 运行中：预处理阶段
	StatusExecStage Status = "running(exec stage)" // 运行中：核心逻辑执行阶段
	StatusPostStage Status = "running(post stage)" // 运行中：后处理阶段
	StatusEmitStage Status = "running(emit stage)" // 运行中：参数发射阶段
	StatusSuccess   Status = "success"             // 已成功：所有流程执行成功
	StatusFailed    Status = "failed"              // 已失败：执行过程出错
	StatusTimeout   Status = "timeout"             // 已超时：核心逻辑执行超出限制时间
	StatusStopped   Status = "stopped"             // 已停止：被强制停止
)

// 判断组件状态是否已完成
func IsStatusCompleted(status Status) bool {
	return status == StatusSuccess || status == StatusFailed ||
		status == StatusTimeout || status == StatusStopped
}

// -------------------- Context 常量与数据结构 --------------------

// ContextKey 上下文键值
type ContextKey string

const (
	CtxExecLog     ContextKey = "sunflow.execLog"     // 数据流记录
	CtxExecLogChan ContextKey = "sunflow.execLogChan" // 数据流通道
	CtxCompChain   ContextKey = "sunflow.compChain"   // 组件调用链
)

const (
	CtxExecLogChanSize = 6000 // 数据流记录缓存大小
)

// ExecLog 记录 Flow 运行时数据流
type ExecLog struct {
	Data []*ExecLogItem `json:"data"`
}

// ExecLogItem 记录 Flow 运行时数据流
type ExecLogItem struct {
	Time       time.Time     `json:"time"`
	CompChain  []string      `json:"compChain"`
	CompID     string        `json:"compId"`
	CompType   ComponentType `json:"compType"`
	CompStatus Status        `json:"compStatus"`
	Msg        string        `json:"msg"`
}

// -------------------- 业务逻辑执行器 --------------------

// Runner 业务逻辑执行器接口，由外部实现具体业务逻辑
// 分为预处理、核心逻辑、后处理三阶段，由 Node 调用
type Runner interface {
	// Prep 预处理：参数提取/预处理
	Prep(ctx context.Context, input map[string]any) (map[string]any, error)

	// Exec 核心逻辑：需保证幂等性（支持重试）
	Exec(ctx context.Context, input map[string]any) (map[string]any, error)

	// Post 后处理：结果格式化
	Post(ctx context.Context, input map[string]any) (map[string]any, error)
}

// 提供默认Runner实现，方便用户使用
type DefaultRunner struct {
	PrepFunc func(
		ctx context.Context, input map[string]any) (map[string]any, error)
	ExecFunc func(
		ctx context.Context, input map[string]any) (map[string]any, error)
	PostFunc func(
		ctx context.Context, input map[string]any) (map[string]any, error)
}

// Prep 预处理：参数提取/预处理
func (d *DefaultRunner) Prep(
	ctx context.Context, input map[string]any) (map[string]any, error) {

	if d.PrepFunc != nil {
		return d.PrepFunc(ctx, input)
	}
	return input, nil
}

// Exec 核心逻辑：需保证幂等性（支持重试）
func (d *DefaultRunner) Exec(
	ctx context.Context, input map[string]any) (map[string]any, error) {

	if d.ExecFunc != nil {
		return d.ExecFunc(ctx, input)
	}
	return input, nil
}

// Post 后处理：结果格式化
func (d *DefaultRunner) Post(
	ctx context.Context, input map[string]any) (map[string]any, error) {

	if d.PostFunc != nil {
		return d.PostFunc(ctx, input)
	}
	return input, nil
}

// -------------------- 配置结构体 --------------------

// NodeCfg Node 的初始化配置
type NodeCfg struct {
	ID         string            // 组件 ID
	MonitorMap map[string]string // 输入映射：外部参数名→内部参数名
	EmitterMap map[string]string // 输出映射：内部参数名→外部参数名
	Runner     Runner            // 核心逻辑执行器
	RetryCount int               // 核心逻辑最大重试次数
	RetryWait  time.Duration     // 核心逻辑执行重试间隔
	Timeout    time.Duration     // 核心逻辑超时时间（0表示无超时）
}

// FlowCfg Flow 的初始化配置
type FlowCfg struct {
	ID         string            // 组件 ID
	MonitorMap map[string]string // 输入映射：外部参数名→内部参数名
	EmitterMap map[string]string // 输出映射：内部参数名→外部参数名
	Components []Component       // Flow 包含的子组件（Node/Flow）
	Timeout    time.Duration     // Flow 整体超时时间
}

// -------------------- 可视化拓扑结构体 --------------------

// ComponentVisual 组件可视化拓扑
type ComponentVisual struct {
	Type              ComponentType                `json:"type"`
	ID                string                       `json:"id"`
	Status            Status                       `json:"status"`
	ExtParamsToIntMap map[string]string            `json:"extParamsToIntMap"`
	IntParamsToExtMap map[string]string            `json:"intParamsToExtMap"`
	ParamContext      map[string]*ParamContextItem `json:"paramContext"`
	SubComponents     map[string]*ComponentVisual  `json:"subComponents"`
	ParentComponent   *ComponentVisual             `json:"parentComponent"`
	VisualLevel       int                          `json:"visualLevel"`
}

// ParamContextItem 参数上下文项目
type ParamContextItem struct {
	Param string `json:"param"`
	From  string `json:"from"`
}

// HiddenComponentVisual 隐藏的临时可视化拓扑结构
var HiddenComponentVisual = &ComponentVisual{
	Type:              ComponentFlow,
	ID:                "",
	Status:            StatusIdle,
	ExtParamsToIntMap: nil,
	IntParamsToExtMap: nil,
	ParamContext:      nil,
	SubComponents:     nil,
	ParentComponent:   nil,
	VisualLevel:       0,
}

// TODO
// 1. 运行日志能否覆盖可视化拓扑中的组件状态变更
// 状态包括：外部各参数就绪时间，内部各参数就绪时间，组件状态，重试次数

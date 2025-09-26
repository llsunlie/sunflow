package sunflow

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

// Flow 工作流容器
type Flow struct {
	id       string               // 工作流 ID
	monitor  *Monitor             // 参数监听器
	emitter  *Emitter             // 结果发射器
	comps    map[string]Component // 子组件映射：组件名→实例
	localCtx ParamContext         // 内部参数上下文
	timeout  time.Duration        // 流程整体超时时间
	status   Status               // 流程当前状态
	mu       sync.Mutex           // 状态/数据锁
	wg       sync.WaitGroup       // 子组件等待组
}

// BackupFlowCfg 备份配置
var BackupFlowCfg FlowCfg

// NewFlow 创建 Flow 实例
func NewFlow(cfg FlowCfg) (*Flow, error) {
	BackupFlowCfg = cfg
	// 基础配置校验
	if cfg.ID == "" || strings.Contains(cfg.ID, ".") {
		return nil, ErrCompID()
	}

	// 初始化子组件存储（校验组件唯一性和参数冲突）
	subComps := make(map[string]Component, len(cfg.Components))
	// 参数所有者映射（校验参数唯一性）
	paramOwn := make(map[string]string)
	// 监控参数（子组件发射参数不能与 Flow 监控的内部启动参数冲突）
	monitorParams := make(map[string]bool, len(cfg.MonitorMap))
	for _, intP := range cfg.MonitorMap {
		monitorParams[intP] = true
	}

	for _, comp := range cfg.Components {
		compID := comp.GetID()

		// 1. 校验组件名称唯一性
		if _, ok := subComps[compID]; ok {
			return nil, ErrCompExists(compID, cfg.ID)
		}

		// 2. 校验组件名称是否与 Flow 名称冲突
		if compID == cfg.ID {
			return nil, ErrCompIdSameAsParentCompId(compID)
		}

		// 3. 校验参数唯一性（同一流程内，参数不能被多个组件发射）
		emittedParams := comp.GetEmittedParams()
		for _, p := range emittedParams {
			if owner, ok := paramOwn[p]; ok {
				return nil, ErrParamDuplication(p, compID, owner)
			}
			if ok := monitorParams[p]; ok {
				return nil, ErrParamDuplication(p, compID, cfg.ID)
			}
			paramOwn[p] = compID
		}

		// 4. 添加组件
		subComps[compID] = comp
	}

	return &Flow{
		id:       cfg.ID,
		monitor:  NewMonitor(cfg.MonitorMap),
		emitter:  NewEmitter(cfg.EmitterMap),
		comps:    subComps,
		localCtx: NewBaseCtx(cfg.ID, ComponentFlow),
		timeout:  cfg.Timeout,
		status:   StatusIdle, // 初始状态：空闲
	}, nil
}

// -------------------- Executable 接口实现 --------------------

// Execute 执行 Flow
func (f *Flow) Execute(parentCtx ParamContext) error {
	var err error
	defer func() {
		// 确保异常退出时更新状态
		if err != nil {
			switch {
			case errors.Is(err, context.DeadlineExceeded):
				f.setStatus(StatusTimeout)
				f.localCtx.AppendExecLog(StatusTimeout, "执行超时")
			case errors.Is(err, context.Canceled):
				f.setStatus(StatusStopped)
				f.localCtx.AppendExecLog(StatusStopped, "执行被取消")
			default:
				f.setStatus(StatusFailed)
				f.localCtx.AppendExecLog(StatusFailed, "执行失败")
			}
		} else {
			f.setStatus(StatusSuccess)
			f.localCtx.AppendExecLog(StatusSuccess, "执行成功")
		}
		// 执行完毕，停止自身以及所有子组件
		f.Stop()
	}()

	// 0. 继承父组件的参数和生命周期控制
	f.localCtx.InheritCtx(parentCtx.Context())

	// 1. 检查是否被执行过
	if f.GetStatus() != StatusIdle {
		return ErrCompHasBeenExecuted(f.id)
	}
	// 记录组件调用链
	f.localCtx.SetCompChain(parentCtx)

	// 2. 等待外部依赖参数
	f.setStatus(StatusWaiting)
	f.localCtx.AppendExecLog(StatusWaiting, "等待外部依赖参数就绪")
	err = f.monitor.Wait(parentCtx, f.localCtx)
	if err != nil {
		return err
	}
	f.localCtx.AppendExecLog(StatusWaiting, "外部依赖参数就绪")

	// 3. 启动所有子组件
	f.setStatus(StatusRunning)
	// 添加核心逻辑超时控制
	f.localCtx.AddTimeoutCtrl(f.timeout)
	defer f.localCtx.Cancel()
	// 启动所有子组件，获取错误通知通道
	f.localCtx.AppendExecLog(StatusRunning, "启动所有子组件")
	subCompsErrChan := f.startAllSubComps()
	f.localCtx.AppendExecLog(StatusRunning, "所有子组件启动完毕")

	// 4. 监控是否内部参数准备就绪
	f.localCtx.AppendExecLog(StatusEmitStage, "等待发射条件满足")
	emitReadyChan, emitReadyErrChan := f.monitorEmitReady(parentCtx)

	// 5. 等待流程完成（正常完成、上下文取消或子组件错误）
	select {
	case <-emitReadyChan:
		// 内部参数准备就绪，发射参数到父上下文
		f.localCtx.AppendExecLog(StatusEmitStage, "发射条件满足")
		err = f.emitter.Emit(parentCtx, f.localCtx)
		if err != nil {
			return err
		}
	case err := <-emitReadyErrChan:
		// 监控内部参数准备就绪出错，流程失败
		return err
	case err := <-subCompsErrChan:
		// 子组件执行出错，流程失败
		return err
	case <-parentCtx.Context().Done():
		// 上下文已取消（父级超时/取消）
		return parentCtx.Context().Err()
	case <-f.localCtx.Context().Done():
		// 上下文已取消（自身超时/取消）
		return f.localCtx.Context().Err()
	}

	return nil
}

// GetStatus 获取当前 Flow 状态
func (f *Flow) GetStatus() Status {
	f.mu.Lock()
	defer f.mu.Unlock()

	return f.status
}

// Stop 强制停止流程
func (f *Flow) Stop() {
	f.mu.Lock()
	defer f.mu.Unlock()

	// 使所有子组件停止
	for _, comp := range f.comps {
		comp.Stop()
	}
	// 触发自身和子组件退出
	f.localCtx.Cancel()
	// 对未完成状态的 Flow 状态改变为"已停止"
	if !IsStatusCompleted(f.status) {
		f.status = StatusStopped
	}
}

// Reset 重置流程
func (f *Flow) Reset() error {
	f.mu.Lock()
	defer f.mu.Unlock()

	// 重置所有子组件
	for _, comp := range f.comps {
		comp.Reset()
	}

	// 重置自身
	if f.status != StatusIdle {
		f.localCtx.Cancel()
		f.wg.Wait()
		var err error
		f, err = NewFlow(BackupFlowCfg)
		return err
	}

	return nil
}

// GetID 获取流程 ID
func (f *Flow) GetID() string {
	return f.id
}

// GetEmittedParams 获取流程要发射的外部参数列表
func (f *Flow) GetEmittedParams() []string {
	return f.emitter.GetEmitParams()
}

// GetDependencyParams 获取流程依赖的外部参数列表
func (f *Flow) GetDependencyParams() []string {
	return f.monitor.GetDependencyParams()
}

// GetRequiredIntParams 获取组件核心逻辑执行所需的内部参数列表
func (f *Flow) GetRequiredIntParams() []string {
	return f.monitor.GetRequiredIntParams()
}

// GetEmittedIntParams 获取组件要发射所需的内部参数列表
func (f *Flow) GetEmittedIntParams() []string {
	return f.emitter.GetRequiredIntParams()
}

// -------------------- 核心逻辑辅助方法 --------------------

// startAllSubComps 启动所有子组件
func (f *Flow) startAllSubComps() <-chan error {
	errChan := make(chan error, 1)
	once := sync.Once{}

	f.mu.Lock()
	defer f.mu.Unlock()

	// 异步启动所有子组件
	for _, comp := range f.comps {
		f.wg.Add(1)
		go func(c Component) {
			defer f.wg.Done()
			if err := c.Execute(f.localCtx); err != nil {
				// 只接受第一个错误
				once.Do(func() {
					errChan <- ErrComponentFailed(c.GetID(), err)
				})
			}
		}(comp)
	}

	return errChan
}

// monitorEmitReady 监控是否发射就绪
func (f *Flow) monitorEmitReady(
	parentCtx ParamContext) (<-chan struct{}, <-chan error) {

	emitReadyChan := make(chan struct{}, 1)
	errChan := make(chan error, 1)

	// 1. 快速检测：如果参数都就绪，则直接返回
	requiredIntParams := f.emitter.GetRequiredIntParams()
	if f.localCtx.CheckAllReady(requiredIntParams) {
		emitReadyChan <- struct{}{}
		return emitReadyChan, errChan
	}

	// 2. 订阅参数更新：等待必要参数就绪
	notifyChan := make(chan struct{}, 1)
	unsub, err := f.localCtx.Subscribe(f.id, requiredIntParams, notifyChan)
	if err != nil {
		errChan <- err
		return emitReadyChan, errChan
	}

	// 3. 再次检查：防止订阅时参数已发射就绪
	if f.localCtx.CheckAllReady(requiredIntParams) {
		unsub()
		emitReadyChan <- struct{}{}
		return emitReadyChan, errChan
	}

	// 4. 循环等待：参数就绪或上下文取消
	go func() {
		defer unsub()
		for {
			select {
			case <-parentCtx.Context().Done():
				errChan <- parentCtx.Context().Err()
				return
			case <-f.localCtx.Context().Done():
				errChan <- f.localCtx.Context().Err()
				return
			case <-notifyChan:
				// 检查参数是否就绪
				if f.localCtx.CheckAllReady(requiredIntParams) {
					emitReadyChan <- struct{}{}
					return
				}
			}
		}
	}()

	return emitReadyChan, errChan
}

// setStatus 更新 Flow 状态
func (f *Flow) setStatus(status Status) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

// -------------------- 可视化拓扑结构 --------------------

// GetComponentVisual 获取 Flow 的可视化拓扑结构
func (f *Flow) GetComponentVisual(
	parentCtx ParamContext, parentComponent *ComponentVisual) *ComponentVisual {

	if parentComponent == nil {
		parentComponent = HiddenComponentVisual
	}

	// 1. 构建可视化拓扑
	componentVisual := &ComponentVisual{
		Type:              ComponentFlow,
		ID:                f.id,
		Status:            f.GetStatus(),
		ExtParamsToIntMap: f.getExtParamsToIntMap(parentCtx),
		IntParamsToExtMap: f.getIntParamsToExtMap(parentCtx),
		ParamContext:      nil,
		SubComponents:     nil,
		ParentComponent:   parentComponent,
		VisualLevel:       parentComponent.VisualLevel + 1,
	}

	// 2. 获取子组件可视化拓扑
	subComponents := map[string]*ComponentVisual{}
	for _, comp := range f.comps {
		compVis := comp.GetComponentVisual(f.localCtx, componentVisual)
		subComponents[compVis.ID] = compVis
	}
	componentVisual.SubComponents = subComponents

	// 3. 获取参数上下文列表
	paramContext := map[string]*ParamContextItem{}
	// 获取监听参数的映射
	for extKey, intKey := range f.monitor.GetExtParamsToIntMap() {
		item := &ParamContextItem{
			Param: f.id + "." + intKey,
			From:  parentCtx.GetID() + "." + extKey,
		}
		paramContext[item.Param] = item
	}
	// 获取子组件的参数贡献
	for _, comp := range subComponents {
		for extKey, intKey := range comp.ExtParamsToIntMap {
			item := &ParamContextItem{
				Param: f.id + "." + extKey,
				From:  comp.ID + "." + intKey,
			}
			paramContext[item.Param] = item
		}
	}
	componentVisual.ParamContext = paramContext

	return componentVisual
}

// getExtParamsToIntMap 获取外部参数名到内部参数名的映射
func (f *Flow) getExtParamsToIntMap(parentCtx ParamContext) map[string]string {
	extParamsToIntMap := map[string]string{}
	for extKey, intKey := range f.monitor.GetExtParamsToIntMap() {
		extKeyVisual := parentCtx.GetID() + "." + extKey
		intKeyVisual := f.GetID() + "." + intKey
		extParamsToIntMap[extKeyVisual] = intKeyVisual
	}
	return extParamsToIntMap
}

// getIntParamsToExtMap 获取内部参数名到外部参数名的映射
func (f *Flow) getIntParamsToExtMap(parentCtx ParamContext) map[string]string {
	intParamsToExtMap := map[string]string{}
	for intKey, extKey := range f.emitter.GetIntParamsToExtMap() {
		intKeyVisual := f.GetID() + "." + intKey
		extKeyVisual := parentCtx.GetID() + "." + extKey
		intParamsToExtMap[intKeyVisual] = extKeyVisual
	}
	return intParamsToExtMap
}

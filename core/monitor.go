package sunflow

// Monitor 参数监听器
// 核心职责：
// 1. 等待组件依赖的外部参数全部就绪
// 2. 转换外部参数为内部参数
type Monitor struct {
	extToInt  map[string]string // 外部参数名→内部参数名
	extParams []string          // 外部参数列表
	intParams []string          // 内部参数列表
}

// NewMonitor 创建参数监听实例
func NewMonitor(extToInt map[string]string) *Monitor {
	intParams := make([]string, 0, len(extToInt))
	extParams := make([]string, 0, len(extToInt))
	for extKey, intKey := range extToInt {
		extParams = append(extParams, extKey)
		intParams = append(intParams, intKey)
	}

	return &Monitor{
		extToInt:  extToInt,
		extParams: extParams,
		intParams: intParams,
	}
}

// Wait 等待所有依赖的外部参数就绪，并转换为内部参数
func (m *Monitor) Wait(parentCtx, localCtx ParamContext) error {
	// 1. 快速检查：若参数已就绪，直接返回转换结果
	if parentCtx.CheckAllReady(m.extParams) {
		return m.extParamsToInt(parentCtx, localCtx)
	}

	// 2. 订阅参数更新：参数就绪时收到通知
	notifyChan := make(chan struct{}, 1)
	unsub, err := parentCtx.Subscribe(localCtx.GetID(), m.extParams, notifyChan)
	if err != nil {
		return err
	}
	defer unsub() // 退出时取消订阅，避免内存泄漏

	// 3. 再次检查：防止订阅时其他组件已发射参数
	if parentCtx.CheckAllReady(m.extParams) {
		return m.extParamsToInt(parentCtx, localCtx)
	}

	// 4. 循环等待：直到参数就绪或上下文取消
	for {
		select {
		case <-parentCtx.Context().Done():
			// 上下文已取消（父级超时/取消）
			return parentCtx.Context().Err()
		case <-localCtx.Context().Done():
			// 上下文已取消（自身超时/取消）
			return localCtx.Context().Err()
		case <-notifyChan:
			// 收到参数更新通知，检查是否全部就绪
			if parentCtx.CheckAllReady(m.extParams) {
				return m.extParamsToInt(parentCtx, localCtx)
			}
		}
	}
}

// extParamsToInt 将外部参数按规则转换为内部参数
func (m *Monitor) extParamsToInt(parentCtx, localCtx ParamContext) error {
	// 1. 获取外部参数
	extParams, ok := parentCtx.GetMultiple(m.extParams)
	if !ok {
		return ErrParentMonitorParamsMissing(localCtx.GetID(), parentCtx.GetID())
	}

	// 2. 构造内部参数
	intParams := make(map[string]any, len(m.extToInt))
	for extKey, intKey := range m.extToInt {
		intParams[intKey] = extParams[extKey]
	}

	// 3. 设置组件内部参数
	localCtx.SetMultiple(intParams)

	return nil
}

// GetDependencyParams 获取组件依赖的外部参数列表
func (m *Monitor) GetDependencyParams() []string {
	return m.extParams
}

// GetRequiredIntParams 获取组件核心逻辑执行所需的内部参数列表
func (m *Monitor) GetRequiredIntParams() []string {
	return m.intParams
}

// GetExtParamsToIntMap 获取外部参数名到内部参数名的映射
func (m *Monitor) GetExtParamsToIntMap() map[string]string {
	return m.extToInt
}
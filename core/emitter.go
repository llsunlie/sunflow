package sunflow

// Emitter 结果发射器
// 核心职责：
// 1. 将组件内部参数转换为外部参数
// 2. 发射到父级上下文供其他组件使用
type Emitter struct {
	intToExt  map[string]string // 内部参数名→外部参数名
	intParams []string          // 内部参数列表
	extParams []string          // 外部参数列表
}

// NewEmitter 创建结果发射器实例
func NewEmitter(intToExt map[string]string) *Emitter {
	intParams := make([]string, 0, len(intToExt))
	extParams := make([]string, 0, len(intToExt))
	for intKey, extKey := range intToExt {
		intParams = append(intParams, intKey)
		extParams = append(extParams, extKey)
	}
	return &Emitter{
		intToExt:  intToExt,
		intParams: intParams,
		extParams: extParams,
	}
}

// Emit 将内部参数转换为外部参数，并发射到父级参数上下文
// parentCtx：父级参数上下文
// localCtx：组件内部参数上下文
func (e *Emitter) Emit(parentCtx, localCtx ParamContext) error {
	// 1. 获取内部参数
	intParams, ok := localCtx.GetMultiple(e.intParams)
	if !ok {
		return ErrLocalEmitParamsMissing(localCtx.GetID())
	}

	// 2. 按映射规则转换为外部参数
	extParams := make(map[string]any, len(e.intToExt))
	for intKey, extKey := range e.intToExt {
		extParams[extKey] = intParams[intKey]
	}

	// 3. 发射参数
	parentCtx.SetMultiple(extParams)
	return nil
}

// GetEmitted 获取组件要发射的外部参数列表（Flow初始化时校验参数冲突用）
func (e *Emitter) GetEmitParams() []string {
	return e.extParams
}

// GetRequiredIntParams 获取发射所需的内部参数列表（Flow判断完成条件用）
func (e *Emitter) GetRequiredIntParams() []string {
	return e.intParams
}

// GetIntParamsToExtMap 获取内部参数到外部参数的映射
func (e *Emitter) GetIntParamsToExtMap() map[string]string {
	return e.intToExt
}

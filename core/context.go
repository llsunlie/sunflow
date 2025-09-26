package sunflow

import (
	"context"
	"sync"
	"time"
)

// ParamContext 参数上下文接口
// 核心能力：存储参数、订阅参数更新、生命周期管理、监控与记录
type ParamContext interface {
	// 基础参数操作
	GetID() string                                      // 获取参数上下文名称（与组件 ID 一致）
	Data() map[string]any                               // 获取参数数据
	Set(key string, value any)                          // 设置参数
	SetMultiple(data map[string]any)                    // 批量设置参数
	Get(key string) (any, bool)                         // 获取参数
	GetMultiple(params []string) (map[string]any, bool) // 批量获取参数
	CheckAllReady(params []string) bool                 // 检查参数是否就绪

	// 订阅与通知
	Subscribe(
		compID string, params []string, notifyChan chan struct{},
	) (func(), error) // 订阅参数更新

	// 生命周期管理
	Context() context.Context             // 获取基础 context
	Cancel()                              // 取消上下文
	InheritCtx(parentCtx context.Context) // 继承父级上下文
	AddTimeoutCtrl(timeout time.Duration) // 添加超时控制

	// 监控与记录
	SetCompChain(parentCtx ParamContext)         // 设置组件执行链
	GetCompChain() []string                      // 获取组件执行链
	AppendExecLog(compStatus Status, msg string) // 追加执行流程日志
	GetExecLog() *ExecLog                        // 获取执行流程日志
	GetExecLogChan() <-chan *ExecLogItem         // 获取执行流程日志通道
}

// BaseContext ParamContext 的默认实现
type BaseContext struct {
	compID   string                              // 组件 ID
	compType ComponentType                       // 组件类型
	data     map[string]any                      // 参数存储：{参数名→参数值}
	subs     map[string]map[string]chan struct{} // 订阅关系：参数名→{组件ID→通知通道}
	ctx      context.Context                     // 生命周期控制
	cancel   context.CancelFunc                  // 终止上下文
	mu       sync.RWMutex                        // 数据锁
}

// NewBaseCtx 创建基础参数上下文实例
func NewBaseCtx(compID string, compType ComponentType) ParamContext {
	ctx, cancel := context.WithCancel(context.Background())
	return &BaseContext{
		compID:   compID,
		compType: compType,
		data:     make(map[string]any),
		subs:     make(map[string]map[string]chan struct{}),
		ctx:      ctx,
		cancel:   cancel,
	}
}

// NewRootCtx 创建根上下文实例
func NewRootCtx() ParamContext {
	compID := "root"
	ctx, cancel := context.WithCancel(context.Background())
	return &BaseContext{
		compID:   compID,
		compType: ComponentFlow,
		data:     make(map[string]any),
		subs:     make(map[string]map[string]chan struct{}),
		ctx:      ctx,
		cancel:   cancel,
	}
}

// -------------------- 基础参数操作 --------------------

// GetID 获取上下文 ID
func (c *BaseContext) GetID() string {
	return c.compID
}

// GetData 获取所有参数
func (c *BaseContext) Data() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.data
}

// Set 存储参数并通知所有订阅者
func (c *BaseContext) Set(key string, value any) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 更新参数值
	c.data[key] = value

	// 2. 通知订阅该参数的所有组件
	if compChans, ok := c.subs[key]; ok {
		for _, ch := range compChans {
			ch <- struct{}{}
		}
	}
}

// SetMultiple 批量存储参数并通知所有订阅者
func (c *BaseContext) SetMultiple(data map[string]any) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 在 c.data 中更新参数值
	for key, value := range data {
		c.data[key] = value
	}

	// 2. 获取 data 中的所有 key
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}

	// 3. 去重需要通知的所有组件
	// 使用 map[chan struct{}]struct{} 来去重需要通知的通道，避免重复通知同一个通道
	notifiedChans := make(map[chan struct{}]struct{})
	for _, key := range keys {
		if compChans, ok := c.subs[key]; ok {
			for _, ch := range compChans {
				notifiedChans[ch] = struct{}{}
			}
		}
	}

	// 4. 通知订阅这些参数的所有组件
	for ch := range notifiedChans {
		ch <- struct{}{}
	}
}

// Get 获取参数值（线程安全）
func (c *BaseContext) Get(key string) (any, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	val, ok := c.data[key]
	return val, ok
}

// GetMultiple 批量获取参数（仅当所有参数存在时返回成功，线程安全）
func (c *BaseContext) GetMultiple(params []string) (map[string]any, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	res := make(map[string]any, len(params))
	for _, p := range params {
		val, ok := c.data[p]
		if !ok {
			return nil, false
		}
		res[p] = val
	}
	return res, true
}

// CheckAllReady 检查指定参数是否全部就绪（线程安全）
func (c *BaseContext) CheckAllReady(params []string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, p := range params {
		if _, ok := c.data[p]; !ok {
			return false
		}
	}
	return true
}

// -------------------- 订阅与通知 --------------------

// Subscribe 订阅参数更新（组件等待参数时使用）
// compID：组件唯一ID（避免同一组件重复订阅同一参数）
// params：要订阅的参数列表
// notifyChan：参数更新时的通知通道（建议带缓冲，避免阻塞）
// 返回值：取消订阅的函数（调用后不再接收该参数的更新通知）
func (c *BaseContext) Subscribe(
	compID string, params []string, notifyChan chan struct{}) (func(), error) {

	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. 注册订阅关系（参数→组件→通知通道）
	for _, p := range params {
		if _, ok := c.subs[p]; !ok {
			// 新参数
			c.subs[p] = make(map[string]chan struct{})
		} else if c.subs[p][compID] != nil {
			// 订阅关系已存在
			return func() {}, ErrSubscribeCompRepeat(compID, c.compID)
		}
		c.subs[p][compID] = notifyChan
	}

	// 2. 取消订阅函数（清理订阅关系，避免内存泄漏）
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()

		for _, p := range params {
			if compChans, ok := c.subs[p]; ok {
				delete(compChans, compID)
				// 无订阅者时清理该参数的映射，节省内存
				if len(compChans) == 0 {
					delete(c.subs, p)
				}
			}
		}
	}, nil
}

// -------------------- 生命周期管理 --------------------

// Context 获取基础 context
func (c *BaseContext) Context() context.Context {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ctx
}

// Cancel 取消当前上下文
func (c *BaseContext) Cancel() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancel()
}

// InheritCtx 继承父级上下文
func (c *BaseContext) InheritCtx(parentCtx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.ctx, c.cancel = context.WithCancel(parentCtx)
}

// AddTimeoutCtrl 添加超时控制
func (c *BaseContext) AddTimeoutCtrl(timeout time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if timeout > 0 {
		c.ctx, c.cancel = context.WithTimeout(c.ctx, timeout)
	}
}

// -------------------- 监控与记录 --------------------

// SetCompChain 设置组件调用链
func (c *BaseContext) SetCompChain(parentCtx ParamContext) {
	c.mu.Lock()
	defer c.mu.Unlock()

	parentCompChain := parentCtx.GetCompChain()
	if parentCompChain == nil {
		c.ctx = context.WithValue(c.ctx, CtxCompChain, []string{c.compID})
	} else {
		compChain := []string{}
		copy(compChain, parentCompChain)
		compChain = append(compChain, c.compID)
		c.ctx = context.WithValue(c.ctx, CtxCompChain, compChain)
	}
}

// GetCompChain 获取组件调用链
func (c *BaseContext) GetCompChain() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	compChain := c.ctx.Value(CtxCompChain)
	if compChain == nil {
		return nil
	}
	res := compChain.([]string)
	return res
}

// AppendExecLog 追加执行流程日志
func (c *BaseContext) AppendExecLog(compStatus Status, msg string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 创建执行日志
	if c.ctx.Value(CtxExecLog) == nil {
		execLog := &ExecLog{}
		c.ctx = context.WithValue(c.ctx, CtxExecLog, execLog)
	}

	// 创建执行日志通道
	if c.ctx.Value(CtxExecLogChan) == nil {
		execLogChan := make(chan *ExecLogItem, CtxExecLogChanSize)
		c.ctx = context.WithValue(c.ctx, CtxExecLogChan, execLogChan)
	}

	// 获取执行日志
	execLog := c.ctx.Value(CtxExecLog).(*ExecLog)
	execLogChan := c.ctx.Value(CtxExecLogChan).(chan *ExecLogItem)
	compChain := []string{}
	if c.ctx.Value(CtxCompChain) != nil {
		compChain = c.ctx.Value(CtxCompChain).([]string)
	}
	execLogItem := &ExecLogItem{
		Time:       time.Now(),
		CompChain:  compChain,
		CompID:     c.compID,
		CompType:   c.compType,
		CompStatus: compStatus,
		Msg:        msg,
	}
	execLog.Data = append(execLog.Data, execLogItem)
	if len(execLogChan) < CtxExecLogChanSize {
		execLogChan <- execLogItem
	}
}

// GetExecLog 获取执行流程日志
func (c *BaseContext) GetExecLog() *ExecLog {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.ctx.Value(CtxExecLog) == nil {
		execLog := &ExecLog{}
		c.ctx = context.WithValue(c.ctx, CtxExecLog, execLog)
	}
	return c.ctx.Value(CtxExecLog).(*ExecLog)
}

// GetExecLogChan 获取执行流程日志通道
func (c *BaseContext) GetExecLogChan() <-chan *ExecLogItem {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.ctx.Value(CtxExecLogChan) == nil {
		execLogChan := make(chan *ExecLogItem, CtxExecLogChanSize)
		c.ctx = context.WithValue(c.ctx, CtxExecLogChan, execLogChan)
	}
	return c.ctx.Value(CtxExecLogChan).(chan *ExecLogItem)
}

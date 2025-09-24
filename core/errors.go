package sunflow

import "fmt"

// ErrCompID 组件 ID 错误
func ErrCompID() error {
	return fmt.Errorf("组件 ID 错误（不能为空，且不能包含'.'符号")
}

// ErrCompExists 组件已存在
func ErrCompExists(compID string, parentCompID string) error {
	return fmt.Errorf("[%v] 中已存在 [%v]", parentCompID, compID)
}

// ErrCompIdSameAsParentCompId 父组件 ID 冲突
func ErrCompIdSameAsParentCompId(compID string) error {
	return fmt.Errorf("[%v] 不能与父组件 ID 一致", compID)
}

// ErrRunnerEmpty Runner 为空
func ErrRunnerEmpty(compID string) error {
	return fmt.Errorf("[%v] Runner 不能为空", compID)
}

// ErrSubscribeCompRepeat 订阅关系重复
func ErrSubscribeCompRepeat(compID string, parentCompID string) error {
	return fmt.Errorf("[%v] 在 [%v] 中订阅关系重复", compID, parentCompID)
}

// ErrParamDuplication 参数冲突
func ErrParamDuplication(
	param string, newCompID string, oldCompID string) error {

	return fmt.Errorf(
		"[%v] 的参数 %v 已被 [%v] 占用", newCompID, param, oldCompID)
}

// ErrLocalEmitParamsMissing 内部发射参数缺失
func ErrLocalEmitParamsMissing(compID string) error {
	return fmt.Errorf("[%v] 内部发射参数缺失", compID)
}

// ErrParentMonitorParamsMissing 监控父组件参数上下文缺失
func ErrParentMonitorParamsMissing(compID string, parentCompID string) error {
	return fmt.Errorf("[%v] 监听获取父 [%v] 参数上下文缺失", compID, parentCompID)
}

// ErrComponentFailed 包装子组件执行失败的错误
func ErrComponentFailed(name string, err error) error {
	return fmt.Errorf("子组件[%s]执行失败: %w", name, err)
}

// ErrCompHasBeenExecuted 组件已执行过
func ErrCompHasBeenExecuted(compID string) error {
	return fmt.Errorf("[%v] 已执行过，请先重置", compID)
}

package sunflow_test

import (
	"context"
	"encoding/json"
	"fmt"
	sunflow "sunflow/core"
	"testing"
	"time"
)

func TestSingleFlow(t *testing.T) {
	// ------------------------------ 1. 创建基础业务节点 ------------------------------
	// 1.1 订单创建节点（依赖：user_id、product_ids；输出：order.basic_info）
	orderCreator, err := sunflow.NewNode(sunflow.NodeCfg{
		ID: "order_creator",
		MonitorMap: map[string]string{
			"user_id":     "user_id",     // 外部参数→内部参数
			"product_ids": "product_ids", // 外部参数→内部参数
		},
		EmitterMap: map[string]string{
			"order_info": "order.basic_info", // 内部参数→外部参数
		},
		Runner: &sunflow.DefaultRunner{
			ExecFunc: func(ctx context.Context, input map[string]any) (map[string]any, error) {
				fmt.Printf("[%s] 订单创建节点执行，参数：%v\n", time.Now().Format("15:04:05"), input)
				time.Sleep(500 * time.Millisecond) // 模拟耗时

				// 生成订单信息
				return map[string]any{
					"order_info": map[string]interface{}{
						"order_id":   fmt.Sprintf("ORD-%d", time.Now().Unix()),
						"user_id":    input["user_id"].(string),
						"products":   input["product_ids"].([]string),
						"amount":     len(input["product_ids"].([]string)) * 100, // 100元/商品
						"created_at": time.Now().Format("2006-01-02 15:04:05"),
					},
				}, nil
			},
		},
		RetryCount: 1,                      // 失败重试1次
		RetryWait:  500 * time.Millisecond, // 重试间隔
		Timeout:    2 * time.Second,        // 节点自身超时
	})
	if err != nil {
		panic(fmt.Sprintf("创建订单创建节点失败: %v", err))
	}

	// 1.2 支付处理节点（依赖：order.basic_info；输出：order.payment_info）
	paymentProcessor, err := sunflow.NewNode(sunflow.NodeCfg{
		ID: "payment_processor",
		MonitorMap: map[string]string{
			"order.basic_info": "order_info", // 外部参数→内部参数
		},
		EmitterMap: map[string]string{
			"payment_result": "order.payment_info", // 内部参数→外部参数
		},
		Runner: &sunflow.DefaultRunner{
			ExecFunc: func(ctx context.Context, input map[string]any) (map[string]any, error) {
				fmt.Printf("[%s] 支付处理节点执行，参数：%v\n", time.Now().Format("15:04:05"), input)
				time.Sleep(1 * time.Second) // 模拟耗时

				// 生成支付结果
				orderInfo := input["order_info"].(map[string]interface{})
				return map[string]any{
					"payment_result": map[string]interface{}{
						"order_id":   orderInfo["order_id"],
						"amount":     orderInfo["amount"],
						"success":    true,
						"payment_id": fmt.Sprintf("PAY-%d", time.Now().Unix()),
						"paid_at":    time.Now().Format("2006-01-02 15:04:05"),
					},
				}, nil
			},
		},
		RetryCount: 2,               // 失败重试2次
		RetryWait:  1 * time.Second, // 重试间隔
		Timeout:    3 * time.Second, // 节点自身超时
	})
	if err != nil {
		panic(fmt.Sprintf("创建支付处理节点失败: %v", err))
	}

	// ------------------------------ 2. 创建子流程 ------------------------------
	// 2.1 订单流程（order_flow：订单创建→支付处理，5s超时）
	orderFlow, err := sunflow.NewFlow(sunflow.FlowCfg{
		ID: "order_flow",
		MonitorMap: map[string]string{
			"user_id":     "user_id",     // 从主流程接收参数
			"product_ids": "product_ids", // 从主流程接收参数
		},
		EmitterMap: map[string]string{
			"order.basic_info":   "final.basic_info",   // 发射给物流流程
			"order.payment_info": "final.payment_info", // 发射给主流程
		},
		Components: []sunflow.Executable{orderCreator, paymentProcessor},
		Timeout:    5 * time.Second, // 流程自身超时（继承主流程控制）
	})
	if err != nil {
		panic(fmt.Sprintf("创建订单流程失败: %v", err))
	}

	// ------------------------------ 4. 启动流程并验证 ------------------------------
	rootCtx := sunflow.NewRootCtx()

	// 监听执行日志
	execLogChan := rootCtx.GetExecLogChan()
	go func() {
		for logItem := range execLogChan {
			bytes, _ := json.Marshal(logItem)
			fmt.Printf("%v\n", string(bytes))
		}
	}()

	// 设置参数
	rootCtx.Set("user_id", "USER-12345")
	rootCtx.Set("product_ids", []string{"P1001", "P2002", "P3003"})

	// 启动主流程
	fmt.Println("\n=== 启动电商订单处理主流程 ===")
	err = orderFlow.Execute(rootCtx)
	if err != nil {
		fmt.Printf("流程执行失败: %v\n", err)
	}

	// 等待监听日志输出完毕
	time.Sleep(time.Second * 2)

	// ------------------------------ 5. 打印执行结果 ------------------------------

	fmt.Println("\n=== 最终业务结果 ===")
	if basicInfo, ok := rootCtx.Get("final.basic_info"); ok {
		fmt.Printf("final.basic_info: %+v\n", basicInfo)
	} else {
		fmt.Println("final.basic_info: 未获取到（流程超时或失败）")
	}

	if paymentInfo, ok := rootCtx.Get("final.payment_info"); ok {
		fmt.Printf("final.payment_info: %+v\n", paymentInfo)
	} else {
		fmt.Println("final.payment_info: 未获取到（流程超时或失败）")
	}

	fmt.Println("\n=== 流程执行完毕 ===")
}

// 压测脚本：模拟高并发秒杀
// 用法：go run benchmark/benchmark.go
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

type SecKillRequest struct {
	UserID    uint `json:"user_id"`
	ProductID uint `json:"product_id"`
}

type SecKillResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Success bool   `json:"success"`
		Message string `json:"message"`
		OrderID uint   `json:"order_id,omitempty"`
	} `json:"data"`
}

func main() {
	url := "http://localhost:8080/api/seckill"

	// ===== 配置参数 =====
	concurrency := 1000 // 并发数（同时发请求的 goroutine 数）
	totalReqs := 10000  // 总请求数
	// ===================

	var wg sync.WaitGroup
	successCount := int64(0)
	failCount := int64(0)
	soldOutCount := int64(0)
	rateLimitCount := int64(0)
	mu := sync.Mutex{}

	start := time.Now()

	// 用 channel 控制并发数
	sem := make(chan struct{}, concurrency)

	fmt.Println("============================================")
	fmt.Printf("  秒杀压测开始\n")
	fmt.Printf("  总请求: %d | 并发: %d\n", totalReqs, concurrency)
	fmt.Println("============================================")

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
			IdleConnTimeout:     30 * time.Second,
		},
	}

	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		sem <- struct{}{} // 获取信号量

		go func(userID uint) {
			defer wg.Done()
			defer func() { <-sem }() // 释放信号量

			reqBody := SecKillRequest{
				UserID:    userID,
				ProductID: 1,
			}
			body, _ := json.Marshal(reqBody)

			resp, err := client.Post(url, "application/json", bytes.NewReader(body))
			if err != nil {
				mu.Lock()
				failCount++
				mu.Unlock()
				return
			}
			defer resp.Body.Close()

			respBody, _ := io.ReadAll(resp.Body)

			var result SecKillResponse
			json.Unmarshal(respBody, &result)

			mu.Lock()
			switch {
			case result.Data.Success:
				successCount++
			case result.Code == 1001:
				soldOutCount++
			case result.Code == 429:
				rateLimitCount++
			default:
				failCount++
			}
			mu.Unlock()
		}(uint(i % 5000)) // 模拟 5000 个不同用户
	}

	wg.Wait()
	elapsed := time.Since(start)

	qps := float64(totalReqs) / elapsed.Seconds()

	fmt.Println("============================================")
	fmt.Println("  压测结果")
	fmt.Println("============================================")
	fmt.Printf("  总耗时:       %v\n", elapsed)
	fmt.Printf("  QPS:          %.0f req/s\n", qps)
	fmt.Printf("  抢购成功:     %d\n", successCount)
	fmt.Printf("  已售罄:       %d\n", soldOutCount)
	fmt.Printf("  被限流:       %d\n", rateLimitCount)
	fmt.Printf("  其他失败:     %d\n", failCount)
	fmt.Println("============================================")
}

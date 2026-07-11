package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"seckill/internal/handler"
	"seckill/internal/model"
	"seckill/internal/service"

	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)
	log.Println("========================================")
	log.Println("  高并发秒杀系统 v1.0")
	log.Println("========================================")

	// ========== 初始化 MySQL ==========
	dsn := "root:123456@tcp(127.0.0.1:3306)/seckill?charset=utf8mb4&parseTime=True&loc=Local"
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{
		Logger: logger.Default.LogMode(logger.Warn), // 生产环境只打印 Warn
	})
	if err != nil {
		log.Fatalf("MySQL 连接失败: %v", err)
	}

	// 自动建表
	db.AutoMigrate(&model.Product{}, &model.Order{})

	// 如果没有测试商品，自动创建
	var count int64
	db.Model(&model.Product{}).Count(&count)
	if count == 0 {
		product := model.Product{
			Name:      "iPhone 16 秒杀",
			Stock:     100,
			Price:     1.00,
			StartTime: time.Now().Add(-1 * time.Minute), // 已经开始
			EndTime:   time.Now().Add(24 * time.Hour),    // 明天结束
		}
		db.Create(&product)
		log.Printf("已创建测试商品: ID=%d Name=%s Stock=%d", product.ID, product.Name, product.Stock)
	}

	// 配置连接池（高并发场景必须设置）
	sqlDB, _ := db.DB()
	sqlDB.SetMaxOpenConns(100)  // 最大打开连接数
	sqlDB.SetMaxIdleConns(20)   // 最大空闲连接数
	sqlDB.SetConnMaxLifetime(time.Hour)

	// ========== 初始化 Redis ==========
	rdb := redis.NewClient(&redis.Options{
		Addr:     "127.0.0.1:6379",
		Password: "",
		DB:       0,
		PoolSize: 100, // 连接池大小，高并发需要
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("Redis 连接失败: %v", err)
	}
	log.Println("Redis 连接成功")

	// ========== 初始化秒杀服务 ==========
	// 令牌桶限流：每秒 5000 个请求
	// 消息队列：缓冲 10000 条，10 个消费者
	svc := service.NewSecKillService(db, rdb, 5000, 10000, 10)

	// 预热：把商品库存加载到 Redis
	if err := svc.PreloadStock(context.Background(), 1); err != nil {
		log.Printf("预热库存失败: %v", err)
	} else {
		log.Println("库存预热完成")
	}

	// ========== 初始化 Gin ==========
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.Use(gin.Recovery())

	h := handler.NewSecKillHandler(svc)

	// 路由
	r.GET("/health", h.Health)
	r.POST("/api/seckill", h.SecKill)       // 秒杀核心接口
	r.POST("/api/preload", h.Preload)        // 库存预热
	r.GET("/api/stock", h.Stock)             // 查询库存

	// ========== 启动 HTTP 服务 ==========
	srv := &http.Server{
		Addr:    ":8080",
		Handler: r,
	}

	// 在另一个 goroutine 启动服务
	go func() {
		log.Println("HTTP 服务启动: http://localhost:8080")
		log.Println("  POST /api/seckill  - 秒杀接口")
		log.Println("  POST /api/preload  - 库存预热")
		log.Println("  GET  /api/stock    - 查询库存")
		log.Println("  GET  /health        - 健康检查")
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP 服务启动失败: %v", err)
		}
	}()

	// ========== 优雅退出 ==========
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("收到退出信号，开始优雅关闭...")

	// 先关闭 HTTP 服务，不再接收新请求
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP 服务关闭异常: %v", err)
	}

	// 关闭消息队列，等待所有异步下单完成
	svc.Shutdown()

	log.Println("服务已安全关闭")
}

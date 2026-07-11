package mq

import (
	"context"
	"log"
	"sync"
	"time"

	"seckill/internal/model"
	"gorm.io/gorm"
)

// OrderMQ 基于 channel 的异步下单消息队列
// 不用 Kafka/RabbitMQ，直接用 Go channel 实现，面试时更能体现对底层的理解
type OrderMQ struct {
	msgChan chan model.AsyncOrderMsg // 消息通道
	db      *gorm.DB
	wg      sync.WaitGroup
	ctx     context.Context
	cancel  context.CancelFunc
}

// NewOrderMQ 创建消息队列
// bufferSize: 缓冲大小
// workerNum: 消费者 goroutine 数量
func NewOrderMQ(db *gorm.DB, bufferSize int, workerNum int) *OrderMQ {
	ctx, cancel := context.WithCancel(context.Background())
	mq := &OrderMQ{
		msgChan: make(chan model.AsyncOrderMsg, bufferSize),
		db:      db,
		ctx:     ctx,
		cancel:  cancel,
	}

	// 启动多个消费者 goroutine 并行处理下单
	for i := 0; i < workerNum; i++ {
		mq.wg.Add(1)
		go mq.worker(i)
	}

	log.Printf("[MQ] 消息队列已启动，%d 个消费者，缓冲区 %d", workerNum, bufferSize)
	return mq
}

// Publish 发布下单消息（非阻塞）
// 如果 channel 满了，说明下游处理不过来，返回 false
func (mq *OrderMQ) Publish(msg model.AsyncOrderMsg) bool {
	select {
	case mq.msgChan <- msg:
		return true
	default:
		// channel 满了，拒绝消息（削峰）
		return false
	}
}

// worker 消费者：从 channel 读取消息并写入数据库
func (mq *OrderMQ) worker(id int) {
	defer mq.wg.Done()
	log.Printf("[MQ Worker-%d] 已启动", id)

	for {
		select {
		case <-mq.ctx.Done():
			log.Printf("[MQ Worker-%d] 收到退出信号，停止消费", id)
			return
		case msg := <-mq.msgChan:
			order := model.Order{
				UserID:    msg.UserID,
				ProductID: msg.ProductID,
				Amount:    msg.Amount,
				Status:    0,
			}
			if err := mq.db.Create(&order).Error; err != nil {
				log.Printf("[MQ Worker-%d] 创建订单失败: user=%d product=%d err=%v",
					id, msg.UserID, msg.ProductID, err)
			} else {
				log.Printf("[MQ Worker-%d] 订单创建成功: order_id=%d user=%d product=%d",
					id, order.ID, msg.UserID, msg.ProductID)
			}

			// 模拟数据库写入耗时
			time.Sleep(10 * time.Millisecond)
		}
	}
}

// Shutdown 优雅关闭：停止接收新消息，等待所有消费者处理完
func (mq *OrderMQ) Shutdown() {
	log.Println("[MQ] 正在优雅关闭消息队列...")
	mq.cancel() // 通知所有 worker 退出
	mq.wg.Wait()
	close(mq.msgChan)
	log.Println("[MQ] 消息队列已关闭")
}

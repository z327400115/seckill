package model

import "time"

// Product 商品
type Product struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	Name      string    `gorm:"size:100;not null" json:"name"`
	Stock     int       `gorm:"not null;default:0" json:"stock"`      // 总库存
	Price     float64   `gorm:"not null" json:"price"`
	StartTime time.Time `gorm:"not null" json:"start_time"`           // 秒杀开始时间
	EndTime   time.Time `gorm:"not null" json:"end_time"`             // 秒杀结束时间
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Order 订单
type Order struct {
	ID        uint      `gorm:"primaryKey" json:"id"`
	UserID    uint      `gorm:"index;not null" json:"user_id"`
	ProductID uint      `gorm:"index;not null" json:"product_id"`
	Amount    float64   `gorm:"not null" json:"amount"`
	Status    int       `gorm:"default:0" json:"status"` // 0=待支付 1=已支付 2=已取消
	CreatedAt time.Time `json:"created_at"`
}

// SecKillRequest 秒杀请求
type SecKillRequest struct {
	UserID    uint `json:"user_id" binding:"required"`
	ProductID uint `json:"product_id" binding:"required"`
}

// SecKillResponse 秒杀响应
type SecKillResponse struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
	OrderID uint   `json:"order_id,omitempty"`
}

// AsyncOrderMsg 异步下单消息
type AsyncOrderMsg struct {
	UserID    uint    `json:"user_id"`
	ProductID uint    `json:"product_id"`
	Amount    float64 `json:"amount"`
}

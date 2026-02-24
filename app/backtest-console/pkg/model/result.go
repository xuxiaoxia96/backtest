package model

import "time"

// BacktestResult holds the complete output of a finished backtest task.
type BacktestResult struct {
	TaskID       string          `json:"task_id" bson:"task_id"`
	TotalReturn  float64         `json:"total_return" bson:"total_return"`
	AnnualReturn float64         `json:"annual_return" bson:"annual_return"`
	SharpeRatio  float64         `json:"sharpe_ratio" bson:"sharpe_ratio"`
	MaxDrawdown  float64         `json:"max_drawdown" bson:"max_drawdown"`
	WinRate      float64         `json:"win_rate" bson:"win_rate"`
	ProfitFactor *float64        `json:"profit_factor" bson:"profit_factor"`
	TradeCount   int             `json:"trade_count" bson:"trade_count"`
	EquityCurve  []EquityPoint   `json:"equity_curve" bson:"equity_curve"`
	DailyPnL     []DailyPnLPoint `json:"daily_pnl" bson:"daily_pnl"`
	Trades       []Trade         `json:"trades" bson:"trades"`
	Duration     int64           `json:"duration" bson:"duration"` // milliseconds
	CompletedAt  time.Time       `json:"completed_at" bson:"completed_at"`
}

// EquityPoint represents a single data point on the equity curve.
type EquityPoint struct {
	Date   string  `json:"date" bson:"date"`
	Equity float64 `json:"equity" bson:"equity"`
}

// DailyPnLPoint represents the profit-and-loss for a single day.
type DailyPnLPoint struct {
	Date string  `json:"date" bson:"date"`
	PnL  float64 `json:"pnl" bson:"pnl"`
}

// Trade direction constants.
const (
	TradeDirectionBuy  = "BUY"
	TradeDirectionSell = "SELL"
)

// Trade records a single executed trade in the backtest.
type Trade struct {
	Code       string  `json:"code" bson:"code"`
	Direction  string  `json:"direction" bson:"direction"` // BUY or SELL
	Price      float64 `json:"price" bson:"price"`
	Volume     int     `json:"volume" bson:"volume"`
	Amount     float64 `json:"amount" bson:"amount"`
	Commission float64 `json:"commission" bson:"commission"`
	Date       string  `json:"date" bson:"date"`
}

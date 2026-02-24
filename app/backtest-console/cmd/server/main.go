package main

import (
	"context"
	"log"

	"backtest-console/api/handler"
	"backtest-console/pkg/config"
	"backtest-console/pkg/queue"
	"backtest-console/pkg/service"
	"backtest-console/pkg/store"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/protocol/consts"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	// ---------------------------------------------------------------
	// Infrastructure
	// ---------------------------------------------------------------
	mongoStore, err := store.NewMongoStore(cfg.MongoDB.URI, cfg.MongoDB.Database)
	if err != nil {
		log.Fatalf("failed to connect to MongoDB: %v", err)
	}
	defer mongoStore.Close(context.Background())

	redisStore, err := store.NewRedisStore(cfg.Redis.Addr, cfg.Redis.Password, cfg.Redis.DB)
	if err != nil {
		log.Fatalf("failed to connect to Redis: %v", err)
	}
	defer redisStore.Close()

	var producer queue.Producer
	switch cfg.Queue.Type {
	case "redis":
		producer = queue.NewRedisStreamProducer(redisStore.Client())
	default:
		producer = queue.NewKafkaProducer(cfg.Kafka.Brokers)
	}
	defer producer.Close()

	var consumer queue.Consumer
	switch cfg.Queue.Type {
	case "redis":
		consumer = queue.NewRedisStreamConsumer(redisStore.Client(), "backtest-console", "console-1")
	default:
		consumer = queue.NewKafkaConsumer(cfg.Kafka.Brokers, cfg.Kafka.GroupID)
	}
	defer consumer.Close()

	// ---------------------------------------------------------------
	// Services
	// ---------------------------------------------------------------
	dataSvc := service.NewDataService(mongoStore, cfg.Data.CSVDir, cfg.Data.ParquetDir)
	strategySvc := service.NewStrategyService(cfg.Engine.StrategiesDir)
	dashboardSvc := service.NewDashboardService(mongoStore, redisStore)

	// Result consumer: consumes backtest results from MQ and persists them.
	resultConsumer := service.NewResultConsumer(consumer, mongoStore, redisStore)
	consumeCtx, consumeCancel := context.WithCancel(context.Background())
	go func() {
		if err := resultConsumer.Start(consumeCtx); err != nil && consumeCtx.Err() == nil {
			log.Printf("result consumer stopped with error: %v", err)
		}
	}()

	// ---------------------------------------------------------------
	// Handlers
	// ---------------------------------------------------------------
	taskH := handler.NewTaskHandler(mongoStore, redisStore, producer, cfg.Queue.MaxPendingTasks)
	dataH := handler.NewDataHandler(dataSvc)
	strategyH := handler.NewStrategyHandler(strategySvc)
	dashboardH := handler.NewDashboardHandler(dashboardSvc)

	// ---------------------------------------------------------------
	// Server + Routes
	// ---------------------------------------------------------------
	h := server.Default(server.WithHostPorts(cfg.Server.Addr()))

	h.GET("/health", func(ctx context.Context, c *app.RequestContext) {
		c.JSON(consts.StatusOK, utils.H{"status": "ok"})
	})

	// Task routes
	tasks := h.Group("/api/v1/tasks")
	{
		tasks.POST("/", taskH.SubmitTask)
		tasks.GET("/", taskH.ListTasks)
		tasks.GET("/:id", taskH.GetTask)
		tasks.GET("/:id/equity", taskH.GetEquityCurve)
		tasks.DELETE("/:id", taskH.CancelTask)
		tasks.POST("/batch", taskH.BatchSubmit)
		tasks.GET("/batch/:id", taskH.GetBatchStatus)
	}

	// Data routes
	data := h.Group("/api/v1/data")
	{
		data.POST("/upload", dataH.Upload)
		data.POST("/convert", dataH.Convert)
		data.GET("/symbols", dataH.ListSymbols)
		data.GET("/symbols/:code", dataH.GetSymbolDetail)
		data.DELETE("/symbols/:code", dataH.DeleteSymbol)
	}

	// Strategy routes
	strategies := h.Group("/api/v1/strategies")
	{
		strategies.GET("/", strategyH.List)
		strategies.GET("/:name", strategyH.Detail)
	}

	// Dashboard routes
	dashboard := h.Group("/api/v1/dashboard")
	{
		dashboard.GET("/overview", dashboardH.Overview)
		dashboard.GET("/workers", dashboardH.Workers)
		dashboard.GET("/tasks", dashboardH.RecentTasks)
	}

	log.Printf("backtest-console starting on %s", cfg.Server.Addr())
	h.Spin()

	// Graceful shutdown: stop the result consumer.
	consumeCancel()
}

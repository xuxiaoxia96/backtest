package config

import (
	"fmt"
	"strings"

	"github.com/spf13/viper"
)

// Config is the top-level configuration structure for the backtest-console service.
type Config struct {
	Server  ServerConfig  `mapstructure:"server"`
	MongoDB MongoDBConfig `mapstructure:"mongodb"`
	Redis   RedisConfig   `mapstructure:"redis"`
	Kafka   KafkaConfig   `mapstructure:"kafka"`
	Queue   QueueConfig   `mapstructure:"queue"`
	Data    DataConfig    `mapstructure:"data"`
	Engine  EngineConfig  `mapstructure:"engine"`
}

// ServerConfig defines HTTP server binding options.
type ServerConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
}

// Addr returns the "host:port" address string for the server.
func (s ServerConfig) Addr() string {
	return fmt.Sprintf("%s:%d", s.Host, s.Port)
}

// MongoDBConfig holds MongoDB connection parameters.
type MongoDBConfig struct {
	URI      string `mapstructure:"uri"`
	Database string `mapstructure:"database"`
}

// RedisConfig holds Redis connection parameters.
type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	Password string `mapstructure:"password"`
	DB       int    `mapstructure:"db"`
}

// KafkaConfig holds Kafka broker and consumer group settings.
type KafkaConfig struct {
	Brokers []string `mapstructure:"brokers"`
	GroupID string   `mapstructure:"group_id"`
}

// QueueConfig determines which message queue backend to use and its limits.
type QueueConfig struct {
	Type            string `mapstructure:"type"`              // "kafka" or "redis"
	MaxPendingTasks int    `mapstructure:"max_pending_tasks"`
}

// DataConfig specifies directories for market data and result storage.
type DataConfig struct {
	CSVDir     string `mapstructure:"csv_dir"`
	ParquetDir string `mapstructure:"parquet_dir"`
	ResultDir  string `mapstructure:"result_dir"`
}

// EngineConfig holds paths related to the backtest engine.
type EngineConfig struct {
	StrategiesDir string `mapstructure:"strategies_dir"`
}

// Load reads the configuration from conf/conf.local.yaml, applies environment
// variable overrides, sets sensible defaults, and returns the parsed Config.
func Load() (*Config, error) {
	v := viper.New()

	// Defaults
	v.SetDefault("server.host", "0.0.0.0")
	v.SetDefault("server.port", 8020)
	v.SetDefault("mongodb.uri", "mongodb://localhost:27017")
	v.SetDefault("mongodb.database", "backtest")
	v.SetDefault("redis.addr", "localhost:6379")
	v.SetDefault("redis.password", "")
	v.SetDefault("redis.db", 0)
	v.SetDefault("kafka.brokers", []string{"localhost:9092"})
	v.SetDefault("kafka.group_id", "backtest-console")
	v.SetDefault("queue.type", "kafka")
	v.SetDefault("queue.max_pending_tasks", 200)
	v.SetDefault("data.csv_dir", "../../data/csv")
	v.SetDefault("data.parquet_dir", "../../data/parquet")
	v.SetDefault("data.result_dir", "../../data/results")
	v.SetDefault("engine.strategies_dir", "../backtest-engine/strategies")

	// File-based config
	v.SetConfigName("conf.local")
	v.SetConfigType("yaml")
	v.AddConfigPath("./conf")   // when running from project root
	v.AddConfigPath("../../conf") // when running from cmd/server

	// Environment variable overrides (e.g. BACKTEST_SERVER_PORT=9090)
	v.SetEnvPrefix("BACKTEST")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
		// Config file not found; proceed with defaults and env vars.
	}

	cfg := &Config{}
	if err := v.Unmarshal(cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	return cfg, nil
}

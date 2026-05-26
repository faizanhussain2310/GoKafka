package config

import (
	"github.com/spf13/viper"
)

// Config holds broker configuration
type Config struct {
	BrokerID   int32
	Host       string
	Port       int32
	DataDir    string
	LogLevel   string
	
	// Storage
	MaxSegmentBytes int64
	MaxIndexBytes   int
	RetentionMs     int64
	RetentionBytes  int64
	
	// Network
	ListenAddr      string
	MaxRequestSize  int32
	
	// Replication (for future use)
	ReplicationFactor int32
	MinISR            int32
}

// DefaultConfig returns default configuration
func DefaultConfig() *Config {
	return &Config{
		BrokerID:          0,
		Host:              "localhost",
		Port:              9092,
		DataDir:           "./data",
		LogLevel:          "info",
		MaxSegmentBytes:   1024 * 1024 * 1024, // 1 GB
		MaxIndexBytes:     10 * 1024 * 1024,    // 10 MB
		RetentionMs:       7 * 24 * 60 * 60 * 1000, // 7 days
		RetentionBytes:    -1, // Unlimited
		ListenAddr:        "localhost:9092",
		MaxRequestSize:    100 * 1024 * 1024, // 100 MB
		ReplicationFactor: 1,
		MinISR:            1,
	}
}

// LoadConfig loads configuration from file and environment
func LoadConfig(configFile string) (*Config, error) {
	cfg := DefaultConfig()
	
	if configFile != "" {
		viper.SetConfigFile(configFile)
		if err := viper.ReadInConfig(); err != nil {
			return nil, err
		}
	}
	
	// Override with environment variables
	viper.SetEnvPrefix("KAFKA")
	viper.AutomaticEnv()
	
	// Bind configuration
	if viper.IsSet("broker_id") {
		cfg.BrokerID = int32(viper.GetInt("broker_id"))
	}
	if viper.IsSet("host") {
		cfg.Host = viper.GetString("host")
	}
	if viper.IsSet("port") {
		cfg.Port = int32(viper.GetInt("port"))
	}
	if viper.IsSet("data_dir") {
		cfg.DataDir = viper.GetString("data_dir")
	}
	if viper.IsSet("log_level") {
		cfg.LogLevel = viper.GetString("log_level")
	}
	
	return cfg, nil
}

package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	Port          string        `env:"PORT" envDefault:"8080"`
	AppEnv        string        `env:"APP_ENV" envDefault:"dev"`
	DBURL         string        `env:"DB_URL,required"`
	RedisUrl      string        `env:"REDIS_URL,required"`
	KafkaBrokers  []string      `env:"KAFKA_BROKERS,required" envSeparator:","`
	JWTSecret     string        `env:"JWT_SECRET,required"`
	WebhookSecret string        `env:"WEBHOOK_SECRET,required"`
	ReadTimeout   time.Duration `env:"READ_TIMEOUT" envDefault:"10s"`
	WriteTimeout  time.Duration `env:"WRITE_TIMEOUT" envDefault:"15s"`
	IdleTimeout   time.Duration `env:"IDLE_TIMEOUT" envDefault:"60s"`
}

func Load() (*Config, error) {
	_ = godotenv.Load()
	cfg := &Config{}
	if err := env.Parse(cfg); err != nil {
		return nil , fmt.Errorf("parse config : %w", err)
	}

	return cfg, nil
}

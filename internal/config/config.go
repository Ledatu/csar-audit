// Package config holds csar-audit YAML configuration.
package config

import (
	"fmt"
	"reflect"
	"time"

	"github.com/ledatu/csar-core/configutil"
	"github.com/ledatu/csar-core/storage"
	"github.com/ledatu/csar-core/tlsx"
	"github.com/ledatu/csar-core/ycloud"
	"gopkg.in/yaml.v3"
)

// Config is the top-level service configuration.
type Config struct {
	Service  ServiceConfig   `yaml:"service"`
	TLS      TLSSection      `yaml:"tls"`
	GRPC     GRPCConfig      `yaml:"grpc"`
	Database DatabaseConfig  `yaml:"database"`
	RabbitMQ RabbitMQConfig  `yaml:"rabbitmq"`
	Ingest   IngestConfig    `yaml:"ingest"`
	Consumer ConsumerConfig  `yaml:"consumer"`
	HTTP     HTTPExtraConfig `yaml:"http"`
	Tracing  TracingConfig   `yaml:"tracing"`
	Archive  ArchiveConfig   `yaml:"archive"`
}

// ArchiveConfig is startup-only and disabled by default. Destination credentials
// use existing secret expansion; enabling never permits deletion or expiry.
type ArchiveConfig struct {
	Enabled     bool                `yaml:"enabled"`
	MinimumAge  configutil.Duration `yaml:"minimum_age"`
	Retirement  RetirementConfig    `yaml:"retirement"`
	Environment string              `yaml:"environment"`
	Bucket      string              `yaml:"bucket"`
	Endpoint    string              `yaml:"endpoint"`
	Region      string              `yaml:"region"`
	Prefix      string              `yaml:"prefix"`
	Auth        ycloud.AuthConfig   `yaml:"auth"`
}

// RetirementConfig separates deletion authority from non-destructive export.
type RetirementConfig struct {
	Enabled   bool                `yaml:"enabled"`
	HotWindow configutil.Duration `yaml:"hot_window"`
	BatchSize int                 `yaml:"batch_size"`
}

// ServiceConfig describes HTTP and health listen ports.
type ServiceConfig struct {
	Name       string `yaml:"name"`
	Port       int    `yaml:"port"`
	HealthPort int    `yaml:"health_port"`
}

// TLSSection mirrors tlsx.ServerConfig with YAML tags.
type TLSSection struct {
	CertFile     string `yaml:"cert_file"`
	KeyFile      string `yaml:"key_file"`
	ClientCAFile string `yaml:"client_ca_file"`
	MinVersion   string `yaml:"min_version"`
}

// GRPCConfig holds the gRPC listen port and TLS for the ingest RPC surface.
type GRPCConfig struct {
	Port       int        `yaml:"port"`
	TLS        TLSSection `yaml:"tls"`
	Reflection bool       `yaml:"reflection"`
}

// DatabaseConfig holds Postgres DSN.
type DatabaseConfig struct {
	DSN string `yaml:"dsn"`
	// IngestOnly is startup-only: accept confirmed broker receipts while all
	// PostgreSQL access (consumer, queries, migrations, archive) is paused.
	IngestOnly bool `yaml:"ingest_only"`
}

// RabbitMQConfig holds broker URL and reconnect tuning.
type RabbitMQConfig struct {
	URL            string              `yaml:"url"`
	ReconnectDelay configutil.Duration `yaml:"reconnect_delay"`
}

// IngestConfig configures the in-memory buffer and publisher workers.
type IngestConfig struct {
	ReceiptTimeout   configutil.Duration `yaml:"receipt_timeout"`
	BufferSize       int                 `yaml:"buffer_size"`
	PublisherWorkers int                 `yaml:"publisher_workers"`
}

// ConsumerConfig configures the batch consumer reading from RabbitMQ.
type ConsumerConfig struct {
	Queue         ConsumerQueueConfig `yaml:"queue"`
	DLQ           ConsumerDLQConfig   `yaml:"dlq"`
	BatchSize     int                 `yaml:"batch_size"`
	FlushInterval configutil.Duration `yaml:"flush_interval"`
	// MaxRedeliveries is deprecated: DB outages never classify events as poison.
	MaxRedeliveries int `yaml:"max_redeliveries"`
}

// ConsumerQueueConfig is the primary audit queue.
type ConsumerQueueConfig struct {
	Name     string `yaml:"name"`
	Durable  bool   `yaml:"durable"`
	Prefetch int    `yaml:"prefetch"`
	Type     string `yaml:"type"`
}

// ConsumerDLQConfig is the dead-letter queue for poison messages.
type ConsumerDLQConfig struct {
	Name    string `yaml:"name"`
	Durable bool   `yaml:"durable"`
	Type    string `yaml:"type"`
}

// HTTPExtraConfig augments HTTP server behavior (mTLS gateway verification).
type HTTPExtraConfig struct {
	AllowedClientCN string `yaml:"allowed_client_cn"`
}

// TracingConfig configures OTLP export.
type TracingConfig struct {
	Endpoint    string  `yaml:"endpoint"`
	SampleRatio float64 `yaml:"sample_ratio"`
}

// LoadFromBytes parses YAML and expands ${VAR} placeholders in string fields.
func LoadFromBytes(data []byte) (*Config, error) {
	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	configutil.ExpandEnvInStruct(reflect.ValueOf(&cfg).Elem())
	defaults(&cfg)
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func defaults(cfg *Config) {
	if cfg.Archive.MinimumAge.Std() == 0 {
		cfg.Archive.MinimumAge.Duration = 30 * 24 * time.Hour
	}
	if cfg.Archive.Retirement.HotWindow.Std() == 0 {
		cfg.Archive.Retirement.HotWindow.Duration = 30 * 24 * time.Hour
	}
	if cfg.Archive.Retirement.BatchSize == 0 {
		cfg.Archive.Retirement.BatchSize = 200
	}
	if cfg.Service.Name == "" {
		cfg.Service.Name = "csar-audit"
	}
	if cfg.Service.Port == 0 {
		cfg.Service.Port = 8083
	}
	if cfg.Service.HealthPort == 0 {
		cfg.Service.HealthPort = 9083
	}
	if cfg.GRPC.Port == 0 {
		cfg.GRPC.Port = 9084
	}
	if cfg.Ingest.ReceiptTimeout.Std() == 0 {
		cfg.Ingest.ReceiptTimeout.Duration = 30 * time.Second
	}
	if cfg.Ingest.BufferSize == 0 {
		cfg.Ingest.BufferSize = 10_000
	}
	if cfg.Ingest.PublisherWorkers == 0 {
		cfg.Ingest.PublisherWorkers = 4
	}
	if cfg.Consumer.Queue.Name == "" {
		cfg.Consumer.Queue.Name = "audit.events"
	}
	if !cfg.Consumer.Queue.Durable {
		cfg.Consumer.Queue.Durable = true
	}
	if cfg.Consumer.Queue.Prefetch == 0 {
		cfg.Consumer.Queue.Prefetch = 200
	}
	if cfg.Consumer.Queue.Type == "" {
		cfg.Consumer.Queue.Type = "quorum"
	}
	if cfg.Consumer.DLQ.Name == "" {
		cfg.Consumer.DLQ.Name = "audit.events.dlq"
	}
	if !cfg.Consumer.DLQ.Durable {
		cfg.Consumer.DLQ.Durable = true
	}
	if cfg.Consumer.DLQ.Type == "" {
		cfg.Consumer.DLQ.Type = "quorum"
	}
	if cfg.Consumer.BatchSize == 0 {
		cfg.Consumer.BatchSize = 200
	}
	if cfg.Consumer.FlushInterval.Std() == 0 {
		cfg.Consumer.FlushInterval.Duration = 2 * time.Second
	}
	if cfg.Consumer.MaxRedeliveries == 0 {
		cfg.Consumer.MaxRedeliveries = 3
	}
}

func (c *Config) validate() error {
	if err := c.Archive.ValidateRetention(); err != nil {
		return err
	}
	if c.Archive.Retirement.Enabled && !c.Archive.Enabled {
		return fmt.Errorf("retirement requires archive.enabled")
	}
	if c.Database.IngestOnly && c.Archive.Enabled {
		return fmt.Errorf("archive must be disabled in database.ingest_only mode")
	}
	if c.Archive.Enabled {
		if err := c.Archive.Validate(); err != nil {
			return err
		}
	}
	if c.Database.DSN == "" && !c.Database.IngestOnly {
		return fmt.Errorf("database.dsn is required")
	}
	if c.RabbitMQ.URL == "" {
		return fmt.Errorf("rabbitmq.url is required")
	}
	if c.Ingest.ReceiptTimeout.Std() <= 0 {
		return fmt.Errorf("ingest.receipt_timeout must be positive")
	}
	if c.Consumer.Queue.Name == c.Consumer.DLQ.Name {
		return fmt.Errorf("consumer queue and DLQ must be distinct")
	}
	if c.Ingest.BufferSize < 1 {
		return fmt.Errorf("ingest.buffer_size must be >= 1")
	}
	if c.Ingest.PublisherWorkers < 1 {
		return fmt.Errorf("ingest.publisher_workers must be >= 1")
	}
	if c.Consumer.BatchSize < 1 {
		return fmt.Errorf("consumer.batch_size must be >= 1")
	}
	if c.Consumer.Queue.Type != "quorum" {
		return fmt.Errorf("consumer.queue.type must be quorum")
	}
	if c.Consumer.DLQ.Type != "quorum" {
		return fmt.Errorf("consumer.dlq.type must be quorum")
	}
	return nil
}

// Validate is also used by offline archive tools, independently of runtime enablement.
func (c *ArchiveConfig) Validate() error {
	if c.Bucket == "" || c.Endpoint == "" || c.Region == "" {
		return fmt.Errorf("archive requires explicit bucket, endpoint and region")
	}
	if err := storage.ValidateScopeName(c.Environment); err != nil {
		return err
	}
	_, err := storage.JoinObjectKey(c.Prefix, "audit/v1/check")
	return err
}

// HTTPAddr returns the HTTP listen address (e.g. ":8083").
func (c *Config) HTTPAddr() string {
	return fmt.Sprintf(":%d", c.Service.Port)
}

// HealthAddr returns the health sidecar listen address.
func (c *Config) HealthAddr() string {
	return fmt.Sprintf(":%d", c.Service.HealthPort)
}

// GRPCAddr returns the gRPC listen address.
func (c *Config) GRPCAddr() string {
	return fmt.Sprintf(":%d", c.GRPC.Port)
}

// ToTLSx converts the HTTP TLS section.
func (t TLSSection) ToTLSx() tlsx.ServerConfig {
	return tlsx.ServerConfig{
		CertFile:     t.CertFile,
		KeyFile:      t.KeyFile,
		ClientCAFile: t.ClientCAFile,
		MinVersion:   t.MinVersion,
	}
}

// ValidateRetention also applies to archive-only operator configuration.
func (c *ArchiveConfig) ValidateRetention() error {
	if c.MinimumAge.Std() < 30*24*time.Hour {
		return fmt.Errorf("archive.minimum_age must retain at least 720h")
	}
	if c.Retirement.HotWindow.Std() < c.MinimumAge.Std() {
		return fmt.Errorf("retirement.hot_window cannot precede archive.minimum_age")
	}
	if c.Retirement.BatchSize < 1 || c.Retirement.BatchSize > 200 {
		return fmt.Errorf("retirement.batch_size must be between 1 and 200")
	}
	return nil
}

// DefaultRetention applies conservative operator defaults without runtime settings.
func (c *ArchiveConfig) DefaultRetention() {
	cfg := Config{Archive: *c}
	defaults(&cfg)
	*c = cfg.Archive
}

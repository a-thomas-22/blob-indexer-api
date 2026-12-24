package config

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/beacon"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	networkMainnet                 = "mainnet"
	networkSepolia                 = "sepolia"
	maskedValue                    = "****"
	defaultCORSOriginLocalhost3000 = "http://localhost:3000"
	defaultCORSOriginLocalhost3001 = "http://localhost:3001"
	defaultCORSOriginLoopback3000  = "http://127.0.0.1:3000"
	defaultCORSOriginLoopback3001  = "http://127.0.0.1:3001"
	corsMethodGET                  = "GET"
	corsMethodOptions              = "OPTIONS"
	corsHeaderAccept               = "Accept"
	corsHeaderContentType          = "Content-Type"
	corsHeaderAuthorization        = "Authorization"
	corsHeaderContentLength        = "Content-Length"
	corsHeaderETag                 = "ETag"
)

// NetworkConfig holds the configuration for a single Ethereum network
type NetworkConfig struct {
	Name       string `mapstructure:"name" yaml:"name"`
	ChainID    int    `mapstructure:"chain_id" yaml:"chain_id"`
	RpcURL     string `mapstructure:"rpc_url" yaml:"rpc_url"`         // RPC URL is only stored in configuration, not in the database
	StartBlock string `mapstructure:"start_block" yaml:"start_block"` // "LATEST", "LATEST-1000", or specific number
	Enabled    bool   `mapstructure:"enabled" yaml:"enabled"`
	// BeaconGenesisTime is the beacon chain's genesis time in unix seconds,
	// used to derive each blob's beacon slot from its block timestamp. Only
	// needed for networks internal/beacon does not know by chain ID; when set
	// it overrides the compiled constant. Zero means "not configured".
	BeaconGenesisTime uint64 `mapstructure:"beacon_genesis_time" yaml:"beacon_genesis_time"`
	// SecondsPerSlot is the beacon chain's SECONDS_PER_SLOT. Zero means the
	// default of 12, which every supported network uses.
	SecondsPerSlot uint64 `mapstructure:"seconds_per_slot" yaml:"seconds_per_slot"`
}

// BeaconClock resolves the network's beacon slot timing from its explicit
// configuration or the compiled constants for known chain IDs. The second
// return is false when neither is available. Indexer-mode config validation
// requires it to resolve — blob rows must carry the beacon slot blob-flow
// depends on — while the API tolerates absence and omits the field.
func (n NetworkConfig) BeaconClock() (beacon.Clock, bool) {
	return beacon.ResolveClock(n.ChainID, n.BeaconGenesisTime, n.SecondsPerSlot)
}

// DatabaseConfig holds the database configuration
type DatabaseConfig struct {
	URL                string        `mapstructure:"url" yaml:"url"`
	RunMigrations      bool          `mapstructure:"run_migrations" yaml:"run_migrations"`
	SchemaWaitTimeout  time.Duration `mapstructure:"schema_wait_timeout" yaml:"schema_wait_timeout"`
	SchemaPollInterval time.Duration `mapstructure:"schema_poll_interval" yaml:"schema_poll_interval"`
	MaxOpenConns       int           `mapstructure:"max_open_conns" yaml:"max_open_conns"`
	MaxIdleConns       int           `mapstructure:"max_idle_conns" yaml:"max_idle_conns"`
	ConnMaxLifetime    time.Duration `mapstructure:"conn_max_lifetime" yaml:"conn_max_lifetime"`
	ConnMaxIdleTime    time.Duration `mapstructure:"conn_max_idle_time" yaml:"conn_max_idle_time"`
}

// ServerConfig holds the server configuration
type ServerConfig struct {
	Port                    int           `mapstructure:"port" yaml:"port"`
	DevPort                 int           `mapstructure:"dev_port" yaml:"dev_port"`
	DevMode                 bool          `mapstructure:"dev_mode" yaml:"dev_mode"`
	ReadTimeout             time.Duration `mapstructure:"read_timeout" yaml:"read_timeout"`
	WriteTimeout            time.Duration `mapstructure:"write_timeout" yaml:"write_timeout"`
	IdleTimeout             time.Duration `mapstructure:"idle_timeout" yaml:"idle_timeout"`
	DevAPIKey               string        `mapstructure:"dev_api_key" yaml:"dev_api_key"`
	ShutdownTimeout         time.Duration `mapstructure:"shutdown_timeout" yaml:"shutdown_timeout"`
	TrustedIPHeaders        []string      `mapstructure:"trusted_ip_headers" yaml:"trusted_ip_headers"`
	RateLimitRPS            float64       `mapstructure:"rate_limit_rps" yaml:"rate_limit_rps"`
	RateLimitBurst          int           `mapstructure:"rate_limit_burst" yaml:"rate_limit_burst"`
	AggregateRateLimitRPS   float64       `mapstructure:"aggregate_rate_limit_rps" yaml:"aggregate_rate_limit_rps"`
	AggregateRateLimitBurst int           `mapstructure:"aggregate_rate_limit_burst" yaml:"aggregate_rate_limit_burst"`
}

// CORSConfig holds browser cross-origin request settings for the API.
type CORSConfig struct {
	Enabled               bool     `mapstructure:"enabled" yaml:"enabled"`
	AllowedOrigins        []string `mapstructure:"allowed_origins" yaml:"allowed_origins"`
	AllowedOriginPatterns []string `mapstructure:"allowed_origin_patterns" yaml:"allowed_origin_patterns"`
	AllowAllOrigins       bool     `mapstructure:"allow_all_origins" yaml:"allow_all_origins"`
	AllowedMethods        []string `mapstructure:"allowed_methods" yaml:"allowed_methods"`
	AllowedHeaders        []string `mapstructure:"allowed_headers" yaml:"allowed_headers"`
	ExposedHeaders        []string `mapstructure:"exposed_headers" yaml:"exposed_headers"`
	AllowCredentials      bool     `mapstructure:"allow_credentials" yaml:"allow_credentials"`
	MaxAgeSeconds         int      `mapstructure:"max_age_seconds" yaml:"max_age_seconds"`
}

// LoggingConfig holds the logging configuration
type LoggingConfig struct {
	Level  string `mapstructure:"level" yaml:"level"`
	Format string `mapstructure:"format" yaml:"format"`
}

// IndexerConfig holds the indexer configuration
type IndexerConfig struct {
	Version                string        `mapstructure:"version" yaml:"version"`
	BatchSize              int           `mapstructure:"batch_size" yaml:"batch_size"`
	PollingInterval        time.Duration `mapstructure:"polling_interval" yaml:"polling_interval"`
	MempoolPollingInterval time.Duration `mapstructure:"mempool_polling_interval" yaml:"mempool_polling_interval"`
	MempoolTTL             time.Duration `mapstructure:"mempool_ttl" yaml:"mempool_ttl"`                           // max age for pending blobs before cleanup
	MempoolCleanupInterval time.Duration `mapstructure:"mempool_cleanup_interval" yaml:"mempool_cleanup_interval"` // how often to run stale pending blob cleanup
	WorkerCount            int           `mapstructure:"worker_count" yaml:"worker_count"`
	MaxBlockRetries        int           `mapstructure:"max_block_retries" yaml:"max_block_retries"`
	GapScanInterval        time.Duration `mapstructure:"gap_scan_interval" yaml:"gap_scan_interval"`
	MaxReorgDepth          int           `mapstructure:"max_reorg_depth" yaml:"max_reorg_depth"`
	// StartupGapScanBlocks is how many blocks below the persisted
	// last_indexed_block watermark are scanned for indexed_blocks gaps at
	// startup. Parallel workers commit out of order, so a crash can persist a
	// watermark above blocks that never committed; the scan re-queues them.
	// Zero or negative disables the scan.
	StartupGapScanBlocks int     `mapstructure:"startup_gap_scan_blocks" yaml:"startup_gap_scan_blocks"`
	RPCRateLimit         float64 `mapstructure:"rpc_rate_limit" yaml:"rpc_rate_limit"` // requests per second over HTTP or WebSocket; 0 = no proactive limiting
	// PriorityFeeBackfillEnabled gates the startup walk that fills execution
	// fees (max_priority_fee_per_gas, max_fee_per_gas, priority_fee_per_gas)
	// onto blob rows indexed before those columns existed. The walk refetches
	// each such block from the RPC and updates rows in place, so it is
	// resumable and never removes data; it only costs RPC calls.
	PriorityFeeBackfillEnabled bool `mapstructure:"priority_fee_backfill_enabled" yaml:"priority_fee_backfill_enabled"`
	// PriorityFeeBackfillPause is the wait between backfill windows, which
	// throttles the RPC load the walk adds alongside live indexing.
	PriorityFeeBackfillPause time.Duration `mapstructure:"priority_fee_backfill_pause" yaml:"priority_fee_backfill_pause"`
	// VersionedHashBackfillEnabled gates the startup walk that fills
	// versioned_hash onto blob rows indexed before that column existed, by
	// refetching each such block and updating rows in place.
	VersionedHashBackfillEnabled bool `mapstructure:"versioned_hash_backfill_enabled" yaml:"versioned_hash_backfill_enabled"`
	// VersionedHashBackfillPause is the wait between that walk's windows and
	// update batches, which throttles its RPC load.
	VersionedHashBackfillPause time.Duration `mapstructure:"versioned_hash_backfill_pause" yaml:"versioned_hash_backfill_pause"`
	// CandidateSnapshotMaxLag bounds how far behind the wall clock a block
	// may be for the indexer to record what its pending blob pool looked
	// like when the block arrived. Blocks older than this are indexed
	// without a snapshot (candidate_snapshot = false, NULL aggregates): the
	// pool the node holds now says nothing about the pool the builder faced
	// then, so historical catch-up must not fabricate one.
	CandidateSnapshotMaxLag time.Duration `mapstructure:"candidate_snapshot_max_lag" yaml:"candidate_snapshot_max_lag"`
	// CandidateMinAge is how long a pending blob transaction must have been
	// visible to this node before a block's builder is treated as having
	// had a chance to include it. Anything newer is classified 'too_recent'
	// instead of counting against the builder.
	CandidateMinAge time.Duration `mapstructure:"candidate_min_age" yaml:"candidate_min_age"`
	// CandidateRetention bounds how long the per-transaction candidate
	// detail (blob_inclusion_candidates) is kept. The per-block aggregates
	// on block_builders are permanent, so this only trades detail for disk.
	CandidateRetention time.Duration `mapstructure:"candidate_retention" yaml:"candidate_retention"`
	// BuilderBackfillEnabled gates the startup walk that inserts
	// block_builders rows for blocks indexed before that table existed. The
	// walk runs newest first, refetches each such block and inserts the row
	// without deleting anything, so it only costs RPC calls.
	BuilderBackfillEnabled bool `mapstructure:"builder_backfill_enabled" yaml:"builder_backfill_enabled"`
	// BuilderBackfillPause is the wait between builder backfill windows,
	// which throttles the RPC load that walk adds alongside live indexing.
	BuilderBackfillPause time.Duration `mapstructure:"builder_backfill_pause" yaml:"builder_backfill_pause"`
	// ArchiveAuditURL is a bloar follower's read API including the head to
	// audit, such as http://follower:8550/all. Every indexed blob is looked
	// up there. Empty turns the audit off.
	ArchiveAuditURL string `mapstructure:"archive_audit_url" yaml:"archive_audit_url"`
	// ArchiveAuditNetwork is the network that archive holds.
	ArchiveAuditNetwork string `mapstructure:"archive_audit_network" yaml:"archive_audit_network"`
	// ArchiveAuditPause is the wait between audit windows, which throttles
	// the load on the archive.
	ArchiveAuditPause time.Duration `mapstructure:"archive_audit_pause" yaml:"archive_audit_pause"`
}

// AttributionConfig holds dynamic attribution registry configuration.
type AttributionConfig struct {
	BlobListEnabled         bool          `mapstructure:"blob_list_enabled" yaml:"blob_list_enabled"`
	BlobListBaseURL         string        `mapstructure:"blob_list_base_url" yaml:"blob_list_base_url"`
	BlobListRefreshInterval time.Duration `mapstructure:"blob_list_refresh_interval" yaml:"blob_list_refresh_interval"`
	BlobListRequestTimeout  time.Duration `mapstructure:"blob_list_request_timeout" yaml:"blob_list_request_timeout"`
}

// WebSocketConfig holds the WebSocket configuration
type WebSocketConfig struct {
	PollInterval          time.Duration `mapstructure:"poll_interval" yaml:"poll_interval"`
	UsersThrottleInterval time.Duration `mapstructure:"users_throttle_interval" yaml:"users_throttle_interval"`
	// MaxClients caps the total number of concurrent WebSocket clients across
	// all networks. Zero or negative disables the global cap.
	MaxClients int `mapstructure:"max_clients" yaml:"max_clients"`
	// MaxConnsPerIP caps concurrent WebSocket connections from a single client
	// IP. Zero or negative disables the per-IP cap.
	MaxConnsPerIP int `mapstructure:"max_conns_per_ip" yaml:"max_conns_per_ip"`
}

// Config holds the application configuration
type Config struct {
	Database    DatabaseConfig    `mapstructure:"database" yaml:"database"`
	Server      ServerConfig      `mapstructure:"server" yaml:"server"`
	CORS        CORSConfig        `mapstructure:"cors" yaml:"cors"`
	Logging     LoggingConfig     `mapstructure:"logging" yaml:"logging"`
	Indexer     IndexerConfig     `mapstructure:"indexer" yaml:"indexer"`
	Attribution AttributionConfig `mapstructure:"attribution" yaml:"attribution"`
	WebSocket   WebSocketConfig   `mapstructure:"websocket" yaml:"websocket"`
	MCP         MCPConfig         `mapstructure:"mcp" yaml:"mcp"`
	Networks    []NetworkConfig   `mapstructure:"networks" yaml:"networks"`
}

// MCPConfig configures the permissioned Model Context Protocol endpoint the
// API server exposes for LLM clients. The endpoint is off by default and,
// when enabled, fails closed: every request must present one of the
// configured API keys, and each key may be restricted to a subset of tools.
type MCPConfig struct {
	Enabled bool `mapstructure:"enabled" yaml:"enabled"`
	// Path is where the streamable-HTTP MCP endpoint is mounted on the public
	// API listener (default /mcp).
	Path string `mapstructure:"path" yaml:"path"`
	// RateLimitRPS and RateLimitBurst bound tool calls per API key. Tool calls
	// run the same aggregate queries as the REST endpoints but bypass the
	// per-IP aggregate limiter (calls are attributed to keys, not IPs).
	RateLimitRPS   float64        `mapstructure:"rate_limit_rps" yaml:"rate_limit_rps"`
	RateLimitBurst int            `mapstructure:"rate_limit_burst" yaml:"rate_limit_burst"`
	Keys           []MCPKeyConfig `mapstructure:"keys" yaml:"keys"`
}

// MCPKeyConfig is one MCP client credential. Name labels the principal in
// logs and metrics; Key is the bearer secret; Tools optionally restricts the
// principal to an allowlist of tool names (empty grants every tool).
type MCPKeyConfig struct {
	Name  string   `mapstructure:"name" yaml:"name"`
	Key   string   `mapstructure:"key" yaml:"key"`
	Tools []string `mapstructure:"tools" yaml:"tools"`
}

// MinMCPKeyLength is the shortest accepted MCP API key. Keys are static
// bearer secrets, so short values would be guessable.
const MinMCPKeyLength = 16

// Load loads the configuration using Viper with full validation (for the indexer).
func Load() (*Config, error) {
	cfg, err := loadConfig()
	if err != nil {
		return nil, err
	}

	if err := validateConfig(cfg); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// loadConfig loads and parses config without validation.
func loadConfig() (*Config, error) {
	v := viper.New()

	// Set default values
	v.SetDefault("server.port", 8080)
	v.SetDefault("server.dev_port", 0)
	v.SetDefault("server.dev_mode", false)
	v.SetDefault("server.read_timeout", "30s")
	v.SetDefault("server.write_timeout", "30s")
	v.SetDefault("server.idle_timeout", "120s")
	v.SetDefault("server.dev_api_key", "")
	v.SetDefault("server.shutdown_timeout", "15s")
	v.SetDefault("server.trusted_ip_headers", []string{})
	v.SetDefault("server.rate_limit_rps", 100)
	v.SetDefault("server.rate_limit_burst", 200)
	v.SetDefault("server.aggregate_rate_limit_rps", 5)
	v.SetDefault("server.aggregate_rate_limit_burst", 20)
	v.SetDefault("cors.enabled", true)
	v.SetDefault("cors.allowed_origins", []string{
		defaultCORSOriginLocalhost3000,
		defaultCORSOriginLocalhost3001,
		defaultCORSOriginLoopback3000,
		defaultCORSOriginLoopback3001,
	})
	v.SetDefault("cors.allowed_origin_patterns", []string{})
	v.SetDefault("cors.allow_all_origins", false)
	v.SetDefault("cors.allowed_methods", []string{corsMethodGET, corsMethodOptions})
	v.SetDefault("cors.allowed_headers", []string{corsHeaderAccept, corsHeaderContentType, corsHeaderAuthorization})
	v.SetDefault("cors.exposed_headers", []string{corsHeaderContentLength, corsHeaderETag})
	v.SetDefault("cors.allow_credentials", false)
	v.SetDefault("cors.max_age_seconds", 86400)
	v.SetDefault("logging.level", "info")
	v.SetDefault("logging.format", "json")
	v.SetDefault("database.run_migrations", false)
	v.SetDefault("database.schema_wait_timeout", "2m")
	v.SetDefault("database.schema_poll_interval", "2s")
	v.SetDefault("database.max_open_conns", 25)
	v.SetDefault("database.max_idle_conns", 10)
	v.SetDefault("database.conn_max_lifetime", "5m")
	v.SetDefault("database.conn_max_idle_time", "1m")
	v.SetDefault("indexer.version", "v1.0.0")
	v.SetDefault("indexer.batch_size", 100)
	v.SetDefault("indexer.polling_interval", "15s")
	v.SetDefault("indexer.mempool_polling_interval", "30s")
	v.SetDefault("indexer.mempool_ttl", "30m")
	v.SetDefault("indexer.mempool_cleanup_interval", "5m")
	v.SetDefault("indexer.worker_count", 4)
	v.SetDefault("indexer.max_block_retries", 3)
	v.SetDefault("indexer.gap_scan_interval", "5m")
	v.SetDefault("indexer.max_reorg_depth", 64)
	v.SetDefault("indexer.startup_gap_scan_blocks", 10000)
	v.SetDefault("indexer.rpc_rate_limit", 0)
	v.SetDefault("indexer.priority_fee_backfill_enabled", true)
	v.SetDefault("indexer.priority_fee_backfill_pause", "250ms")
	v.SetDefault("indexer.versioned_hash_backfill_enabled", true)
	v.SetDefault("indexer.versioned_hash_backfill_pause", "250ms")
	v.SetDefault("indexer.candidate_snapshot_max_lag", "60s")
	v.SetDefault("indexer.candidate_min_age", "6s")
	v.SetDefault("indexer.candidate_retention", "168h")
	v.SetDefault("indexer.builder_backfill_enabled", true)
	v.SetDefault("indexer.builder_backfill_pause", "250ms")
	v.SetDefault("indexer.archive_audit_url", "")
	v.SetDefault("indexer.archive_audit_network", "mainnet")
	v.SetDefault("indexer.archive_audit_pause", "250ms")
	v.SetDefault("attribution.blob_list_enabled", true)
	v.SetDefault("attribution.blob_list_base_url", "https://github.com/tirante-dev/blob-list/releases/latest/download")
	v.SetDefault("attribution.blob_list_refresh_interval", "1h")
	v.SetDefault("attribution.blob_list_request_timeout", "10s")
	v.SetDefault("websocket.poll_interval", "3s")
	v.SetDefault("websocket.users_throttle_interval", "30s")
	v.SetDefault("websocket.max_clients", 10000)
	v.SetDefault("websocket.max_conns_per_ip", 32)
	v.SetDefault("mcp.enabled", false)
	v.SetDefault("mcp.path", "/mcp")
	v.SetDefault("mcp.rate_limit_rps", 5)
	v.SetDefault("mcp.rate_limit_burst", 20)
	v.SetDefault("mcp.keys", []MCPKeyConfig{})
	v.SetDefault("networks", []NetworkConfig{})

	// Configure Viper to read from config file
	v.SetConfigName("config") // name of config file (without extension)
	v.SetConfigType("yaml")   // YAML format
	v.AddConfigPath(".")      // look for config in the working directory

	// Check if CONFIG_PATH environment variable is set
	configPath := os.Getenv("CONFIG_PATH")
	if configPath != "" {
		// Use the specified config file
		logger.Info("CONFIG_PATH environment variable set", zap.String("path", configPath))

		// Check if the file exists
		if _, err := os.Stat(configPath); os.IsNotExist(err) {
			logger.Warn("Config file not found at specified path", zap.String("path", configPath))

			// List files in the directory to help debug
			dir := filepath.Dir(configPath)
			if dir == "" {
				dir = "."
			}

			logger.Debug("Listing files in directory", zap.String("directory", dir))
			files, err := os.ReadDir(dir)
			if err != nil {
				logger.Error("Error reading directory", zap.String("directory", dir), zap.Error(err))
			} else {
				fileNames := make([]string, 0, len(files))
				for _, file := range files {
					fileNames = append(fileNames, file.Name())
				}
				logger.Debug("Directory contents", zap.String("directory", dir), zap.Strings("files", fileNames))
			}
		} else {
			logger.Info("Config file found", zap.String("path", configPath))
		}

		v.SetConfigFile(configPath)
	} else {
		logger.Info("CONFIG_PATH environment variable not set, using default config file")
	}

	// Read the config file
	if err := v.ReadInConfig(); err != nil {
		// It's okay if the config file doesn't exist
		var configFileNotFoundError viper.ConfigFileNotFoundError
		if !errors.As(err, &configFileNotFoundError) {
			logger.Error("Error reading config file", zap.Error(err))
			return nil, fmt.Errorf("failed to read config file: %w", err)
		}
		logger.Warn("Config file not found, continuing with defaults and environment variables")
	} else {
		logger.Info("Successfully loaded config file", zap.String("path", v.ConfigFileUsed()))
	}

	// Set up environment variable binding
	v.AutomaticEnv()
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))

	// Special handling for sensitive information and environment variables
	// that don't match our config structure exactly

	// Database URL - direct environment variable override
	if dbURL := os.Getenv("DB_URL"); dbURL != "" {
		v.Set("database.url", dbURL)
	}

	// Server port - direct environment variable override
	if portStr := os.Getenv("PORT"); portStr != "" {
		v.Set("server.port", portStr) // Viper will handle the conversion
	}

	// Development server port - direct environment variable override
	if devPortStr := os.Getenv("DEV_PORT"); devPortStr != "" {
		v.Set("server.dev_port", devPortStr) // Viper will handle the conversion
	}

	// Development mode - direct environment variable override
	if devMode := os.Getenv("DEV_MODE"); devMode != "" {
		v.Set("server.dev_mode", strings.EqualFold(devMode, "true"))
	}

	// Development API key for privileged dev endpoints
	if devAPIKey := os.Getenv("DEV_API_KEY"); devAPIKey != "" {
		v.Set("server.dev_api_key", devAPIKey)
	}
	setEnvCSV(v, "TRUSTED_IP_HEADERS", "server.trusted_ip_headers")

	applyCORSEnvOverrides(v)
	applyMCPEnvOverrides(v)

	// Indexer version - direct environment variable override
	if version := os.Getenv("INDEXER_VERSION"); version != "" {
		v.Set("indexer.version", version)
	}

	// Log level - direct environment variable override
	if logLevel := os.Getenv("LOG_LEVEL"); logLevel != "" {
		v.Set("logging.level", logLevel)
	}

	// Handle legacy RPC_URL and START_BLOCK for backward compatibility
	networksEmpty := true
	if v.IsSet("networks") {
		networksVal := v.Get("networks")
		if networks, ok := networksVal.([]interface{}); ok {
			networksEmpty = len(networks) == 0
		}
	}

	if rpcURL := os.Getenv("RPC_URL"); rpcURL != "" && networksEmpty {
		// Create a default network if none exists
		startBlock := os.Getenv("START_BLOCK")
		if startBlock == "" {
			startBlock = "LATEST"
		}

		// Check if ETH_RPC_URL is set (newer variable name)
		if ethRPCURL := os.Getenv("ETH_RPC_URL"); ethRPCURL != "" {
			rpcURL = ethRPCURL // Prefer ETH_RPC_URL over RPC_URL
		}

		// Try to determine the network from the RPC URL
		networkName := networkMainnet
		chainID := 1

		// Check for common testnet URLs in the RPC URL
		rpcLower := strings.ToLower(rpcURL)
		switch {
		case strings.Contains(rpcLower, networkSepolia):
			networkName = networkSepolia
			chainID = 11155111
		case strings.Contains(rpcLower, "goerli"):
			networkName = "goerli"
			chainID = 5
		case strings.Contains(rpcLower, "holesky"):
			networkName = "holesky"
			chainID = 17000
		}

		// Add the network to Viper's configuration
		v.Set("networks", []map[string]interface{}{
			{
				"name":        networkName,
				"chain_id":    chainID,
				"rpc_url":     rpcURL,
				"start_block": startBlock,
				"enabled":     true,
			},
		})
	}

	// Create a config struct to unmarshal into
	var cfg Config

	// Unmarshal the configuration
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}
	cfg.CORS = normalizeCORSConfig(cfg.CORS)
	if keys, ok := os.LookupEnv("MCP_API_KEYS"); ok {
		envKeys, err := parseMCPAPIKeysEnv(keys)
		if err != nil {
			return nil, fmt.Errorf("invalid MCP_API_KEYS: %w", err)
		}
		cfg.MCP.Keys, err = mergeMCPKeys(cfg.MCP.Keys, envKeys)
		if err != nil {
			return nil, fmt.Errorf("invalid MCP_API_KEYS: %w", err)
		}
	}

	// Process network-specific environment variables
	// This needs to be done after unmarshaling because we need the network names
	for i := range cfg.Networks {
		network := &cfg.Networks[i]
		prefix := "NETWORK_" + strings.ToUpper(network.Name) + "_"

		if rpcURL := os.Getenv(prefix + "RPC_URL"); rpcURL != "" {
			network.RpcURL = rpcURL
		}

		if startBlock := os.Getenv(prefix + "START_BLOCK"); startBlock != "" {
			network.StartBlock = startBlock
		}

		if enabled := os.Getenv(prefix + "ENABLED"); enabled != "" {
			network.Enabled = strings.EqualFold(enabled, "true")
		}
	}

	// Parse duration strings into time.Duration
	var err error
	if cfg.Indexer.PollingInterval, err = parseDuration(v, "indexer.polling_interval", "polling_interval"); err != nil {
		return nil, err
	}
	if cfg.Indexer.MempoolPollingInterval, err = parseDuration(v, "indexer.mempool_polling_interval", "mempool_polling_interval"); err != nil {
		return nil, err
	}
	if cfg.Indexer.MempoolTTL, err = parseDuration(v, "indexer.mempool_ttl", "mempool_ttl"); err != nil {
		return nil, err
	}
	if cfg.Indexer.MempoolCleanupInterval, err = parseDuration(v, "indexer.mempool_cleanup_interval", "mempool_cleanup_interval"); err != nil {
		return nil, err
	}
	if cfg.Server.ShutdownTimeout, err = parseDuration(v, "server.shutdown_timeout", "shutdown_timeout"); err != nil {
		return nil, err
	}
	if cfg.Server.ReadTimeout, err = parseDuration(v, "server.read_timeout", "read_timeout"); err != nil {
		return nil, err
	}
	if cfg.Server.WriteTimeout, err = parseDuration(v, "server.write_timeout", "write_timeout"); err != nil {
		return nil, err
	}
	if cfg.Server.IdleTimeout, err = parseDuration(v, "server.idle_timeout", "idle_timeout"); err != nil {
		return nil, err
	}
	if cfg.Database.ConnMaxLifetime, err = parseDuration(v, "database.conn_max_lifetime", "conn_max_lifetime"); err != nil {
		return nil, err
	}
	if cfg.Database.ConnMaxIdleTime, err = parseDuration(v, "database.conn_max_idle_time", "conn_max_idle_time"); err != nil {
		return nil, err
	}
	if cfg.Database.SchemaWaitTimeout, err = parseDuration(v, "database.schema_wait_timeout", "schema_wait_timeout"); err != nil {
		return nil, err
	}
	if cfg.Database.SchemaPollInterval, err = parseDuration(v, "database.schema_poll_interval", "schema_poll_interval"); err != nil {
		return nil, err
	}
	if cfg.Indexer.GapScanInterval, err = parseDuration(v, "indexer.gap_scan_interval", "gap_scan_interval"); err != nil {
		return nil, err
	}
	if cfg.Indexer.PriorityFeeBackfillPause, err = parseDuration(v, "indexer.priority_fee_backfill_pause", "priority_fee_backfill_pause"); err != nil {
		return nil, err
	}
	if cfg.Indexer.VersionedHashBackfillPause, err = parseDuration(v, "indexer.versioned_hash_backfill_pause", "versioned_hash_backfill_pause"); err != nil {
		return nil, err
	}
	if cfg.Indexer.CandidateSnapshotMaxLag, err = parseDuration(v, "indexer.candidate_snapshot_max_lag", "candidate_snapshot_max_lag"); err != nil {
		return nil, err
	}
	if cfg.Indexer.CandidateMinAge, err = parseDuration(v, "indexer.candidate_min_age", "candidate_min_age"); err != nil {
		return nil, err
	}
	if cfg.Indexer.CandidateRetention, err = parseDuration(v, "indexer.candidate_retention", "candidate_retention"); err != nil {
		return nil, err
	}
	if cfg.Indexer.BuilderBackfillPause, err = parseDuration(v, "indexer.builder_backfill_pause", "builder_backfill_pause"); err != nil {
		return nil, err
	}
	if cfg.Indexer.ArchiveAuditPause, err = parseDuration(v, "indexer.archive_audit_pause", "archive_audit_pause"); err != nil {
		return nil, err
	}
	if cfg.Attribution.BlobListRefreshInterval, err = parseDuration(v, "attribution.blob_list_refresh_interval", "blob_list_refresh_interval"); err != nil {
		return nil, err
	}
	if cfg.Attribution.BlobListRequestTimeout, err = parseDuration(v, "attribution.blob_list_request_timeout", "blob_list_request_timeout"); err != nil {
		return nil, err
	}
	if cfg.WebSocket.PollInterval, err = parseDuration(v, "websocket.poll_interval", "ws_poll_interval"); err != nil {
		return nil, err
	}
	if cfg.WebSocket.UsersThrottleInterval, err = parseDuration(v, "websocket.users_throttle_interval", "ws_users_throttle_interval"); err != nil {
		return nil, err
	}

	return &cfg, nil
}

func parseDuration(v *viper.Viper, key, label string) (time.Duration, error) {
	duration, err := time.ParseDuration(v.GetString(key))
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", label, err)
	}
	return duration, nil
}

func applyCORSEnvOverrides(v *viper.Viper) {
	setEnvValue(v, "CORS_ENABLED", "cors.enabled")
	setEnvCSV(v, "CORS_ALLOWED_ORIGINS", "cors.allowed_origins")
	setEnvCSV(v, "CORS_ALLOWED_ORIGIN_PATTERNS", "cors.allowed_origin_patterns")
	setEnvValue(v, "CORS_ALLOW_ALL_ORIGINS", "cors.allow_all_origins")
	setEnvCSV(v, "CORS_ALLOWED_METHODS", "cors.allowed_methods")
	setEnvCSV(v, "CORS_ALLOWED_HEADERS", "cors.allowed_headers")
	setEnvCSV(v, "CORS_EXPOSED_HEADERS", "cors.exposed_headers")
	setEnvValue(v, "CORS_ALLOW_CREDENTIALS", "cors.allow_credentials")
	setEnvValue(v, "CORS_MAX_AGE_SECONDS", "cors.max_age_seconds")
}

func setEnvValue(v *viper.Viper, envName, key string) {
	if value, ok := os.LookupEnv(envName); ok {
		v.Set(key, value)
	}
}

func setEnvCSV(v *viper.Viper, envName, key string) {
	if value, ok := os.LookupEnv(envName); ok {
		v.Set(key, parseCommaSeparatedList(value))
	}
}

func parseCommaSeparatedList(value string) []string {
	parts := strings.Split(value, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			values = append(values, part)
		}
	}
	return values
}

// applyMCPEnvOverrides maps the scalar MCP env vars onto config keys. The
// key list itself is merged after unmarshaling (see mergeMCPKeys) because
// Viper cannot layer a list of structs from a single env var.
func applyMCPEnvOverrides(v *viper.Viper) {
	setEnvValue(v, "MCP_ENABLED", "mcp.enabled")
	setEnvValue(v, "MCP_PATH", "mcp.path")
	setEnvValue(v, "MCP_RATE_LIMIT_RPS", "mcp.rate_limit_rps")
	setEnvValue(v, "MCP_RATE_LIMIT_BURST", "mcp.rate_limit_burst")
}

// parseMCPAPIKeysEnv parses MCP_API_KEYS, a comma-separated list of
// "name:secret" or "name:secret:tool1|tool2" entries. Malformed entries are
// an error rather than being dropped: a silently ignored credential would
// surface only as an unexplained 401. Secrets therefore cannot contain ':'
// or ','; use the YAML form for those.
func parseMCPAPIKeysEnv(value string) ([]MCPKeyConfig, error) {
	entries := parseCommaSeparatedList(value)
	keys := make([]MCPKeyConfig, 0, len(entries))
	for _, entry := range entries {
		parts := strings.SplitN(entry, ":", 3)
		if len(parts) < 2 {
			return nil, fmt.Errorf("entry %q is not of the form name:secret", entry)
		}
		key := MCPKeyConfig{Name: strings.TrimSpace(parts[0]), Key: strings.TrimSpace(parts[1])}
		if key.Name == "" || key.Key == "" {
			return nil, fmt.Errorf("entry %q has an empty name or secret", entry)
		}
		if len(parts) == 3 {
			key.Tools = normalizeStringList(strings.Split(parts[2], "|"))
			// A trailing ":" reads as an intended-but-empty allowlist. Empty
			// means "every tool", so accepting it silently would widen access
			// on a typo.
			if len(key.Tools) == 0 {
				return nil, fmt.Errorf("entry %q has an empty tool list; omit the trailing \":\" to grant every tool", entry)
			}
		}
		keys = append(keys, key)
	}
	return keys, nil
}

// mergeMCPKeys layers env-supplied secrets over the YAML key list. The YAML
// (and hence the Helm ConfigMap) owns the permission model; the env var (a
// Secret) supplies credentials only. So when YAML declares any keys, every
// env entry must name one of them, may only fill in its secret, and may not
// carry a tool allowlist. When YAML declares no keys at all, the env var is
// the whole configuration and its entries (tools included) are taken as-is.
func mergeMCPKeys(base, overrides []MCPKeyConfig) ([]MCPKeyConfig, error) {
	if len(base) == 0 {
		return overrides, nil
	}
	merged := make([]MCPKeyConfig, len(base))
	copy(merged, base)
	for _, override := range overrides {
		if len(override.Tools) > 0 {
			return nil, fmt.Errorf("key %q: tool allowlists must be set in mcp.keys, not MCP_API_KEYS", override.Name)
		}
		matched := false
		for i := range merged {
			if merged[i].Name == override.Name {
				merged[i].Key = override.Key
				matched = true
				break
			}
		}
		if !matched {
			return nil, fmt.Errorf("key %q is not declared in mcp.keys; MCP_API_KEYS may only supply secrets for declared keys", override.Name)
		}
	}
	return merged, nil
}

// mcpPathPattern accepts a clean literal path: no chi route metacharacters
// ({}, *), no whitespace, no query or fragment syntax, no empty segments.
var mcpPathPattern = regexp.MustCompile(`^(/[A-Za-z0-9._~-]+)+$`)

// mcpReservedPaths are served by the API's own mux or routers and would be
// shadowed by (or shadow) an MCP endpoint mounted there.
var mcpReservedPaths = []string{"/api", "/metrics", "/swagger", "/asyncapi.yaml"}

// MaxMCPRateLimitRPS bounds mcp.rate_limit_rps; values past this (and NaN or
// infinity, which slip past a plain <= 0 check) would disable the limiter.
const MaxMCPRateLimitRPS = 10000

// MaxMCPPathLength bounds mcp.path so a pathological mount point cannot be
// configured.
const MaxMCPPathLength = 512

// validateMCPConfig fails closed: an enabled MCP endpoint must have at least
// one well-formed, unique, sufficiently long key.
func validateMCPConfig(cfg *Config) error {
	if !cfg.MCP.Enabled {
		return nil
	}
	return ValidateMCP(&cfg.MCP)
}

// ValidateMCP checks and normalizes an MCP configuration in place (names,
// secrets and tool lists are trimmed). It is exported so the MCP server
// package enforces exactly these rules for programmatic callers, rather than
// trusting that config loading already ran. Tool names are checked separately
// by that package, which owns the catalog.
func ValidateMCP(mcp *MCPConfig) error {
	if len(mcp.Path) > MaxMCPPathLength {
		return fmt.Errorf("mcp.path must be at most %d characters", MaxMCPPathLength)
	}
	if !mcpPathPattern.MatchString(mcp.Path) {
		return fmt.Errorf("mcp.path must be a literal absolute path such as /mcp (got %q)", mcp.Path)
	}
	// The pattern allows "." and ".." as segments, but net/http's ServeMux
	// canonicalizes the request path before routing, so a non-canonical mount
	// point silently redirects elsewhere (/x/../metrics lands on /metrics).
	if path.Clean(mcp.Path) != mcp.Path {
		return fmt.Errorf("mcp.path must be canonical (no . or .. segments); %q resolves to %q", mcp.Path, path.Clean(mcp.Path))
	}
	for _, reserved := range mcpReservedPaths {
		if mcp.Path == reserved || strings.HasPrefix(mcp.Path, reserved+"/") {
			return fmt.Errorf("mcp.path %q collides with the reserved route %s", mcp.Path, reserved)
		}
	}
	if math.IsNaN(mcp.RateLimitRPS) || math.IsInf(mcp.RateLimitRPS, 0) || mcp.RateLimitRPS <= 0 || mcp.RateLimitRPS > MaxMCPRateLimitRPS {
		return fmt.Errorf("mcp.rate_limit_rps must be a finite number in (0, %d]", MaxMCPRateLimitRPS)
	}
	if mcp.RateLimitBurst <= 0 || mcp.RateLimitBurst > MaxMCPRateLimitRPS {
		return fmt.Errorf("mcp.rate_limit_burst must be in [1, %d]", MaxMCPRateLimitRPS)
	}
	if len(mcp.Keys) == 0 {
		return fmt.Errorf("mcp.keys must contain at least one key when mcp.enabled is true (otherwise no client could authenticate); set MCP_API_KEYS or mcp.keys")
	}
	names := make(map[string]struct{}, len(mcp.Keys))
	secrets := make(map[string]struct{}, len(mcp.Keys))
	for i := range mcp.Keys {
		key := &mcp.Keys[i]
		key.Name = strings.TrimSpace(key.Name)
		key.Key = strings.TrimSpace(key.Key)
		key.Tools = normalizeStringList(key.Tools)
		if key.Name == "" {
			return fmt.Errorf("mcp.keys[%d] is missing a name", i)
		}
		if _, dup := names[key.Name]; dup {
			return fmt.Errorf("mcp.keys has duplicate name %q", key.Name)
		}
		names[key.Name] = struct{}{}
		if key.Key == "" {
			return fmt.Errorf("mcp key %q has no secret; set it in mcp.keys or via MCP_API_KEYS=%s:<secret>", key.Name, key.Name)
		}
		if len(key.Key) < MinMCPKeyLength {
			return fmt.Errorf("mcp key %q is shorter than %d characters", key.Name, MinMCPKeyLength)
		}
		if _, dup := secrets[key.Key]; dup {
			return fmt.Errorf("mcp key %q reuses another key's secret", key.Name)
		}
		secrets[key.Key] = struct{}{}
	}
	return nil
}

func normalizeCORSConfig(cfg CORSConfig) CORSConfig {
	cfg.AllowedOrigins = normalizeStringList(cfg.AllowedOrigins)
	cfg.AllowedOriginPatterns = normalizeStringList(cfg.AllowedOriginPatterns)
	cfg.AllowedMethods = normalizeStringList(cfg.AllowedMethods)
	cfg.AllowedHeaders = normalizeStringList(cfg.AllowedHeaders)
	cfg.ExposedHeaders = normalizeStringList(cfg.ExposedHeaders)
	return cfg
}

func normalizeStringList(values []string) []string {
	normalized := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" {
			normalized = append(normalized, value)
		}
	}
	return normalized
}

// LoadForAPI loads configuration with relaxed validation (no RPC URL requirement).
func LoadForAPI() (*Config, error) {
	cfg, err := loadConfig()
	if err != nil {
		return nil, err
	}

	if err := ValidateForAPI(cfg); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

// validateConfig validates the configuration with full checks (used by indexer).
func validateConfig(cfg *Config) error {
	return validateConfigWithOptions(cfg, true)
}

// ValidateForAPI validates config for the API binary (RPC URLs not required).
func ValidateForAPI(cfg *Config) error {
	return validateConfigWithOptions(cfg, false)
}

// validateConfigWithOptions validates config. When requireRPC is true, each
// network must have an RPC URL and start block (indexer mode).
func validateConfigWithOptions(cfg *Config, requireRPC bool) error {
	logger.Info("Validating configuration")

	if err := validateServerPorts(cfg); err != nil {
		return err
	}
	if err := validateDevAuth(cfg); err != nil {
		return err
	}
	if err := validateCORSConfig(cfg); err != nil {
		return err
	}
	// The MCP endpoint is served only by the API binary, and its secrets are
	// injected only into the API pods; the indexer shares the ConfigMap (so it
	// sees mcp.enabled and the key names) but never the secret. Validating
	// here in indexer mode would crash-loop the indexer.
	if !requireRPC {
		if err := validateMCPConfig(cfg); err != nil {
			return err
		}
	}

	// Validate database URL
	if cfg.Database.URL == "" {
		if os.Getenv("DB_URL") == "" {
			logger.Error("Database URL is required", zap.String("hint", "set DB_URL environment variable or add database.url to config file"))
			return fmt.Errorf("database URL is required - set DB_URL environment variable or add database.url to config file")
		}
		logger.Warn("Database URL is not set in config, but DB_URL environment variable is set")
		cfg.Database.URL = os.Getenv("DB_URL")
	}

	logger.Debug("Database URL configured", zap.String("url", maskConnectionString(cfg.Database.URL)))
	if err := validateDatabaseSSLMode(cfg); err != nil {
		return err
	}

	// Validate networks
	if len(cfg.Networks) == 0 {
		logger.Error("At least one network configuration is required")
		return fmt.Errorf("at least one network configuration is required")
	}
	logger.Info("Networks found in configuration", zap.Int("count", len(cfg.Networks)))

	for i, network := range cfg.Networks {
		logger.Debug("Validating network", zap.Int("index", i+1), zap.String("name", network.Name))

		if network.Name == "" {
			logger.Error("Network is missing a name", zap.Int("index", i+1))
			return fmt.Errorf("network #%d is missing a name", i+1)
		}

		if network.ChainID <= 0 {
			logger.Error("Network has invalid chain ID", zap.String("network", network.Name), zap.Int("chain_id", network.ChainID))
			return fmt.Errorf("network '%s' has an invalid chain ID: %d", network.Name, network.ChainID)
		}
		logger.Debug("Network chain id", zap.String("network", network.Name), zap.Int("chain_id", network.ChainID))

		if requireRPC {
			if network.RpcURL == "" {
				logger.Error("Network is missing an RPC URL", zap.String("network", network.Name))
				return fmt.Errorf("network '%s' is missing an RPC URL", network.Name)
			}
			logger.Debug("Network RPC URL configured", zap.String("network", network.Name), zap.String("rpc_url", maskURL(network.RpcURL)))

			if network.StartBlock == "" {
				logger.Error("Network is missing a start block", zap.String("network", network.Name))
				return fmt.Errorf("network '%s' is missing a start block", network.Name)
			}
			logger.Debug("Network start block configured", zap.String("network", network.Name), zap.String("start_block", network.StartBlock))

			// Indexed blob rows must carry the beacon slot (blob-flow keys its
			// BlobArchive reads on it), so a network whose slot derivation is
			// impossible fails fast here instead of silently indexing rows
			// with the field omitted.
			if _, ok := network.BeaconClock(); !ok {
				logger.Error("Network has no beacon genesis time",
					zap.String("network", network.Name),
					zap.Int("chain_id", network.ChainID))
				return fmt.Errorf("network '%s' (chain ID %d) has no beacon genesis time to derive blob slots from - set beacon_genesis_time (unix seconds, plus seconds_per_slot if not 12) in the network config", network.Name, network.ChainID)
			}
		}

		logger.Debug("Network enabled status", zap.String("network", network.Name), zap.Bool("enabled", network.Enabled))
	}

	logger.Info("Configuration validation successful")
	return nil
}

func validateCORSConfig(cfg *Config) error {
	if cfg.CORS.MaxAgeSeconds < 0 {
		return fmt.Errorf("cors.max_age_seconds must be greater than or equal to 0")
	}

	// Reflecting an arbitrary Origin while also sending
	// Access-Control-Allow-Credentials: true lets any site read credentialed
	// responses. The middleware reflects the request Origin for allow-all, so
	// this combination is forbidden. A literal "*" in allowed_origins is treated
	// as allow-all by the middleware, so it is rejected here too.
	if cfg.CORS.AllowCredentials && corsAllowsAllOrigins(cfg.CORS) {
		return fmt.Errorf("cors.allow_credentials cannot be combined with allow-all origins (cors.allow_all_origins, or \"*\" in cors.allowed_origins or cors.allowed_origin_patterns)")
	}
	return nil
}

// corsAllowsAllOrigins reports whether the CORS config grants every origin —
// via the allow_all_origins flag, or a literal "*" entry in allowed_origins, or
// a literal "*" in allowed_origin_patterns. The middleware promotes all three to
// allow-all (wildcardMatch treats "*" as match-all).
func corsAllowsAllOrigins(cfg CORSConfig) bool {
	if cfg.AllowAllOrigins {
		return true
	}
	for _, origin := range cfg.AllowedOrigins {
		if strings.TrimSpace(origin) == "*" {
			return true
		}
	}
	for _, pattern := range cfg.AllowedOriginPatterns {
		if strings.TrimSpace(pattern) == "*" {
			return true
		}
	}
	return false
}

// validateDevAuth fails closed when development endpoints are enabled without
// an API key. Otherwise dev_mode=true would expose /dev/* (metrics, logs,
// arbitrary queries) to the world, since DevAPIKeyMiddleware passes requests
// through unauthenticated when no key is configured.
func validateDevAuth(cfg *Config) error {
	// Require a key whenever dev mode is on. A dedicated dev_port does NOT make
	// the dev routes private — cmd/api binds it on all interfaces — so isolating
	// them on their own listener is not sufficient. Without a key,
	// DevAPIKeyMiddleware passes requests through unauthenticated, leaving /dev/*
	// (metrics, logs, arbitrary queries) world-readable.
	if cfg.Server.DevMode && strings.TrimSpace(cfg.Server.DevAPIKey) == "" {
		return fmt.Errorf("server.dev_api_key is required when server.dev_mode is true (otherwise /dev/* metrics, logs, and queries are world-readable)")
	}
	return nil
}

func validateServerPorts(cfg *Config) error {
	if cfg.Server.DevPort < 0 || cfg.Server.DevPort > 65535 {
		return fmt.Errorf("server.dev_port must be between 0 and 65535")
	}

	if cfg.Server.DevPort != 0 && cfg.Server.DevPort == cfg.Server.Port {
		return fmt.Errorf("server.dev_port must differ from server.port")
	}

	return nil
}

func validateDatabaseSSLMode(cfg *Config) error {
	dbURL, err := url.Parse(cfg.Database.URL)
	if err != nil {
		return fmt.Errorf("invalid database URL: %w", err)
	}

	sslMode := strings.ToLower(strings.TrimSpace(dbURL.Query().Get("sslmode")))
	if sslMode == "disable" && !cfg.Server.DevMode {
		return fmt.Errorf("database URL uses sslmode=disable while server.dev_mode=false")
	}

	if sslMode == "disable" && cfg.Server.DevMode {
		logger.Warn("Database TLS is disabled because dev mode is enabled")
	}

	return nil
}

// maskConnectionString masks a database connection string for security
func maskConnectionString(_ string) string {
	// Simple masking for now - in a real app you might want to parse the URL properly
	return maskedValue
}

// maskURL masks a URL for security
func maskURL(_ string) string {
	// Simple masking for now - in a real app you might want to parse the URL properly
	return maskedValue
}

// GetEnabledNetworks returns a slice of enabled network configurations
func (c *Config) GetEnabledNetworks() []NetworkConfig {
	var enabled []NetworkConfig
	for _, network := range c.Networks {
		if network.Enabled {
			enabled = append(enabled, network)
		}
	}
	return enabled
}

// GetNetworkByChainID returns a network configuration by chain ID
func (c *Config) GetNetworkByChainID(chainID int) (NetworkConfig, bool) {
	for _, network := range c.Networks {
		if network.ChainID == chainID {
			return network, true
		}
	}
	return NetworkConfig{}, false
}

// GetNetworkByName returns a network configuration by name
func (c *Config) GetNetworkByName(name string) (NetworkConfig, bool) {
	for _, network := range c.Networks {
		if network.Name == name {
			return network, true
		}
	}
	return NetworkConfig{}, false
}

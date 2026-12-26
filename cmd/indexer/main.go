package main

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/bootstrap"
	"github.com/a-thomas-22/blob-indexer-api/internal/config"
	"github.com/a-thomas-22/blob-indexer-api/internal/ethereum"
	"github.com/a-thomas-22/blob-indexer-api/internal/indexer"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

// version is set at build time via -ldflags.
var version = "dev"

func main() {
	os.Exit(run())
}

func run() int {
	logger.Initialize()
	defer func() { _ = logger.Sync() }()

	logger.Info("Starting blob-indexer", zap.String("version", version))

	resources, err := bootstrap.InitializeApp(config.Load)
	if err != nil {
		logger.Fatal("Failed to initialize application", zap.Error(err))
	}
	cfg := resources.Config
	database := resources.Database
	ctx := resources.Ctx
	cancel := resources.Cancel
	logger.InitializeWithConfig(cfg.Logging.Level, cfg.Logging.Format)
	defer cancel()
	defer func() {
		if err := database.Close(); err != nil {
			logger.Warn("Database close returned error", zap.Error(err))
		}
	}()

	enabledNetworks := cfg.GetEnabledNetworks()
	if len(enabledNetworks) == 0 {
		logger.Fatal("No enabled networks found in configuration")
	}

	indexers := make([]*indexer.Indexer, 0, len(enabledNetworks))
	for _, network := range enabledNetworks {
		// Always enable 429 retry handling; proactive rate limiting is
		// controlled by cfg.Indexer.RPCRateLimit (0 = disabled).
		ethClient, err := ethereum.NewClient(network.RpcURL,
			ethereum.WithRateLimit(ethereum.RateLimitConfig{
				RequestsPerSecond: cfg.Indexer.RPCRateLimit,
				MaxRetries:        3,
				InitialBackoff:    time.Second,
			}))
		if err != nil {
			logger.Fatal("Failed to initialize Ethereum client",
				zap.String("network", network.Name),
				zap.Error(err))
		}
		if err := validateRPCChainID(ctx, ethClient, network); err != nil {
			logger.Fatal("Ethereum RPC chain ID validation failed",
				zap.String("network", network.Name),
				zap.Error(err))
		}

		idx := indexer.New(ctx, database, ethClient, cfg, network)
		indexers = append(indexers, idx)

		logger.Info("Starting indexer", zap.String("network", network.Name))
		if err := idx.Start(); err != nil {
			logger.Error("Indexer failed to start",
				zap.String("network", network.Name),
				zap.Error(err))
			// The failed one too: Start can fail after it began background work.
			for _, created := range indexers {
				created.Stop()
			}
			return 1
		}
	}

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt, syscall.SIGTERM)

	select {
	case <-shutdown:
		logger.Info("Shutdown signal received")
	case <-ctx.Done():
		logger.Info("Context canceled")
	}

	for _, idx := range indexers {
		idx.Stop()
	}

	logger.Info("Indexer shutdown complete")
	return 0
}

func validateRPCChainID(ctx context.Context, ethClient *ethereum.Client, network config.NetworkConfig) error {
	actual, err := ethClient.GetChainID(ctx)
	if err != nil {
		return err
	}

	expected := big.NewInt(int64(network.ChainID))
	if actual.Cmp(expected) != 0 {
		return fmt.Errorf("configured chain ID %d does not match RPC chain ID %s", network.ChainID, actual.String())
	}
	return nil
}

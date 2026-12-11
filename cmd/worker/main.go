package main

import (
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/coinbase/chainstorage/internal/aws"
	"github.com/coinbase/chainstorage/internal/blockchain"
	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/config"
	"github.com/coinbase/chainstorage/internal/dlq"
	"github.com/coinbase/chainstorage/internal/gateway"
	"github.com/coinbase/chainstorage/internal/s3"
	"github.com/coinbase/chainstorage/internal/storage"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage/downloader"
	"github.com/coinbase/chainstorage/internal/tally"
	"github.com/coinbase/chainstorage/internal/tracer"
	"github.com/coinbase/chainstorage/internal/utils/fxparams"
	"github.com/coinbase/chainstorage/internal/workflow"
	"github.com/coinbase/chainstorage/sdk/services"
)

// forcedExitDelay bounds a shutdown this process started itself. No kubelet
// kill follows a self-initiated stop, so a stop hook that hangs would leave the
// pod Ready with nothing polling.
const forcedExitDelay = 2 * time.Minute

func main() {
	os.Exit(run())
}

func run() int {
	var workerFailed atomic.Bool
	manager := startManager(shutdownOnWorkerFatalError(&workerFailed, forcedExitDelay, func() { os.Exit(1) }))
	manager.WaitForInterrupt()
	if workerFailed.Load() {
		return 1
	}
	return 0
}

// shutdownOnWorkerFatalError ends the process once a Temporal worker has
// stopped for good, so Kubernetes restarts the pod instead of leaving it Ready
// with a task list nobody serves. It goes through the manager, not os.Exit, so
// the workers of the other task lists are stopped with their stop timeout too.
func shutdownOnWorkerFatalError(failed *atomic.Bool, forcedExitDelay time.Duration, forceExit func()) fx.Option {
	return fx.Provide(func(manager services.SystemManager) cadence.WorkerFatalErrorHandler {
		var once sync.Once
		return func(string, error) {
			failed.Store(true)
			once.Do(func() {
				time.AfterFunc(forcedExitDelay, func() {
					manager.Logger().Error(
						"worker did not shut down in time after a fatal error; forcing exit",
						zap.Duration("waited", forcedExitDelay),
					)
					forceExit()
				})
				manager.Shutdown()
			})
		}
	})
}

func startManager(opts ...fx.Option) services.SystemManager {
	manager := services.NewManager()
	ctx := manager.Context()
	logger := manager.Logger()

	opts = append(
		opts,
		aws.Module,
		blockchain.Module,
		gateway.Module,
		cadence.Module,
		config.Module,
		dlq.Module,
		fxparams.Module,
		s3.Module,
		storage.Module,
		tally.Module,
		tracer.Module,
		workflow.Module,
		downloader.Module,
		fx.NopLogger,
		fx.Provide(func() services.SystemManager { return manager }),
		fx.Provide(func() *zap.Logger { return logger }),
		fx.Invoke(workflow.NewManager),
	)

	app := fx.New(opts...)

	if err := app.Start(ctx); err != nil {
		logger.Fatal("failed to start app", zap.Error(err))
	}
	manager.AddPreShutdownHook(func() {
		logger.Info("shutting down worker")
		if err := app.Stop(ctx); err != nil {
			logger.Error("failed to stop app", zap.Error(err))
		}
	})

	logger.Info("started worker")
	return manager
}

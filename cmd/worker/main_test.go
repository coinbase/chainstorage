package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
	"go.uber.org/fx"
	"go.uber.org/zap"

	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/config"
	"github.com/coinbase/chainstorage/internal/utils/testapp"
	"github.com/coinbase/chainstorage/sdk/services"
)

type WorkerTestSuite struct {
	testsuite.WorkflowTestSuite
	t *testing.T
}

func (s WorkerTestSuite) T() *testing.T {
	return s.t
}

func TestIntegrationWorker(t *testing.T) {
	testapp.TestAllConfigs(t, func(t *testing.T, cfg *config.Config) {
		if !cfg.IsFunctionalTest() {
			t.Skip()
		}

		if cfg.Env() != config.EnvDevelopment {
			// Only connect to the dependencies in the development environment, because the cadence cluster is
			// unavailable in the local environment and inaccessible in the production environment.
			return
		}

		ts := &WorkerTestSuite{t: t}
		env := cadence.NewTestEnv(ts)
		manager := startManager(
			config.WithCustomConfig(cfg),
			cadence.WithTestEnv(env),
		)

		time.Sleep(100 * time.Millisecond)
		manager.Shutdown()
		manager.WaitForInterrupt()
	})
}

type shutdownCountingManager struct {
	services.SystemManager
	shutdowns int
}

func (m *shutdownCountingManager) Shutdown() {
	m.shutdowns++
}

func (m *shutdownCountingManager) Logger() *zap.Logger {
	return zap.NewNop()
}

func newWorkerFatalErrorHandler(
	t *testing.T,
	manager services.SystemManager,
	failed *atomic.Bool,
	forcedExitDelay time.Duration,
	forceExit func(),
) cadence.WorkerFatalErrorHandler {
	var handler cadence.WorkerFatalErrorHandler
	app := fx.New(
		fx.NopLogger,
		fx.Provide(func() services.SystemManager { return manager }),
		shutdownOnWorkerFatalError(failed, forcedExitDelay, forceExit),
		fx.Populate(&handler),
	)
	require.NoError(t, app.Err())
	return handler
}

func TestShutdownOnWorkerFatalError(t *testing.T) {
	require := require.New(t)

	manager := &shutdownCountingManager{}
	var failed atomic.Bool
	handler := newWorkerFatalErrorHandler(t, manager, &failed, time.Hour, func() {
		t.Error("forced an exit before the delay")
	})
	require.False(failed.Load())
	require.Zero(manager.shutdowns)

	// Every task list of the process can fail on the same cause.
	handler("default", errors.New("namespace not found"))
	handler("single_block_retention", errors.New("namespace not found"))

	require.True(failed.Load())
	require.Equal(1, manager.shutdowns)
}

func TestShutdownOnWorkerFatalErrorForcesExitWhenShutdownHangs(t *testing.T) {
	manager := &shutdownCountingManager{}
	var failed atomic.Bool
	forced := make(chan struct{})
	handler := newWorkerFatalErrorHandler(t, manager, &failed, 10*time.Millisecond, func() {
		close(forced)
	})

	handler("single_block_retention", errors.New("namespace not found"))

	select {
	case <-forced:
	case <-time.After(5 * time.Second):
		t.Fatal("no forced exit after the delay")
	}
}

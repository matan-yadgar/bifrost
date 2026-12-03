package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/matan-yadgar/bifrost/internal/bridge"
	"github.com/matan-yadgar/bifrost/internal/config"
	githubapi "github.com/matan-yadgar/bifrost/internal/github"
	"github.com/matan-yadgar/bifrost/internal/harness"
	"github.com/matan-yadgar/bifrost/internal/instance"
	"github.com/matan-yadgar/bifrost/internal/logfile"
	"github.com/matan-yadgar/bifrost/internal/prmanager"
)

var errRestartRequested = errors.New("restart requested")

func main() {
	defaultConfig, err := config.DefaultPath()
	if err != nil {
		log.Fatal(err)
	}
	configPath := flag.String("config", defaultConfig, "path to bifrost JSON config")
	runOnce := flag.Bool("once", false, "poll once and exit")
	serveUI := flag.Bool("ui", false, "serve the local Bifrost control UI")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *serveUI && *runOnce {
		log.Fatal("-ui and -once cannot be used together")
	}
	if *serveUI {
		err = runUI(ctx, *configPath, os.Stderr)
	} else {
		err = runDaemon(ctx, *configPath, *runOnce, os.Stderr)
	}
	if errors.Is(err, errRestartRequested) {
		if err := restartUI(*configPath); err != nil {
			log.Fatal(err)
		}
		return
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func restartUI(configPath string) error {
	executablePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("get Bifrost executable path for restart: %w", err)
	}
	return syscall.Exec(executablePath, restartUIArguments(executablePath, configPath), os.Environ())
}

func restartUIArguments(executablePath, configPath string) []string {
	return []string{executablePath, "-config", configPath, "-ui"}
}

func runDaemon(ctx context.Context, configPath string, runOnce bool, terminal io.Writer) error {
	runtimeConfig, err := config.Load(configPath)
	if err != nil {
		return err
	}
	logger, persistentLog, err := newPersistentLogger(runtimeConfig.LogDirectory, terminal)
	if err != nil {
		return err
	}
	defer func() {
		if err := persistentLog.Close(); err != nil {
			_, _ = fmt.Fprintf(terminal, "close log file: %v\n", err)
		}
	}()
	return runPoller(ctx, runtimeConfig, runOnce, logger, newPRManager(runtimeConfig, logger), nil, nil)
}

func newPRManager(runtimeConfig config.Runtime, logger *log.Logger) *prmanager.Manager {
	repositories := make([]prmanager.Repository, 0, len(runtimeConfig.Repositories))
	for _, repository := range runtimeConfig.Repositories {
		repositories = append(repositories, prmanager.Repository{Name: repository.Name, WorkingDirectory: repository.WorkingDirectory})
	}
	return prmanager.New(prmanager.Settings{
		Enabled:        runtimeConfig.PRManager.Enabled,
		AutoReply:      runtimeConfig.PRManager.AutoReply,
		UserTokenEnv:   runtimeConfig.PRManager.UserTokenEnv,
		Conversation:   runtimeConfig.PRManager.Conversation,
		BotID:          runtimeConfig.PRManager.BotID,
		TemplateTaskID: runtimeConfig.PRManager.TemplateTaskID,
	}, repositories, runtimeConfig.DispatchTimeout, logger)
}

func runPoller(ctx context.Context, runtimeConfig config.Runtime, runOnce bool, logger *log.Logger, manager *prmanager.Manager, reviewComments *reviewCommentsControl, ciMonitoring *ciMonitoringControl) error {
	environment := withoutPRManagerTokens(githubapi.WithoutAuthTokens(os.Environ()), runtimeConfig.PRManager)
	agentHarness, err := harness.New(runtimeConfig.Harness.Type, runtimeConfig.Harness.Command, runtimeConfig.Harness.Args, environment)
	if err != nil {
		return err
	}
	instanceLock, err := instance.Acquire(runtimeConfig.StateFile)
	if err != nil {
		return err
	}
	defer func() {
		if err := instanceLock.Close(); err != nil {
			logger.Printf("release instance lock: %v", err)
		}
	}()
	token, err := githubapi.AuthToken(ctx)
	if err != nil {
		return err
	}
	githubClient := githubapi.NewClient(token)
	repositories := make([]bridge.Repository, 0, len(runtimeConfig.Repositories))
	for _, repository := range runtimeConfig.Repositories {
		repositories = append(repositories, bridge.Repository{
			Name: repository.Name, Authors: repository.Authors, WorkingDirectory: repository.WorkingDirectory,
		})
	}
	monitor := bridge.New(githubClient, agentHarness, repositories, runtimeConfig.StateFile, runtimeConfig.DispatchTimeout, runtimeConfig.MonitorCI, logger)
	if reviewComments != nil {
		reviewComments.attach(monitor)
		defer reviewComments.detach(monitor)
	}
	if ciMonitoring != nil {
		ciMonitoring.attach(monitor)
		defer ciMonitoring.detach(monitor)
	}
	if !runOnce && manager != nil {
		if err := manager.Start(ctx, githubClient, agentHarness, monitor); err != nil {
			logger.Printf("PR Manager listener unavailable: %v", err)
		}
		defer manager.Stop()
	}

	poll := func() (bridge.CycleResult, error) {
		started := time.Now()
		result, err := monitor.RunOnce(ctx)
		if !runOnce && manager != nil {
			err = errors.Join(err, manager.Poll(ctx))
		}
		logger.Printf("poll completed: prs=%d threads=%d dispatches=%d deferred_prs=%d deferred_threads=%d duration=%s", result.PullRequests, result.Threads, result.Dispatches, result.Deferred, result.DeferredThreads, time.Since(started).Round(time.Millisecond))
		return result, err
	}
	if runOnce {
		result, err := poll()
		if err != nil {
			return err
		}
		if err := incompleteDeliveryError(result); err != nil {
			return err
		}
		return nil
	}

	logger.Printf("bifrost started: interval=%s dispatch_timeout=%s harness=%s log_directory=%s", runtimeConfig.PollInterval, runtimeConfig.DispatchTimeout, agentHarness.Name(), runtimeConfig.LogDirectory)
	if _, err := poll(); err != nil {
		logger.Printf("poll failed: %v", err)
	}
	ticker := time.NewTicker(runtimeConfig.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			logger.Print("bifrost stopped")
			return nil
		case <-ticker.C:
			if _, err := poll(); err != nil {
				logger.Printf("poll failed: %v", err)
			}
		}
	}
}

func withoutPRManagerTokens(environment []string, settings config.PRManager) []string {
	filtered := make([]string, 0, len(environment))
	for _, value := range environment {
		name, _, _ := strings.Cut(value, "=")
		if name != settings.UserTokenEnv {
			filtered = append(filtered, value)
		}
	}
	return filtered
}

func newPersistentLogger(directory string, terminal io.Writer) (*log.Logger, io.WriteCloser, error) {
	persistentLog, err := logfile.New(directory)
	if err != nil {
		return nil, nil, err
	}
	return log.New(logfile.NewOutput(terminal, persistentLog), "", log.LstdFlags), persistentLog, nil
}

func incompleteDeliveryError(result bridge.CycleResult) error {
	if result.Deferred == 0 && result.DeferredThreads == 0 {
		return nil
	}
	return fmt.Errorf("incomplete delivery: %d pull requests and %d review threads were deferred", result.Deferred, result.DeferredThreads)
}

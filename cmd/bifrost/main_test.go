package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matan-yadgar/bifrost/internal/bridge"
	"github.com/matan-yadgar/bifrost/internal/config"
	"github.com/matan-yadgar/bifrost/internal/prmanager"
)

func TestNewPersistentLoggerMirrorsOutput(t *testing.T) {
	t.Parallel()
	directory := filepath.Join(t.TempDir(), "missing", "logs")
	var terminal bytes.Buffer
	logger, closer, err := newPersistentLogger(directory, &terminal)
	if err != nil {
		t.Fatal(err)
	}
	logger.Print("connected")
	if err := closer.Close(); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("log files = %d", len(entries))
	}
	data, err := os.ReadFile(filepath.Join(directory, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(terminal.String(), "connected") || !bytes.Contains(data, []byte("connected")) {
		t.Fatalf("terminal = %q, file = %q", terminal.String(), data)
	}
}

func TestWithoutPRManagerTokens(t *testing.T) {
	t.Parallel()
	environment := withoutPRManagerTokens([]string{
		"BIFROST_SLACK_APP_TOKEN=keep", "BIFROST_SLACK_USER_TOKEN=removed", "KEEP=present",
	}, config.PRManager{UserTokenEnv: "BIFROST_SLACK_USER_TOKEN"})
	if len(environment) != 2 || environment[0] != "BIFROST_SLACK_APP_TOKEN=keep" || environment[1] != "KEEP=present" {
		t.Fatalf("environment = %#v", environment)
	}
}

func TestRestartUIArgumentsKeepConfigPath(t *testing.T) {
	t.Parallel()
	arguments := restartUIArguments("/Users/test/.local/bin/bifrost", "/Users/test/.config/bifrost/config.json")
	want := []string{"/Users/test/.local/bin/bifrost", "-config", "/Users/test/.config/bifrost/config.json", "-ui"}
	if strings.Join(arguments, "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("restart arguments = %#v, want %#v", arguments, want)
	}
}

func TestControlUIShowsConfigLogsAndControlsPoller(t *testing.T) {
	directory := t.TempDir()
	configPath := filepath.Join(directory, "config.json")
	configContents := []byte(`{"poll_interval":"5m"}`)
	if err := os.WriteFile(configPath, configContents, 0o600); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	stopped := make(chan struct{})
	prManagerEnabled := false
	prManagerAutoReply := false
	reviewCommentsEnabled := true
	ciMonitoringEnabled := true
	rebuildRequested := make(chan struct{}, 1)
	restartRequested := make(chan struct{}, 1)
	logs := newLiveLogs()
	ui := &controlUI{
		configPath: configPath,
		logger:     log.New(io.Discard, "", 0),
		token:      "test-token",
		logs:       logs,
		prManagerStatus: func() prmanager.Status {
			return prmanager.Status{Enabled: prManagerEnabled, Running: prManagerEnabled}
		},
		activatePRManager: func() error {
			prManagerEnabled = true
			return nil
		},
		deactivatePRManager:   func() { prManagerEnabled = false },
		setPRManagerAutoReply: func(autoReply bool) { prManagerAutoReply = autoReply },
		reviewCommentsEnabled: func() bool { return reviewCommentsEnabled },
		setReviewComments:     func(enabled bool) { reviewCommentsEnabled = enabled },
		ciMonitoringEnabled:   func() bool { return ciMonitoringEnabled },
		setCIMonitoring:       func(enabled bool) { ciMonitoringEnabled = enabled },
		rebuild: func(progress func(string)) error {
			progress(stageRebuilding)
			rebuildRequested <- struct{}{}
			return nil
		},
		restart: func() {
			restartRequested <- struct{}{}
		},
		run: func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			close(stopped)
			return nil
		},
	}
	server := httptest.NewServer(ui.handler())
	defer server.Close()

	if _, err := logs.Write([]byte("first event\n")); err != nil {
		t.Fatal(err)
	}
	response, err := http.Get(server.URL + "/api/config")
	if err != nil {
		t.Fatal(err)
	}
	configResponse, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || string(configResponse) != string(configContents) {
		t.Fatalf("config response = status %d, body %q", response.StatusCode, configResponse)
	}

	response, err = http.Get(server.URL + "/api/logs")
	if err != nil {
		t.Fatal(err)
	}
	var logResponse struct {
		Lines []string `json:"lines"`
	}
	if err := json.NewDecoder(response.Body).Decode(&logResponse); err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if len(logResponse.Lines) != 1 || logResponse.Lines[0] != "first event\n" {
		t.Fatalf("log response = %#v", logResponse)
	}

	request, err := http.NewRequest(http.MethodPost, server.URL+"/api/activate", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusForbidden {
		t.Fatalf("unauthorized status = %d", response.StatusCode)
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/activate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("activate status = %d", response.StatusCode)
	}
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("poller did not start")
	}
	if !ui.status().Active {
		t.Fatal("UI reports inactive after activation")
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/pr-manager/activate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !ui.status().PRManager.Running {
		t.Fatalf("PR Manager activate status = %d %#v", response.StatusCode, ui.status().PRManager)
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/pr-manager/deactivate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || ui.status().PRManager.Enabled {
		t.Fatalf("PR Manager deactivate status = %d %#v", response.StatusCode, ui.status().PRManager)
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/review-comments/deactivate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || ui.status().ReviewCommentsEnabled {
		t.Fatalf("review comments deactivate status = %d %#v", response.StatusCode, ui.status())
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/review-comments/activate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !ui.status().ReviewCommentsEnabled {
		t.Fatalf("review comments activate status = %d %#v", response.StatusCode, ui.status())
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/ci-monitoring/deactivate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || ui.status().CIMonitoringEnabled {
		t.Fatalf("CI monitoring deactivate status = %d %#v", response.StatusCode, ui.status())
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/ci-monitoring/activate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !ui.status().CIMonitoringEnabled {
		t.Fatalf("CI monitoring activate status = %d %#v", response.StatusCode, ui.status())
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/config/pr-manager/auto-reply", strings.NewReader(`{"auto_reply":true}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !prManagerAutoReply {
		t.Fatalf("update auto reply status = %d auto_reply=%t", response.StatusCode, prManagerAutoReply)
	}
	updatedConfig, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	var savedConfig config.Config
	if err := json.Unmarshal(updatedConfig, &savedConfig); err != nil {
		t.Fatal(err)
	}
	if !savedConfig.PRManager.AutoReply {
		t.Fatalf("saved config = %s", updatedConfig)
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/rebuild-restart", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("rebuild status = %d", response.StatusCode)
	}
	select {
	case <-rebuildRequested:
	case <-time.After(time.Second):
		t.Fatal("rebuild was not requested")
	}
	select {
	case <-restartRequested:
	case <-time.After(time.Second):
		t.Fatal("restart was not requested after rebuild")
	}

	request, err = http.NewRequest(http.MethodPost, server.URL+"/api/deactivate", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("deactivate status = %d", response.StatusCode)
	}
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("poller did not stop")
	}
	<-ui.finished()
	if ui.status().Active {
		t.Fatal("UI reports active after deactivation")
	}
}

func TestControlUIRebuildFailureKeepsPollerActive(t *testing.T) {
	logs := newLiveLogs()
	restartRequested := make(chan struct{}, 1)
	ui := &controlUI{
		logger: log.New(logs, "", 0),
		token:  "test-token",
		logs:   logs,
		prManagerStatus: func() prmanager.Status {
			return prmanager.Status{}
		},
		reviewCommentsEnabled: func() bool { return true },
		ciMonitoringEnabled:   func() bool { return true },
		rebuild: func(func(string)) error {
			return errors.New("build failed")
		},
		restart: func() {
			restartRequested <- struct{}{}
		},
		active: true,
	}
	server := httptest.NewServer(ui.handler())
	defer server.Close()

	request, err := http.NewRequest(http.MethodPost, server.URL+"/api/rebuild-restart", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("rebuild status = %d", response.StatusCode)
	}

	deadline := time.After(time.Second)
	for {
		status := ui.status()
		if status.LastError != "" {
			if !status.Active || status.Rebuilding || status.Stage != "" {
				t.Fatalf("status after failed rebuild = %#v", status)
			}
			if !strings.Contains(status.LastError, "build failed") {
				t.Fatalf("rebuild error = %q", status.LastError)
			}
			break
		}
		select {
		case <-deadline:
			t.Fatal("rebuild failure was not reported")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case <-restartRequested:
		t.Fatal("failed rebuild requested restart")
	default:
	}
	if !strings.Contains(strings.Join(logs.snapshot(), ""), "Bifrost update and rebuild failed: build failed") {
		t.Fatalf("rebuild failure was not logged: %#v", logs.snapshot())
	}
}

func TestControlUIRestartBlocksRebuild(t *testing.T) {
	restartRequested := make(chan struct{}, 1)
	rebuildRequested := make(chan struct{}, 1)
	ui := &controlUI{
		logger:     log.New(io.Discard, "", 0),
		token:      "test-token",
		instanceID: "test-instance",
		prManagerStatus: func() prmanager.Status {
			return prmanager.Status{}
		},
		reviewCommentsEnabled: func() bool { return false },
		ciMonitoringEnabled:   func() bool { return false },
		rebuild: func(func(string)) error {
			rebuildRequested <- struct{}{}
			return nil
		},
		restart: func() {
			restartRequested <- struct{}{}
		},
		active: true,
	}
	server := httptest.NewServer(ui.handler())
	defer server.Close()

	request, err := http.NewRequest(http.MethodPost, server.URL+"/api/restart", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-Bifrost-Token", ui.token)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	var status controlUIStatus
	if err := json.NewDecoder(response.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || status.Stage != stageRestarting || status.InstanceID != "test-instance" {
		t.Fatalf("restart status = %#v", status)
	}
	select {
	case <-restartRequested:
	case <-time.After(time.Second):
		t.Fatal("restart was not requested")
	}

	ui.rebuildAndRestart()
	select {
	case <-rebuildRequested:
		t.Fatal("rebuild started after restart request")
	default:
	}
}

func TestControlUIReportsRebuildProgress(t *testing.T) {
	rebuildStarted := make(chan struct{})
	finishRebuild := make(chan struct{})
	restartRequested := make(chan struct{}, 1)
	ui := &controlUI{
		logger: log.New(io.Discard, "", 0),
		prManagerStatus: func() prmanager.Status {
			return prmanager.Status{}
		},
		reviewCommentsEnabled: func() bool { return false },
		ciMonitoringEnabled:   func() bool { return false },
		rebuild: func(progress func(string)) error {
			progress(stageRebuilding)
			close(rebuildStarted)
			<-finishRebuild
			return nil
		},
		restart: func() {
			restartRequested <- struct{}{}
		},
		active: true,
	}

	ui.rebuildAndRestart()
	select {
	case <-rebuildStarted:
	case <-time.After(time.Second):
		t.Fatal("rebuild did not start")
	}
	status := ui.status()
	if !status.Rebuilding || status.Stage != stageRebuilding {
		t.Fatalf("rebuild status = %#v", status)
	}
	if ui.requestRestart() {
		t.Fatal("restart was accepted while rebuilding")
	}
	close(finishRebuild)
	select {
	case <-restartRequested:
	case <-time.After(time.Second):
		t.Fatal("restart was not requested")
	}
	if got := ui.status().Stage; got != stageRestarting {
		t.Fatalf("restart stage = %q", got)
	}
}

func TestUpdateAndRebuildInstalledBinaryStopsWhenGitPullFails(t *testing.T) {
	directory := t.TempDir()
	binDirectory := filepath.Join(directory, "bin")
	if err := os.Mkdir(binDirectory, 0o755); err != nil {
		t.Fatal(err)
	}
	argumentsPath := filepath.Join(directory, "git-arguments")
	gitPath := filepath.Join(binDirectory, "git")
	gitScript := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"$BIFROST_TEST_GIT_ARGUMENTS\"\nprintf 'cannot fast-forward\\n' >&2\nexit 1\n"
	if err := os.WriteFile(gitPath, []byte(gitScript), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDirectory+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("BIFROST_TEST_GIT_ARGUMENTS", argumentsPath)

	err := updateAndRebuildInstalledBinary(directory, filepath.Join(directory, "bifrost"), nil)
	if err == nil || !strings.Contains(err.Error(), "update Bifrost checkout") || !strings.Contains(err.Error(), "cannot fast-forward") {
		t.Fatalf("error = %v", err)
	}
	arguments, err := os.ReadFile(argumentsPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(arguments) != "pull\n--ff-only\norigin\nmain\n" {
		t.Fatalf("git arguments = %q", arguments)
	}
}

func TestIncompleteDeliveryError(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name   string
		result bridge.CycleResult
		want   string
	}{
		{name: "complete"},
		{name: "pull requests deferred", result: bridge.CycleResult{Deferred: 2}, want: "2 pull requests"},
		{name: "threads deferred", result: bridge.CycleResult{DeferredThreads: 3}, want: "3 review threads"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			err := incompleteDeliveryError(testCase.result)
			if testCase.want == "" && err != nil {
				t.Fatal(err)
			}
			if testCase.want != "" && (err == nil || !strings.Contains(err.Error(), testCase.want)) {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

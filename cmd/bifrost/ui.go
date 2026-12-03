package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"

	"github.com/matan-yadgar/bifrost/internal/bridge"
	"github.com/matan-yadgar/bifrost/internal/config"
	"github.com/matan-yadgar/bifrost/internal/prmanager"
)

const (
	controlUIAddress = "127.0.0.1:7420"
	stageUpdating    = "Updating Bifrost from origin/main…"
	stageRebuilding  = "Rebuilding Bifrost…"
	stageRestarting  = "Restarting Bifrost…"
)

type controlUI struct {
	configPath            string
	logger                *log.Logger
	token                 string
	instanceID            string
	logs                  *liveLogs
	run                   func(context.Context) error
	prManagerStatus       func() prmanager.Status
	activatePRManager     func() error
	deactivatePRManager   func()
	setPRManagerAutoReply func(bool)
	reviewCommentsEnabled func() bool
	setReviewComments     func(bool)
	ciMonitoringEnabled   func() bool
	setCIMonitoring       func(bool)
	rebuild               func(func(string)) error
	restart               func()

	mutex      sync.Mutex
	active     bool
	stopping   bool
	rebuilding bool
	restarting bool
	lastError  string
	stage      string
	cancel     context.CancelFunc
	done       chan struct{}
}

type controlUIStatus struct {
	InstanceID            string           `json:"instance_id"`
	Active                bool             `json:"active"`
	Stopping              bool             `json:"stopping"`
	LastError             string           `json:"last_error,omitempty"`
	PRManager             prmanager.Status `json:"pr_manager"`
	ReviewCommentsEnabled bool             `json:"review_comments_enabled"`
	CIMonitoringEnabled   bool             `json:"ci_monitoring_enabled"`
	Rebuilding            bool             `json:"rebuilding"`
	Stage                 string           `json:"stage,omitempty"`
}

type reviewCommentsControl struct {
	mutex   sync.Mutex
	enabled bool
	monitor *bridge.Monitor
}

func newReviewCommentsControl() *reviewCommentsControl {
	return &reviewCommentsControl{enabled: true}
}

func (control *reviewCommentsControl) Enabled() bool {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	return control.enabled
}

func (control *reviewCommentsControl) SetEnabled(enabled bool) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	control.enabled = enabled
	if control.monitor != nil {
		control.monitor.SetReviewCommentsEnabled(enabled)
	}
}

func (control *reviewCommentsControl) attach(monitor *bridge.Monitor) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	control.monitor = monitor
	monitor.SetReviewCommentsEnabled(control.enabled)
}

func (control *reviewCommentsControl) detach(monitor *bridge.Monitor) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	if control.monitor == monitor {
		control.monitor = nil
	}
}

type ciMonitoringControl struct {
	mutex   sync.Mutex
	enabled bool
	monitor *bridge.Monitor
}

func newCIMonitoringControl(enabled bool) *ciMonitoringControl {
	return &ciMonitoringControl{enabled: enabled}
}

func (control *ciMonitoringControl) Enabled() bool {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	return control.enabled
}

func (control *ciMonitoringControl) SetEnabled(enabled bool) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	control.enabled = enabled
	if control.monitor != nil {
		control.monitor.SetCIMonitoringEnabled(enabled)
	}
}

func (control *ciMonitoringControl) attach(monitor *bridge.Monitor) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	control.monitor = monitor
	monitor.SetCIMonitoringEnabled(control.enabled)
}

func (control *ciMonitoringControl) detach(monitor *bridge.Monitor) {
	control.mutex.Lock()
	defer control.mutex.Unlock()
	if control.monitor == monitor {
		control.monitor = nil
	}
}

type liveLogs struct {
	mutex       sync.Mutex
	lines       []string
	subscribers map[chan string]struct{}
}

func newLiveLogs() *liveLogs {
	return &liveLogs{subscribers: make(map[chan string]struct{})}
}

func (logs *liveLogs) Write(data []byte) (int, error) {
	line := string(data)
	logs.mutex.Lock()
	defer logs.mutex.Unlock()
	logs.lines = append(logs.lines, line)
	if len(logs.lines) > 500 {
		logs.lines = logs.lines[len(logs.lines)-500:]
	}
	for subscriber := range logs.subscribers {
		select {
		case subscriber <- line:
		default:
		}
	}
	return len(data), nil
}

func (logs *liveLogs) snapshot() []string {
	logs.mutex.Lock()
	defer logs.mutex.Unlock()
	return append([]string(nil), logs.lines...)
}

func (logs *liveLogs) subscribe() (<-chan string, func()) {
	subscriber := make(chan string, 128)
	logs.mutex.Lock()
	logs.subscribers[subscriber] = struct{}{}
	logs.mutex.Unlock()
	return subscriber, func() {
		logs.mutex.Lock()
		delete(logs.subscribers, subscriber)
		logs.mutex.Unlock()
	}
}

func runUI(ctx context.Context, configPath string, terminal io.Writer) error {
	runtimeConfig, err := config.Load(configPath)
	if err != nil {
		return err
	}
	logs := newLiveLogs()
	logger, persistentLog, err := newPersistentLogger(runtimeConfig.LogDirectory, io.MultiWriter(terminal, logs))
	if err != nil {
		return err
	}
	defer func() {
		if err := persistentLog.Close(); err != nil {
			_, _ = fmt.Fprintf(terminal, "close log file: %v\n", err)
		}
	}()
	token, err := newControlToken()
	if err != nil {
		return err
	}
	instanceID, err := newControlToken()
	if err != nil {
		return err
	}
	manager := newPRManager(runtimeConfig, logger)
	reviewComments := newReviewCommentsControl()
	ciMonitoring := newCIMonitoringControl(runtimeConfig.MonitorCI)
	restartRequests := make(chan struct{}, 1)
	workingDirectory, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("get Bifrost working directory: %w", err)
	}
	executablePath, err := os.Executable()
	if err != nil {
		return fmt.Errorf("get Bifrost executable path: %w", err)
	}
	ui := &controlUI{
		configPath:            configPath,
		logger:                logger,
		token:                 token,
		instanceID:            instanceID,
		logs:                  logs,
		prManagerStatus:       manager.Status,
		activatePRManager:     manager.Activate,
		deactivatePRManager:   manager.Deactivate,
		setPRManagerAutoReply: manager.SetAutoReply,
		reviewCommentsEnabled: reviewComments.Enabled,
		setReviewComments:     reviewComments.SetEnabled,
		ciMonitoringEnabled:   ciMonitoring.Enabled,
		setCIMonitoring:       ciMonitoring.SetEnabled,
		rebuild: func(progress func(string)) error {
			return updateAndRebuildInstalledBinary(workingDirectory, executablePath, progress)
		},
		restart: func() {
			select {
			case restartRequests <- struct{}{}:
			default:
			}
		},
		run: func(runContext context.Context) error {
			return runPoller(runContext, runtimeConfig, false, logger, manager, reviewComments, ciMonitoring)
		},
	}
	listener, err := net.Listen("tcp", controlUIAddress)
	if err != nil {
		return fmt.Errorf("listen for control UI on http://%s: %w", controlUIAddress, err)
	}
	defer func() { _ = listener.Close() }()
	server := &http.Server{Handler: ui.handler()}
	serverErrors := make(chan error, 1)
	go func() { serverErrors <- server.Serve(listener) }()
	logger.Printf("Bifrost control UI available at http://%s", controlUIAddress)
	ui.activate()

	select {
	case <-ctx.Done():
		ui.deactivate()
		<-ui.finished()
		return server.Shutdown(context.Background())
	case <-restartRequests:
		logger.Print("bifrost restart requested")
		ui.deactivate()
		<-ui.finished()
		if err := server.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return errRestartRequested
	case err := <-serverErrors:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func newControlToken() (string, error) {
	data := make([]byte, 32)
	if _, err := rand.Read(data); err != nil {
		return "", fmt.Errorf("generate control UI token: %w", err)
	}
	return hex.EncodeToString(data), nil
}

func (ui *controlUI) activate() {
	ui.mutex.Lock()
	if ui.active || ui.stopping {
		ui.mutex.Unlock()
		return
	}
	runContext, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	ui.active = true
	ui.lastError = ""
	ui.cancel = cancel
	ui.done = done
	ui.mutex.Unlock()
	go func() {
		err := ui.run(runContext)
		ui.mutex.Lock()
		ui.active = false
		ui.stopping = false
		ui.cancel = nil
		if err != nil && !errors.Is(err, context.Canceled) {
			ui.lastError = err.Error()
			ui.logger.Printf("bifrost stopped: %v", err)
		} else {
			ui.logger.Print("bifrost deactivated")
		}
		close(done)
		ui.mutex.Unlock()
	}()
}

func (ui *controlUI) deactivate() {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	if !ui.active || ui.stopping {
		return
	}
	ui.stopping = true
	ui.logger.Print("bifrost deactivation requested")
	ui.cancel()
}

func (ui *controlUI) finished() <-chan struct{} {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	if ui.done == nil {
		finished := make(chan struct{})
		close(finished)
		return finished
	}
	return ui.done
}

func (ui *controlUI) status() controlUIStatus {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	status := controlUIStatus{InstanceID: ui.instanceID, Active: ui.active, Stopping: ui.stopping, Rebuilding: ui.rebuilding, LastError: ui.lastError, Stage: ui.stage}
	status.PRManager = ui.prManagerStatus()
	status.ReviewCommentsEnabled = ui.reviewCommentsEnabled()
	status.CIMonitoringEnabled = ui.ciMonitoringEnabled()
	return status
}

func (ui *controlUI) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", ui.handlePage)
	mux.HandleFunc("GET /api/status", ui.handleStatus)
	mux.HandleFunc("GET /api/config", ui.handleConfig)
	mux.HandleFunc("GET /api/logs", ui.handleLogs)
	mux.HandleFunc("GET /api/logs/stream", ui.handleLogStream)
	mux.HandleFunc("POST /api/activate", ui.handleActivate)
	mux.HandleFunc("POST /api/deactivate", ui.handleDeactivate)
	mux.HandleFunc("POST /api/restart", ui.handleRestart)
	mux.HandleFunc("POST /api/rebuild-restart", ui.handleRebuildRestart)
	mux.HandleFunc("POST /api/pr-manager/activate", ui.handlePRManagerActivate)
	mux.HandleFunc("POST /api/pr-manager/deactivate", ui.handlePRManagerDeactivate)
	mux.HandleFunc("POST /api/review-comments/activate", ui.handleReviewCommentsActivate)
	mux.HandleFunc("POST /api/review-comments/deactivate", ui.handleReviewCommentsDeactivate)
	mux.HandleFunc("POST /api/ci-monitoring/activate", ui.handleCIMonitoringActivate)
	mux.HandleFunc("POST /api/ci-monitoring/deactivate", ui.handleCIMonitoringDeactivate)
	mux.HandleFunc("POST /api/config/pr-manager/auto-reply", ui.handlePRManagerAutoReply)
	return mux
}

func (ui *controlUI) handlePage(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = fmt.Fprintf(writer, controlUIPage, html.EscapeString(ui.configPath), ui.token, ui.instanceID)
}

func (ui *controlUI) handleStatus(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleConfig(writer http.ResponseWriter, _ *http.Request) {
	contents, err := os.ReadFile(ui.configPath)
	if err != nil {
		http.Error(writer, fmt.Sprintf("read config: %v", err), http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "application/json")
	_, _ = writer.Write(contents)
}

func (ui *controlUI) handleLogs(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, struct {
		Lines []string `json:"lines"`
	}{Lines: ui.logs.snapshot()})
}

func (ui *controlUI) handleLogStream(writer http.ResponseWriter, request *http.Request) {
	flusher, ok := writer.(http.Flusher)
	if !ok {
		http.Error(writer, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.Header().Set("Cache-Control", "no-cache")
	subscriber, unsubscribe := ui.logs.subscribe()
	defer unsubscribe()
	for {
		select {
		case <-request.Context().Done():
			return
		case line := <-subscriber:
			data, _ := json.Marshal(line)
			_, _ = fmt.Fprintf(writer, "data: %s\n\n", data)
			flusher.Flush()
		}
	}
}

func (ui *controlUI) handleActivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.activate()
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleDeactivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.deactivate()
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleRestart(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	if !ui.requestRestart() {
		http.Error(writer, "Bifrost lifecycle operation already in progress", http.StatusConflict)
		return
	}
	writeJSON(writer, ui.status())
	ui.restart()
}

func (ui *controlUI) handleRebuildRestart(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	if !ui.rebuildAndRestart() {
		http.Error(writer, "Bifrost lifecycle operation already in progress", http.StatusConflict)
		return
	}
	writeJSON(writer, ui.status())
}

func (ui *controlUI) rebuildAndRestart() bool {
	ui.mutex.Lock()
	if ui.rebuilding || ui.stopping || ui.restarting {
		ui.mutex.Unlock()
		return false
	}
	ui.rebuilding = true
	ui.lastError = ""
	ui.stage = stageUpdating
	rebuild := ui.rebuild
	ui.mutex.Unlock()
	go func() {
		ui.logger.Print("Bifrost update and rebuild requested")
		if err := rebuild(ui.setStage); err != nil {
			ui.mutex.Lock()
			ui.rebuilding = false
			ui.lastError = err.Error()
			ui.stage = ""
			ui.mutex.Unlock()
			ui.logger.Printf("Bifrost update and rebuild failed: %v", err)
			return
		}
		ui.logger.Print("Bifrost update and rebuild succeeded; restarting")
		if ui.requestRestartAfterRebuild() {
			ui.restart()
		}
	}()
	return true
}

func (ui *controlUI) requestRestart() bool {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	if ui.rebuilding || ui.stopping || ui.restarting {
		return false
	}
	ui.restarting = true
	ui.stage = stageRestarting
	return true
}

func (ui *controlUI) requestRestartAfterRebuild() bool {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	if ui.stopping || ui.restarting {
		return false
	}
	ui.restarting = true
	ui.stage = stageRestarting
	return true
}

func (ui *controlUI) setStage(stage string) {
	ui.mutex.Lock()
	defer ui.mutex.Unlock()
	ui.stage = stage
}

func updateAndRebuildInstalledBinary(workingDirectory, executablePath string, progress func(string)) error {
	if progress != nil {
		progress(stageUpdating)
	}
	update := exec.Command("git", "pull", "--ff-only", "origin", "main")
	update.Dir = workingDirectory
	output, err := update.CombinedOutput()
	if err != nil {
		return commandFailure("update Bifrost checkout", err, output)
	}
	if progress != nil {
		progress(stageRebuilding)
	}
	command := exec.Command("go", "build", "-o", executablePath, "./cmd/bifrost")
	command.Dir = workingDirectory
	output, err = command.CombinedOutput()
	if err == nil {
		return nil
	}
	return commandFailure("rebuild installed Bifrost binary", err, output)
}

func commandFailure(action string, err error, output []byte) error {
	diagnostic := strings.TrimSpace(string(output))
	if diagnostic == "" {
		return fmt.Errorf("%s: %w", action, err)
	}
	return fmt.Errorf("%s: %w: %s", action, err, diagnostic)
}

func (ui *controlUI) handlePRManagerActivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	if !ui.status().Active {
		http.Error(writer, "activate Bifrost before PR Manager", http.StatusConflict)
		return
	}
	if err := ui.activatePRManager(); err != nil {
		ui.logger.Printf("PR Manager activation failed: %v", err)
		writeJSON(writer, ui.status())
		return
	}
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handlePRManagerDeactivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.deactivatePRManager()
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleReviewCommentsActivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.setReviewComments(true)
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleReviewCommentsDeactivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.setReviewComments(false)
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleCIMonitoringActivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.setCIMonitoring(true)
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handleCIMonitoringDeactivate(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	ui.setCIMonitoring(false)
	writeJSON(writer, ui.status())
}

func (ui *controlUI) handlePRManagerAutoReply(writer http.ResponseWriter, request *http.Request) {
	if !ui.authorized(writer, request) {
		return
	}
	request.Body = http.MaxBytesReader(writer, request.Body, 1024)
	var update struct {
		AutoReply *bool `json:"auto_reply"`
	}
	decoder := json.NewDecoder(request.Body)
	if err := decoder.Decode(&update); err != nil || update.AutoReply == nil {
		http.Error(writer, "auto_reply must be a boolean", http.StatusBadRequest)
		return
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		http.Error(writer, "invalid request body", http.StatusBadRequest)
		return
	}
	if err := config.UpdatePRManagerAutoReply(ui.configPath, *update.AutoReply); err != nil {
		ui.logger.Printf("update PR Manager auto reply: %v", err)
		http.Error(writer, "update config", http.StatusInternalServerError)
		return
	}
	ui.setPRManagerAutoReply(*update.AutoReply)
	writeJSON(writer, struct {
		AutoReply bool `json:"auto_reply"`
	}{AutoReply: *update.AutoReply})
}

func (ui *controlUI) authorized(writer http.ResponseWriter, request *http.Request) bool {
	if request.Header.Get("X-Bifrost-Token") == ui.token {
		return true
	}
	http.Error(writer, "forbidden", http.StatusForbidden)
	return false
}

func writeJSON(writer http.ResponseWriter, value any) {
	writer.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(writer).Encode(value); err != nil {
		http.Error(writer, err.Error(), http.StatusInternalServerError)
	}
}

const controlUIPage = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Bifrost</title><style>
body{background:#10131a;color:#e8edf5;font:15px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;max-width:1000px;margin:40px auto;padding:0 20px}h1{margin-bottom:6px}.muted{color:#a7b0bf}button{border:0;border-radius:6px;padding:9px 14px;font:inherit;font-weight:600;cursor:pointer;margin-right:8px}#activate{background:#2fbd78;color:#062515}#deactivate{background:#e36363;color:#310606}#restart{background:#e5ad4c;color:#332000}#rebuild{background:#67a3ff;color:#071d43}pre{overflow:auto;background:#181d27;border:1px solid #2a3240;border-radius:8px;padding:14px;white-space:pre-wrap;word-break:break-word}#status{font-weight:700}#error{color:#ff9b9b}.section{margin-top:30px}.section summary{cursor:pointer;font-size:1.25em;font-weight:700}</style></head>
<body><h1>Bifrost</h1><div class="muted">%s</div><p>Status: <span id="status">Loading…</span> <span id="error"></span></p><p><button id="activate">Activate</button><button id="deactivate">Deactivate</button><button id="restart">Restart Bifrost</button><button id="rebuild">Update, rebuild &amp; restart</button></p><p>Review-comment follow-ups: <span id="review-comments-status">Loading…</span></p><p><button id="review-comments-activate">Enable review comments</button><button id="review-comments-deactivate">Disable review comments</button></p><p>CI-failure follow-ups: <span id="ci-monitoring-status">Loading…</span></p><p><button id="ci-monitoring-activate">Enable CI monitoring</button><button id="ci-monitoring-deactivate">Disable CI monitoring</button></p><p>PR Manager: <span id="pr-manager-status">Loading…</span> <span id="pr-manager-error"></span></p><p><button id="pr-manager-activate">Enable PR Manager</button><button id="pr-manager-deactivate">Disable PR Manager</button></p><p><label><input id="pr-manager-auto-reply" type="checkbox"> Post PR Manager review comments automatically</label><br><span class="muted">Off keeps the review task waiting for your approval.</span></p>
<details class="section" open><summary>Live activity</summary><pre id="logs"></pre></details><details class="section" open><summary>Config</summary><pre id="config">Loading…</pre></details>
<script>const token=%q,instanceID=%q,logs=document.querySelector('#logs'),autoReply=document.querySelector('#pr-manager-auto-reply');let reconnecting=false;function append(line){logs.textContent+=line;logs.scrollTop=logs.scrollHeight}function reconnect(){reconnecting=true;document.querySelector('#status').textContent='Reconnecting to Bifrost…';document.querySelector('#error').textContent='';document.querySelectorAll('button').forEach(button=>button.disabled=true)}async function state(){try{let r=await fetch('/api/status');if(!r.ok)throw new Error('status unavailable');let s=await r.json();if(s.instance_id!==instanceID||reconnecting){location.reload();return}let text=s.stage||(s.stopping?'Stopping Bifrost…':s.active?'Bifrost is online':'Bifrost is inactive'),busy=!!s.stage||s.stopping||s.rebuilding,pm=s.pr_manager,review=s.review_comments_enabled,ci=s.ci_monitoring_enabled;document.querySelector('#status').textContent=text;document.querySelector('#error').textContent=s.last_error?' — '+s.last_error:'';document.querySelector('#activate').disabled=s.active||busy;document.querySelector('#deactivate').disabled=!s.active||busy;document.querySelector('#restart').disabled=busy;document.querySelector('#rebuild').disabled=busy;document.querySelector('#review-comments-status').textContent=review?'Active':'Inactive';document.querySelector('#review-comments-activate').disabled=review||busy;document.querySelector('#review-comments-deactivate').disabled=!review||busy;document.querySelector('#ci-monitoring-status').textContent=ci?'Active':'Inactive';document.querySelector('#ci-monitoring-activate').disabled=ci||busy;document.querySelector('#ci-monitoring-deactivate').disabled=!ci||busy;document.querySelector('#pr-manager-status').textContent=pm.last_error?'Error':pm.running?'Polling':pm.enabled?'Waiting':'Inactive';document.querySelector('#pr-manager-error').textContent=pm.last_error?' — '+pm.last_error:'';document.querySelector('#pr-manager-activate').disabled=!s.active||busy||pm.running;document.querySelector('#pr-manager-deactivate').disabled=!pm.enabled||busy}catch(_){reconnect()}}async function loadConfig(){let v=await fetch('/api/config').then(r=>r.json());document.querySelector('#config').textContent=JSON.stringify(v,null,2);autoReply.checked=!!(v.pr_manager&&v.pr_manager.auto_reply)}async function action(path,stage){document.querySelector('#status').textContent=stage;try{let r=await fetch(path,{method:'POST',headers:{'X-Bifrost-Token':token}});if(!r.ok){document.querySelector('#error').textContent=' — '+await r.text();state();return}state()}catch(_){reconnect()}}async function updateAutoReply(){let r=await fetch('/api/config/pr-manager/auto-reply',{method:'POST',headers:{'X-Bifrost-Token':token,'Content-Type':'application/json'},body:JSON.stringify({auto_reply:autoReply.checked})});if(!r.ok){await loadConfig();return}await loadConfig()}fetch('/api/logs').then(r=>r.json()).then(v=>v.lines.forEach(append));loadConfig();new EventSource('/api/logs/stream').onmessage=e=>append(JSON.parse(e.data));document.querySelector('#activate').onclick=()=>action('/api/activate','Starting Bifrost…');document.querySelector('#deactivate').onclick=()=>action('/api/deactivate','Stopping Bifrost…');document.querySelector('#restart').onclick=()=>action('/api/restart','Restarting Bifrost…');document.querySelector('#rebuild').onclick=()=>action('/api/rebuild-restart','Updating Bifrost from origin/main…');document.querySelector('#review-comments-activate').onclick=()=>action('/api/review-comments/activate','Enabling review comments…');document.querySelector('#review-comments-deactivate').onclick=()=>action('/api/review-comments/deactivate','Disabling review comments…');document.querySelector('#ci-monitoring-activate').onclick=()=>action('/api/ci-monitoring/activate','Enabling CI monitoring…');document.querySelector('#ci-monitoring-deactivate').onclick=()=>action('/api/ci-monitoring/deactivate','Disabling CI monitoring…');document.querySelector('#pr-manager-activate').onclick=()=>action('/api/pr-manager/activate','Enabling PR Manager…');document.querySelector('#pr-manager-deactivate').onclick=()=>action('/api/pr-manager/deactivate','Disabling PR Manager…');autoReply.onchange=updateAutoReply;state();setInterval(state,1000)</script></body></html>`

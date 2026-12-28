package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// adminServer 提供管理端点：/healthz /readyz /metrics /buildinfo /loglevel 及可选的 /debug/pprof。
type adminServer struct {
	a               *App
	mu              sync.Mutex
	srv             *http.Server
	ln              net.Listener
	ready, probedAt metrics.Gauge
}

func newAdminServer(a *App) *adminServer {
	scope := metrics.NewScope(a.metrics, "app")
	return &adminServer{
		a:        a,
		ready:    scope.Gauge("ready", "最近一次 /readyz 是否通过，未探测时不输出。"),
		probedAt: scope.Gauge("readiness_timestamp_seconds", "最近一次 /readyz 完成时间，含失败的探测。"),
	}
}

func (s *adminServer) addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// start 开始监听；未配置地址时不启动，返回永不触发的错误通道。
func (s *adminServer) start(ctx context.Context) (<-chan error, error) {
	errCh := make(chan error, 1)
	if s.a.cfg.Admin.Addr == "" {
		return errCh, nil
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.a.cfg.Admin.Addr)
	if err != nil {
		return nil, fmt.Errorf("监听 %s: %w", s.a.cfg.Admin.Addr, err)
	}
	srv := &http.Server{
		Handler:           s.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      60 * time.Second, // pprof profile 采样需要较长时间
		IdleTimeout:       60 * time.Second,
	}
	s.mu.Lock()
	s.srv, s.ln = srv, ln
	s.mu.Unlock()
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	return errCh, nil
}

func (s *adminServer) shutdown(ctx context.Context) error {
	s.mu.Lock()
	srv := s.srv
	s.mu.Unlock()
	if srv == nil {
		return nil
	}
	return srv.Shutdown(ctx)
}

func (s *adminServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeReport(w, s.a.health.Liveness(r.Context()))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		// 抓取 /metrics 不额外检查依赖，探针结束后才发布首个可观察的就绪结果。
		report := s.a.health.Readiness(r.Context())
		if report.Up() {
			s.ready.Set(1)
		} else {
			s.ready.Set(0)
		}
		s.probedAt.Set(float64(s.a.clock.Now().Unix()))
		writeReport(w, report)
	})
	mux.Handle("GET /metrics", metrics.Handler(s.a.metrics))
	mux.HandleFunc("GET /buildinfo", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, buildinfo.Get())
	})
	mux.HandleFunc("GET /loglevel", s.getLogLevel)
	mux.HandleFunc("PUT /loglevel", s.setLogLevel)
	if s.a.cfg.Admin.EnablePprof {
		mux.HandleFunc("GET /debug/pprof/", pprof.Index)
		mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	}
	return mux
}

type levelBody struct {
	Level string `json:"level"`
}

func (s *adminServer) getLogLevel(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, levelBody{Level: s.a.levelVar.Level().String()})
}

// setLogLevel 运行期调整日志级别，便于临时排障（管理端口仅集群内可达）。
func (s *adminServer) setLogLevel(w http.ResponseWriter, r *http.Request) {
	var body levelBody
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体应为 {\"level\":\"debug|info|warn|error\"}"})
		return
	}
	lvl, err := log.ParseLevel(body.Level)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.a.levelVar.Set(lvl)
	s.a.logger.InfoContext(r.Context(), "日志级别已调整", "level", lvl.String())
	writeJSON(w, http.StatusOK, levelBody{Level: lvl.String()})
}

func writeReport(w http.ResponseWriter, rep health.Report) {
	status := http.StatusOK
	if !rep.Up() {
		status = http.StatusServiceUnavailable
	}
	writeJSON(w, status, rep)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // 写响应失败只可能是连接已断开，无需处理
}

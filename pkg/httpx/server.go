// Package httpx 提供平台统一的 HTTP 服务组件、中间件、错误响应与 grpc-gateway 选项。
package httpx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// ServerConfig 是 HTTP 服务端配置。
type ServerConfig struct {
	// Addr 为监听地址，默认 :8080。
	Addr string `koanf:"addr"`
	// ReadHeaderTimeout 为读取请求头超时（防慢速攻击），默认 5s。
	ReadHeaderTimeout time.Duration `koanf:"read_header_timeout"`
	// ReadTimeout 为读取整个请求超时，默认 30s。
	ReadTimeout time.Duration `koanf:"read_timeout"`
	// WriteTimeout 为写响应超时，默认 60s；长连接（WebSocket/SSE）服务应设为 0 并自行控制。
	WriteTimeout time.Duration `koanf:"write_timeout"`
	// IdleTimeout 为 keep-alive 空闲超时，默认 120s。
	IdleTimeout time.Duration `koanf:"idle_timeout"`
	// MaxHeaderBytes 为请求头大小上限，默认 1 MiB。
	MaxHeaderBytes int `koanf:"max_header_bytes"`
	// ShutdownTimeout 为优雅停止的最长等待时间，默认 15s。
	ShutdownTimeout time.Duration `koanf:"shutdown_timeout"`
}

// DefaultServerConfig 返回默认配置。
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Addr:              ":8080",
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20,
		ShutdownTimeout:   15 * time.Second,
	}
}

// Server 是由 app.App 管理生命周期的 HTTP 服务组件。
type Server struct {
	name    string
	cfg     ServerConfig
	handler http.Handler
	logger  *slog.Logger

	mu sync.Mutex
	ln net.Listener
}

// NewServer 创建 HTTP 服务组件；name 用于区分同一进程内的多个 HTTP 服务（如 api、ws）。
func NewServer(name string, cfg ServerConfig, handler http.Handler, logger *slog.Logger) *Server {
	return &Server{name: name, cfg: cfg, handler: handler, logger: logger}
}

// Name 实现 app.Component。
func (s *Server) Name() string { return "http-" + s.name }

// Addr 返回实际监听地址（启动后有效）。
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Run 实现 app.Component：监听并服务，ctx 取消后优雅停止。
func (s *Server) Run(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.Addr)
	if err != nil {
		return fmt.Errorf("httpx: 监听 %s: %w", s.cfg.Addr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve 在给定 listener 上服务，ctx 取消后优雅停止。
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srv := &http.Server{
		Handler:           s.handler,
		ReadHeaderTimeout: s.cfg.ReadHeaderTimeout,
		ReadTimeout:       s.cfg.ReadTimeout,
		WriteTimeout:      s.cfg.WriteTimeout,
		IdleTimeout:       s.cfg.IdleTimeout,
		MaxHeaderBytes:    s.cfg.MaxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(s.logger.Handler(), slog.LevelWarn),
		BaseContext:       func(net.Listener) context.Context { return context.WithoutCancel(ctx) },
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("httpx: 服务异常退出: %w", err)
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		s.logger.Warn("HTTP 优雅停止超时，强制关闭", "server", s.name, "error", err.Error())
		return srv.Close()
	}
	return nil
}

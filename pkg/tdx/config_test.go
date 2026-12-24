package tdx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	wsclient "github.com/taosdata/driver-go/v3/ws/client"
	"github.com/taosdata/driver-go/v3/ws/unified"

	"github.com/linxin2429/Starling/pkg/errorx"
)

func validConfig() Config {
	c := DefaultConfig()
	c.Endpoints = []string{"taosadapter-0:6041", "taosadapter-1:6041"}
	c.User = "iot_writer"
	return c
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(*Config)
		ok     bool
	}{
		{"default", func(*Config) {}, true},
		{"no_endpoint", func(c *Config) { c.Endpoints = nil }, false},
		{"bad_endpoint", func(c *Config) { c.Endpoints = []string{"no-port"} }, false},
		{"empty_host", func(c *Config) { c.Endpoints = []string{":6041"} }, false},
		{"bad_port", func(c *Config) { c.Endpoints = []string{"h:70000"} }, false},
		{"no_user", func(c *Config) { c.User = "" }, false},
		{"zero_timeout", func(c *Config) { c.ReadTimeout = 0 }, false},
		{"zero_conns", func(c *Config) { c.WriteConnsPerDB = 0 }, false},
		{"negative_retries", func(c *Config) { c.WriteRetries = -1 }, false},
		{"backoff_order", func(c *Config) { c.RetryMaxBackoff = time.Millisecond }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig()
			tt.mutate(&c)
			err := c.Validate()
			if tt.ok {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func TestUnifiedConfig(t *testing.T) {
	t.Parallel()
	c := validConfig()
	c.TLS = true
	c.Password = "secret"
	uc := unifiedConfig(c, "iot_d90")
	assert.Equal(t, []string{"wss://taosadapter-0:6041/ws", "wss://taosadapter-1:6041/ws"}, uc.Endpoints)
	assert.Equal(t, "iot_d90", uc.DbName)
	assert.True(t, uc.AutoReconnect)
	assert.False(t, uc.InterpolateParams, "必须关闭不安全的客户端插值")
	assert.Equal(t, time.UTC, uc.Timezone)
	assert.Equal(t, 1000, uc.ReconnectIntervalMs)
	c.TLS = false
	assert.Equal(t, "ws://taosadapter-0:6041/ws", c.endpointURLs()[0])
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

func TestClassify(t *testing.T) {
	t.Parallel()
	var netErr net.Error = timeoutErr{}
	tests := []struct {
		name string
		err  error
		want errClass
		dom  error
	}{
		{"expired", taosErr(0x060B, "Timestamp data out of range"), classExpired, ErrExpired},
		{"invalid_column", taosErr(0x2602, "Invalid column name"), classSchema, ErrSchemaMismatch},
		{"schema_old", taosErr(0x061B, "Table schema is old"), classSchema, ErrSchemaMismatch},
		{"value_too_long", taosErr(0x2653, "Value too long"), classInvalid, ErrInvalidData},
		{"not_leader", taosErr(0x090C, "Sync not leader"), classTransient, ErrUnavailable},
		{"auth", taosErr(0x0357, "Authentication failure"), classInternal, errInternal},
		{"wrapped_full_code", taosErr(int32(-0x7ffff9f5), "out of range"), classExpired, ErrExpired},
		{"message_code", fmt.Errorf("bad conn: %s", "[0x2603] Table does not exist"), classSchema, ErrSchemaMismatch},
		{"stmt_lost", unified.ErrStmtConnectionLost, classTransient, ErrUnavailable},
		{"closed", wsclient.ClosedError, classTransient, ErrUnavailable},
		{"net", fmt.Errorf("dial: %w", netErr), classTransient, ErrUnavailable},
		{"canceled", context.Canceled, classCanceled, nil},
		{"plain", errors.New("boom"), classInternal, errInternal},
		{"nil", nil, classInternal, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, classify(tt.err))
			if tt.err == nil {
				assert.NoError(t, toDomain(nil, classInternal))
				return
			}
			got := toDomain(tt.err, tt.want)
			if tt.dom != nil {
				assert.ErrorIs(t, got, tt.dom)
				assert.ErrorIs(t, got, tt.err, "保留原始错误")
			}
		})
	}
	assert.True(t, errorx.IsCode(toDomain(context.DeadlineExceeded, classCanceled), errorx.CodeDeadlineExceeded))
	assert.NoError(t, wrapDomain("x", nil))
	assert.ErrorIs(t, wrapDomain("x", taosErr(0x2603, "t")), ErrSchemaMismatch)
	for _, c := range []errClass{classTransient, classSchema, classInvalid, classExpired, classCanceled, classInternal} {
		assert.NotEmpty(t, c.kindLabel())
	}
}

func TestServerCode(t *testing.T) {
	t.Parallel()
	code, ok := ServerCode(fmt.Errorf("x: %w", taosErr(0x2603, "t")))
	assert.True(t, ok)
	assert.Equal(t, int32(0x2603), code)
	code, ok = ServerCode(errors.New("error [0x357] Authentication failure"))
	assert.True(t, ok)
	assert.Equal(t, int32(0x357), code)
	_, ok = ServerCode(errors.New("no code"))
	assert.False(t, ok)
	_, ok = ServerCode(nil)
	assert.False(t, ok)
	_, ok = ServerCode(taosErr(0xffff, "unknown"))
	assert.False(t, ok)
}

func TestClientDBAndChecker(t *testing.T) {
	t.Parallel()
	db := newFakeDB()
	c := newTestClient(t, Deps{}, db, &fakeWriter{})
	require.NotNil(t, c.DB())
	chk := c.Checker()
	assert.Equal(t, "tdengine", chk.Name())
	require.NoError(t, chk.Check(t.Context()))
	db.pingErr = taosErr(0x000B, "Unable to establish connection")
	assert.ErrorIs(t, chk.Check(t.Context()), ErrUnavailable)
	require.NoError(t, c.Close())
	require.NoError(t, c.Close(), "重复关闭")
	_, err := c.pool("iot_d90")
	assert.ErrorIs(t, err, ErrClosed)
}

func TestOpenRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	_, err := Open(t.Context(), Config{}, Deps{})
	require.Error(t, err)
}

func TestNewClientMetricsRegistration(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	_, err := newInjectedClient(validConfig(), Deps{Registerer: reg}, newFakeDB(), (&fakeWriter{}).dial)
	require.NoError(t, err)
	_, err = newInjectedClient(validConfig(), Deps{Registerer: reg}, newFakeDB(), (&fakeWriter{}).dial)
	require.Error(t, err, "同一注册表重复注册应报错")
	assert.Equal(t, "ok", ddlResult(nil))
	assert.Equal(t, "error", ddlResult(io.EOF))
}

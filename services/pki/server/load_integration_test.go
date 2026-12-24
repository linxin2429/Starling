//go:build integration && load

package server

import (
	"context"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

const (
	bindingRPS     = 3700
	bindingWorkers = 256
	activeBindings = 10000
)

type bindingSample struct {
	DeviceID    string
	Fingerprint string
}

// TestPKICapacity 对应 PKI-P2-5。两个服务实例共用 PostgreSQL、NATS 和本地 KMS，
// 每个模拟 connector 独占一条 gRPC 连接和服务令牌源，按节点轮流分配到两个实例。
func TestPKICapacity(t *testing.T) {
	first := startServer(t)
	cfg := *first.cfg
	cfg.App.InstanceID += "-second"
	h, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	second := *first
	second.serve(t, h)
	nodes := make([]pkiv1.InternalServiceClient, 15)
	for i := range nodes {
		server := []*testEnv{first, &second}[i%2]
		client := grpcx.DefaultClientConfig(server.handle.GRPCAddr())
		client.MaxAttempts = 1
		source, err := authn.NewServiceTokenSource(first.connector.issuer, "connector", authn.DefaultServiceTokenRefreshBefore)
		require.NoError(t, err)
		conn, err := grpcx.Dial(client, source)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, conn.Close()) })
		nodes[i] = pkiv1.NewInternalServiceClient(conn)
	}
	c := first.generated(t)
	duration := 5 * time.Minute
	if testing.Short() {
		duration = 10 * time.Second
	}
	t.Logf("每轮 %s，GOMAXPROCS=%d，每副本业务池 %d、平台池 %d", duration, runtime.GOMAXPROCS(0),
		cfg.DB.MaxConns, cfg.DBPlatform.MaxConns)
	run := pkiLoad{
		admin:  []string{first.handle.AdminAddr(), second.handle.AdminAddr()},
		tenant: first.tenant, cert: c, duration: duration,
	}
	seedPKI(t, first, c, 1, activeBindings+10000)
	t.Run("Bindings", func(t *testing.T) {
		rows, err := first.admin.Query(t.Context(), `SELECT device_id::text, fingerprint FROM device_certificate
			WHERE tenant_id=$1 AND revoked_at IS NULL AND fingerprint <> $2`, first.tenant, c.GetFingerprintSha256())
		require.NoError(t, err)
		bindings, err := pgx.CollectRows(rows, pgx.RowToStructByPos[bindingSample])
		require.NoError(t, err)
		require.Len(t, bindings, activeBindings)
		run.measure(t, nodes[:4], bindings, 10000)
	})
	t.Run("CRL", func(t *testing.T) {
		seedPKI(t, first, c, activeBindings+10001, activeBindings+50000)
		run.measure(t, nodes, nil, 50000)
	})
}

// seedPKI 只填充两条查询实际读取的元数据。用一次真实签发的公开 PEM 保持行宽，
// 随机化指纹分布，使用与生产等宽的 128 位序列号；不在数据准备期间调用签发或吊销接口。
func seedPKI(t *testing.T, e *testEnv, c *pkiv1.DeviceCertificate, from, to int) {
	t.Helper()
	tag, err := e.admin.Exec(t.Context(), `INSERT INTO device_certificate
		(id, tenant_id, device_id, product_key, device_name, issuer_id, serial_number, fingerprint,
		 certificate_pem, start_time, expire_time, revoked_at, revision, created_by, updated_by)
		SELECT gen_random_uuid(), tenant_id, gen_random_uuid(), product_key, 'load-'||n, issuer_id,
		       '8'||lpad(to_hex(n),31,'0'), encode(sha256(int4send(n)), 'hex'),
		       certificate_pem, start_time, expire_time, CASE WHEN n > $4 THEN now() END,
		       CASE WHEN n > $4 THEN 2 ELSE 1 END, 'system:pki', 'system:pki'
		FROM device_certificate CROSS JOIN generate_series($1::integer, $2::integer) AS n
		WHERE fingerprint = $3`, from, to, c.GetFingerprintSha256(), activeBindings)
	require.NoError(t, err)
	require.Equal(t, int64(to-from+1), tag.RowsAffected())
	_, err = e.admin.Exec(t.Context(), "ANALYZE device_certificate")
	require.NoError(t, err)
}

type pkiLoad struct {
	admin    []string
	tenant   string
	cert     *pkiv1.DeviceCertificate
	duration time.Duration
}

func (l pkiLoad) warmup(t *testing.T, nodes []pkiv1.InternalServiceClient, entries int) {
	t.Helper()
	for _, client := range nodes {
		_, err := client.ResolveCertificateBinding(t.Context(), &pkiv1.ResolveCertificateBindingRequest{
			TenantId: l.tenant, FingerprintSha256: l.cert.GetFingerprintSha256(),
		})
		require.NoError(t, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reply, err := nodes[0].ResolveCertificateRevocationList(ctx, &pkiv1.ResolveCertificateRevocationListRequest{
		IssuerId: l.cert.GetIssuerId(),
	})
	require.NoError(t, err)
	list, err := x509.ParseRevocationList(reply.GetCrlDer())
	require.NoError(t, err)
	require.Len(t, list.RevokedCertificateEntries, entries)
	inter, _ := pem.Decode([]byte(l.cert.GetCaChainPem()))
	require.NotNil(t, inter)
	ca, err := x509.ParseCertificate(inter.Bytes)
	require.NoError(t, err)
	require.NoError(t, list.CheckSignatureFrom(ca))
	t.Logf("签名和条数验证通过，吊销 %d 项，CRL %d 字节", entries, len(reply.GetCrlDer()))
}

func (l pkiLoad) measure(t *testing.T, nodes []pkiv1.InternalServiceClient, bindings []bindingSample, entries int) {
	t.Helper()
	l.warmup(t, nodes, entries)
	group, ctx := errgroup.WithContext(t.Context())
	ready := make([]int, len(l.admin))
	crls := make([][]time.Duration, len(nodes))
	start := time.Now().Add(200 * time.Millisecond)
	end := start.Add(l.duration)
	for i, addr := range l.admin {
		group.Go(func() error {
			for at := start; at.Before(end); at = at.Add(time.Second) {
				if err := waitPKI(ctx, at); err != nil {
					return err
				}
				if err := probePKI(ctx, addr); err != nil {
					return fmt.Errorf("副本 %d 就绪检查: %w", i+1, err)
				}
				ready[i]++
			}
			return nil
		})
	}
	at, interval, threshold := start, time.Second, 5*time.Second
	if len(bindings) > 0 {
		// 五分钟一次的周期拉取，放在窗口中点使请求与稳定的绑定负载重叠。
		at, interval, threshold = start.Add(l.duration/2), 5*time.Minute, time.Second
	}
	for i, client := range nodes {
		group.Go(func() error {
			return l.pullCRL(ctx, client, at, end, interval, &crls[i])
		})
	}
	var requests []time.Duration
	lag := make([]time.Duration, bindingWorkers)
	if len(bindings) > 0 {
		requests = make([]time.Duration, int(l.duration/time.Second)*bindingRPS)
		for worker := range bindingWorkers {
			group.Go(func() error {
				return l.bind(ctx, nodes[worker%len(nodes)], bindings, start, worker, requests, &lag[worker])
			})
		}
	}
	require.NoError(t, group.Wait())
	t.Logf("两副本 /readyz 成功次数 %v，失败 0", ready)
	for _, count := range ready {
		require.Equal(t, int(l.duration/time.Second), count)
	}
	if len(requests) > 0 {
		t.Logf("每秒调度 %d 次绑定查询，最大发起延迟 %s", bindingRPS, slices.Max(lag))
		checkPKILatency(t, "绑定查询", requests, 50*time.Millisecond)
	}
	for _, samples := range crls {
		require.NotEmpty(t, samples)
	}
	checkPKILatency(t, "CRL", slices.Concat(crls...), threshold)
}

// bind 按固定到达率分配调用，每个任务持有互不重叠的采样位置，排队过久的批次不算有效压测。
func (l pkiLoad) bind(ctx context.Context, client pkiv1.InternalServiceClient, bindings []bindingSample,
	start time.Time, worker int, samples []time.Duration, lag *time.Duration,
) error {
	for i := worker; i < len(samples); i += bindingWorkers {
		at := start.Add(time.Duration(i) * time.Second / bindingRPS)
		if err := waitPKI(ctx, at); err != nil {
			return err
		}
		sample := bindings[i%len(bindings)]
		began := time.Now()
		*lag = max(*lag, began.Sub(at))
		if *lag >= time.Second {
			return fmt.Errorf("第 %d 次绑定查询调度滞后 %s，未达到每秒 %d 次的压力", i+1, *lag, bindingRPS)
		}
		call, cancel := context.WithTimeout(ctx, time.Second)
		result, err := client.ResolveCertificateBinding(call, &pkiv1.ResolveCertificateBindingRequest{
			TenantId: l.tenant, FingerprintSha256: sample.Fingerprint,
		})
		cancel()
		samples[i] = time.Since(began)
		if err != nil {
			return fmt.Errorf("第 %d 次绑定查询: %w", i+1, err)
		}
		if result.GetDeviceId() != sample.DeviceID || result.GetIssuerId() != l.cert.GetIssuerId() {
			return errors.New("指纹的绑定不匹配")
		}
	}
	return nil
}

func (l pkiLoad) pullCRL(ctx context.Context, client pkiv1.InternalServiceClient,
	at, end time.Time, interval time.Duration, samples *[]time.Duration,
) error {
	var last int64
	for at.Before(end) {
		if err := waitPKI(ctx, at); err != nil {
			return err
		}
		began := time.Now()
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		result, err := client.ResolveCertificateRevocationList(call, &pkiv1.ResolveCertificateRevocationListRequest{
			IssuerId: l.cert.GetIssuerId(),
		})
		cancel()
		*samples = append(*samples, time.Since(began))
		if err != nil {
			return fmt.Errorf("第 %d 次 CRL 拉取: %w", len(*samples), err)
		}
		if result.GetNumber() <= last || result.GetIssuerId() != l.cert.GetIssuerId() || len(result.GetCrlDer()) == 0 {
			return errors.New("CRL 编号、签发者或内容异常")
		}
		last = result.GetNumber()
		at = began.Add(interval)
		if time.Now().After(end) {
			return nil
		}
	}
	return nil
}

func waitPKI(ctx context.Context, at time.Time) error {
	if delay := time.Until(at); delay > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

func probePKI(ctx context.Context, addr string) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("/readyz 返回 %s (%s)", resp.Status, body)
	}
	return nil
}

// checkPKILatency 使用向上取整的排名，四节点的周期 CRL 场景以最慢一次判定。
func checkPKILatency(t *testing.T, name string, samples []time.Duration, threshold time.Duration) {
	t.Helper()
	slices.Sort(samples)
	n := len(samples)
	p99 := samples[(n*99+99)/100-1]
	t.Logf("%s %d 次，失败 0，P50 %s、P99 %s、最大 %s", name, n, samples[(n-1)/2], p99, samples[n-1])
	assert.LessOrEqual(t, p99, threshold, "%s P99 高于 %s", name, threshold)
}

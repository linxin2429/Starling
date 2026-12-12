package oss

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// instrumentationName 是本包的 OpenTelemetry instrumentation 名称。
const instrumentationName = "github.com/linxin2429/Starling/pkg/oss"

// Deps 是 Client 的外部依赖，零值字段取默认实现。
type Deps struct {
	// Registerer 用于注册 iot_oss_* 指标；nil 表示不注册（指标仍会记录但不导出）。
	Registerer prometheus.Registerer
	// Clock 用于计时与预签名的签名时间；nil 表示系统时钟。
	Clock clock.Clock
	// TracerProvider 用于创建 span；nil 表示全局 TracerProvider（由 otelx.Setup 设置）。
	TracerProvider trace.TracerProvider
}

// Client 是对象存储客户端，并发安全。一个进程通常只创建一个，按用途经 Bucket 取得 bucket 句柄。
type Client struct {
	api     *s3.Client
	presign *s3.PresignClient
	signer  *v4.Signer
	clock   clock.Clock
	tracer  trace.Tracer
	metrics *ossMetrics
}

// Open 按配置创建客户端。不访问网络：对象存储是否可用由 Bucket.Checker 反映到就绪检查。
func Open(cfg Config, deps Deps) (*Client, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	m, err := newMetrics(deps.Registerer)
	if err != nil {
		return nil, err
	}
	clk := deps.Clock
	if clk == nil {
		clk = clock.Real()
	}
	tp := deps.TracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	public := s3.New(s3Options(cfg, cfg.publicEndpoint()))
	return &Client{
		api:     s3.New(s3Options(cfg, cfg.Endpoint)),
		presign: s3.NewPresignClient(public),
		signer:  newV4Signer(),
		clock:   clk,
		tracer:  tp.Tracer(instrumentationName),
		metrics: m,
	}, nil
}

// s3Options 构造 SDK 选项。凭据只来自配置：不读取环境变量与共享配置文件。
func s3Options(cfg Config, endpoint string) s3.Options {
	creds := aws.Credentials{AccessKeyID: cfg.AccessKey, SecretAccessKey: cfg.SecretKey, Source: "pkg/oss"}
	o := s3.Options{
		Region:       cfg.Region,
		BaseEndpoint: aws.String(endpoint),
		UsePathStyle: cfg.PathStyle,
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return creds, nil
		}),
		HTTPClient:       awshttp.NewBuildableClient().WithTimeout(cfg.RequestTimeout),
		RetryMaxAttempts: cfg.MaxAttempts,
	}
	if cfg.Checksum == ChecksumWhenRequired {
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	} else {
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenSupported
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenSupported
	}
	return o
}

// newV4Signer 与 s3 默认的预签名器相同：S3 的路径不做二次转义。
func newV4Signer() *v4.Signer {
	return v4.NewSigner(func(so *v4.SignerOptions) { so.DisableURIPathEscaping = true })
}

// signingTime 返回一次预签名的签名时间。SigV4 的 X-Amz-Date 只精确到秒，URL 在「签名时间（秒）+ 有效期」失效，
// 因此先截断到秒，签名与返回的过期时间都用这个值。
func (c *Client) signingTime() time.Time {
	return c.clock.Now().UTC().Truncate(time.Second)
}

// signAt 让本次预签名以 at 作为签名时间（不用 SDK 自取的当前时间）。
func (c *Client) signAt(at time.Time) func(*s3.PresignOptions) {
	return func(o *s3.PresignOptions) { o.Presigner = fixedTimePresigner{signer: c.signer, at: at} }
}

// fixedTimePresigner 以给定时间签名，使返回的过期时间与 URL 中的签名一致、测试可控。
type fixedTimePresigner struct {
	signer *v4.Signer
	at     time.Time
}

// PresignHTTP 实现 s3.HTTPPresignerV4。
func (p fixedTimePresigner) PresignHTTP(ctx context.Context, credentials aws.Credentials, r *http.Request,
	payloadHash, service, region string, _ time.Time, optFns ...func(*v4.SignerOptions),
) (string, http.Header, error) {
	return p.signer.PresignHTTP(ctx, credentials, r, payloadHash, service, region, p.at, optFns...)
}

// Bucket 返回 bucket 句柄。name 必须符合 S3 的 bucket 命名规则（3～63 位小写字母、数字、点与连字符）。
func (c *Client) Bucket(name string) (*Bucket, error) {
	if !validBucketName(name) {
		return nil, errors.New("oss: bucket 名称不合法")
	}
	return &Bucket{c: c, name: name}, nil
}

func validBucketName(name string) bool {
	if len(name) < 3 || len(name) > 63 {
		return false
	}
	for i := range len(name) {
		ch := name[i]
		alnum := ch >= 'a' && ch <= 'z' || ch >= '0' && ch <= '9'
		if !alnum && (ch != '-' && ch != '.' || i == 0 || i == len(name)-1) {
			return false
		}
	}
	return true
}

// Bucket 是一个 bucket 上的对象操作，并发安全。全部操作只接受经租户校验的 Key。
type Bucket struct {
	c    *Client
	name string
}

// Name 返回 bucket 名称。
func (b *Bucket) Name() string { return b.name }

// Checker 返回就绪检查项，名称为 s3:<bucket>：HeadBucket 成功即为就绪。bucket 不存在按 INTERNAL 报告
// （部署问题，计入 result="error"）。
func (b *Bucket) Checker() health.Checker {
	return health.Func("s3:"+b.name, func(ctx context.Context) error {
		return b.do(ctx, "head_bucket", func(ctx context.Context) error {
			_, err := b.c.api.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(b.name)})
			return mapHeadBucketError(err)
		})
	})
}

// do 执行一次操作：创建 span、映射错误、记录指标。span 属性不含对象键（LOG-50）。
func (b *Bucket) do(ctx context.Context, op string, fn func(ctx context.Context) error) error {
	ctx, span := b.c.tracer.Start(ctx, "oss."+op, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("oss.bucket", b.name), attribute.String("oss.op", op)))
	defer span.End()
	start := b.c.clock.Now()
	err := mapError(fn(ctx))
	result := resultOK
	switch {
	case errors.Is(err, ErrNotFound):
		result = resultNotFound
	case err != nil:
		result = resultError
		span.RecordError(err)
		span.SetStatus(codes.Error, errorx.ReasonOf(err))
	}
	metrics.AddCtx(ctx, b.c.metrics.requests.WithLabelValues(op, result), 1)
	metrics.ObserveCtx(ctx, b.c.metrics.duration.WithLabelValues(op), b.c.clock.Since(start).Seconds())
	return err
}

// checkKey 拒绝未经 TenantKey / CheckTenantKey 构造的键（程序员错误）。
func checkKey(k Key) error {
	if k.IsZero() {
		return errorx.Internal(errorx.ReasonInternal, "对象键未经租户校验构造")
	}
	return nil
}

package server

import (
	"context"
	"crypto/ed25519"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

type ingestRecoveryOptions struct {
	action, epoch, tenant, stream, manifest, approvals string
	product, path                                      string
	sequence                                           int64
}

// IngestRecoveryCommand 先生成待签清单，执行时再核实清单、两份独立签名及现场证据。
func IngestRecoveryCommand() *cobra.Command {
	var opts ingestRecoveryOptions
	cmd := &cobra.Command{
		Use:   "ingest-recovery inspect|apply",
		Short: "离线核实原位补证、物模型、主库时间线、旧代封存或新代切换",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return opts.run(cmd.Context(), cmd, args[0])
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.action, "action", "", "inspect 选择 repair、model、timeline、seal 或 activate")
	flags.StringVar(&opts.epoch, "epoch", "", "变更前正在使用的来源代次")
	flags.StringVar(&opts.tenant, "tenant", "", "补证或物模型恢复的租户 UUID")
	flags.StringVar(&opts.product, "product", "", "物模型恢复的产品 UUID")
	flags.StringVar(&opts.path, "path", "", "物模型恢复的属性路径")
	flags.StringVar(&opts.stream, "stream", "", "原位补证的物理流名")
	flags.Int64Var(&opts.sequence, "sequence", 0, "原位补证的原始序号")
	flags.StringVar(&opts.manifest, "manifest", "", "apply 所用的签名原文文件")
	flags.StringVar(&opts.approvals, "approvals", "", "两名审批人的独立签名文件")
	return cmd
}

type recoveryInput struct {
	action               string
	epoch                uuid.UUID
	key                  *coverage.ReplayWitness
	model                *coverage.ModelWitness
	manifest, signatures []byte
}

func (o ingestRecoveryOptions) read(mode string, keys map[uuid.UUID]ed25519.PublicKey,
	now time.Time,
) (recoveryInput, error) {
	var in recoveryInput
	if o.action != coverage.RecoverModel && (o.product != "" || o.path != "") {
		return in, coverage.ErrEvidence
	}
	switch mode {
	case "inspect":
		id, err := uuid.Parse(o.epoch)
		if err != nil || id.Version() != 7 || id.String() != o.epoch || o.manifest != "" || o.approvals != "" {
			return in, coverage.ErrEvidence
		}
		in.action, in.epoch = o.action, id
		if o.action == coverage.RecoverModel {
			return o.modelInput(id)
		}
		return o.inspectInput(in)
	case "apply":
		if !o.applyOnly() {
			return in, coverage.ErrEvidence
		}
		return o.approved(keys, now)
	}
	return in, coverage.ErrEvidence
}

func (o ingestRecoveryOptions) applyOnly() bool {
	return o.action == "" && o.epoch == "" && o.tenant == "" && o.stream == "" && o.sequence == 0
}

func (o ingestRecoveryOptions) inspectInput(in recoveryInput) (recoveryInput, error) {
	if o.action == coverage.Repair {
		tenant, err := uuid.Parse(o.tenant)
		if err != nil || tenant.Version() != 7 || tenant.String() != o.tenant || o.sequence <= 0 || o.stream == "" {
			return in, coverage.ErrEvidence
		}
		in.key = &coverage.ReplayWitness{TenantID: tenant, Stream: o.stream, Original: o.sequence}
		return in, nil
	}
	if o.tenant != "" || o.stream != "" || o.sequence != 0 {
		return in, coverage.ErrEvidence
	}
	switch o.action {
	case coverage.Seal, coverage.Timeline, coverage.Activate:
		return in, nil
	}
	return in, coverage.ErrEvidence
}

func (o ingestRecoveryOptions) modelInput(epoch uuid.UUID) (recoveryInput, error) {
	var in recoveryInput
	t, err := uuid.Parse(o.tenant)
	if err != nil || t.Version() != 7 || t.String() != o.tenant || o.stream != "" || o.sequence != 0 {
		return in, coverage.ErrEvidence
	}
	p, err := uuid.Parse(o.product)
	if err != nil || p.Version() != 7 || p.String() != o.product || o.path == "" || len(o.path) > 129 {
		return in, coverage.ErrEvidence
	}
	in.epoch, in.action = epoch, coverage.RecoverModel
	in.model = &coverage.ModelWitness{TenantID: t, ProductID: p, Path: o.path}
	return in, nil
}

func (o ingestRecoveryOptions) approved(keys map[uuid.UUID]ed25519.PublicKey,
	now time.Time,
) (recoveryInput, error) {
	var in recoveryInput
	var err error
	in.manifest, err = readRecoveryFile(o.manifest)
	if err != nil {
		return in, err
	}
	in.signatures, err = readRecoveryFile(o.approvals)
	if err != nil {
		return in, err
	}
	e, err := coverage.Endorse(in.manifest, in.signatures, keys, now)
	if err != nil {
		return in, err
	}
	in.action = e.Request.Action
	return in, nil
}

func readRecoveryFile(path string) ([]byte, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	const limit = 16384
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if len(raw) == 0 || len(raw) > limit {
		return nil, coverage.ErrEvidence
	}
	return raw, nil
}

func (o ingestRecoveryOptions) run(ctx context.Context, cmd *cobra.Command, mode string) (result error) {
	path, err := cmd.Flags().GetString("config")
	if err != nil {
		return err
	}
	c, err := conf.LoadRecovery(path)
	if err != nil {
		return err
	}
	keys, err := c.Keys()
	if err != nil {
		return err
	}
	clk := clock.Real()
	in, err := o.read(mode, keys, clk.Now())
	if err != nil {
		return err
	}
	pool, err := db.Open(ctx, c.Migrate.Config, db.WithName("ingest-recovery"), db.WithClock(clk))
	if err != nil {
		return err
	}
	defer pool.Close()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	recorder, err := audit.NewRecorder("data", writer, audit.WithClock(clk))
	if err != nil {
		return err
	}
	job := pg.Recovery{DB: pool, Clock: clk, Keys: keys, Audit: recorder}
	if in.action != coverage.Seal {
		job.Inspector, err = connectRecovery(ctx, &c, clk)
		if err != nil {
			return err
		}
		defer func() {
			result = errors.Join(result, job.Inspector.Conn.Close(context.WithoutCancel(ctx)))
		}()
	}
	if in.action == coverage.RecoverModel {
		src, closeModel, err := openRecoveryModel(ctx, path, clk)
		if err != nil {
			return err
		}
		defer func() { result = errors.Join(result, closeModel(context.WithoutCancel(ctx))) }()
		job.Models = src
	}
	if mode == "apply" {
		return job.Apply(ctx, in.manifest, in.signatures)
	}
	var payload []byte
	if in.model != nil {
		payload, err = job.InspectModel(ctx, in.epoch, in.model)
	} else {
		payload, err = job.Inspect(ctx, in.action, in.epoch, in.key)
	}
	if err != nil {
		return err
	}
	_, err = cmd.OutOrStdout().Write(payload)
	return err
}

func connectRecovery(ctx context.Context, c *conf.Recovery, clk clock.Clock) (*ingress.Inspector, error) {
	if err := c.ValidateSource(); err != nil {
		return nil, err
	}
	opts := c.Recovery
	b, err := proof.ReadBaseline(opts.BaselinePath)
	if err != nil {
		return nil, err
	}
	if opts.NATS.Partitions != len(b.Uplink) {
		return nil, coverage.ErrIdentity
	}
	conn, err := mq.Connect(ctx, opts.NATS)
	if err != nil {
		return nil, err
	}
	epoch, err := idgen.Parse(b.Epoch)
	if err != nil {
		return nil, err
	}
	return &ingress.Inspector{
		Conn: conn, Maintainer: conn, Clock: clk, Baseline: &b, Replicas: opts.Replicas, Pools: opts.ScriptPools,
		State: telemetry.NewState(conn, epoch),
	}, nil
}

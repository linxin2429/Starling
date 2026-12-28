package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/data/client"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

type prefixOptions struct {
	tenant, epoch, checkpoint string
	devices                   []string
	quiesced                  bool
}

// PrefixRepairCommand 使用 data-api 的受限数据库和 device 凭据，不启动后台任务或端口。
func PrefixRepairCommand() *cobra.Command {
	var opts prefixOptions
	cmd := &cobra.Command{
		Use: "repair-prefix", Short: "对已封流且排空的指定设备补建丢失的状态前缀", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			request, err := opts.parse()
			if err != nil {
				return err
			}
			path, err := cmd.Flags().GetString("config")
			if err != nil {
				return err
			}
			cfg, err := conf.LoadConfig(path)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 30*time.Second)
			defer cancel()
			n, err := runPrefixRepair(ctx, &cfg, request)
			if err != nil {
				return err
			}
			cmd.Printf("checkpoint=%s repaired=%d preserved=%d\n", request.CheckpointID, n, len(request.DeviceIDs)-n)
			return nil
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.tenant, "tenant", "", "本次单一租户 UUIDv7")
	flags.StringVar(&opts.epoch, "source-epoch", "", "当前接入来源代 UUIDv7")
	flags.StringVar(&opts.checkpoint, "checkpoint", "", "静止后取得的已完成接入检查点 UUIDv7")
	flags.StringSliceVar(&opts.devices, "device", nil, "本次补建设备 UUIDv7，可重复或逗号分隔，至多 100 台")
	flags.BoolVar(&opts.quiesced, "quiesced", false, "已核准停写、设备冻结、状态双端排空及缺口核清")
	return cmd
}

func (o prefixOptions) parse() (inspection.PrefixRepair, error) {
	var out inspection.PrefixRepair
	out.Quiesced = o.quiesced
	for i, v := range append([]string{o.tenant, o.epoch, o.checkpoint}, o.devices...) {
		id, err := uuid.Parse(v)
		if err != nil || id.String() != v {
			return out, errors.New("需要规范小写 UUIDv7")
		}
		switch i {
		case 0:
			out.TenantID = id
		case 1:
			out.SourceEpoch = id
		case 2:
			out.CheckpointID = id
		default:
			out.DeviceIDs = append(out.DeviceIDs, id)
		}
	}
	return out, out.Validate()
}

func runPrefixRepair(ctx context.Context, cfg *conf.Config, r inspection.PrefixRepair) (n int, err error) {
	if !cfg.Has(conf.UnitAPI) || cfg.Has(conf.UnitWriter) || cfg.DB.AllowPlatform {
		return 0, errors.New("修复仅允许使用独立 data-api 配置")
	}
	clk := clock.Real()
	pool, err := db.Open(ctx, cfg.DB, db.WithName("repair-prefix"), db.WithClock(clk))
	if err != nil {
		return 0, err
	}
	defer pool.Close()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: clk})
	recorder, err := audit.NewRecorder(conf.Name, writer, audit.WithClock(clk))
	if err != nil {
		return 0, err
	}
	store := pg.Control{Evidence: pg.Evidence{DB: pool, Clock: clk, Catalog: databaseCatalog()}, Audit: recorder}
	keys, err := cfg.ServiceToken.KeySet()
	if err != nil {
		return 0, err
	}
	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken.PrincipalTokenConfig, keys, clk, idgen.V7{})
	if err != nil {
		return 0, err
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, authn.DefaultServiceTokenRefreshBefore)
	if err != nil {
		return 0, err
	}
	conn, err := grpcx.Dial(cfg.Device, tokens)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	devices := client.Devices{RPC: devicev1.NewInternalServiceClient(conn)}
	return inspection.RepairPrefixes(ctx, &store, devices, r)
}

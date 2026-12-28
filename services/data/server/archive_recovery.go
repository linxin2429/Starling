package server

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

type archiveOptions struct {
	revision      int64
	request, from string
	verified      bool
}

// ArchiveRecoveryCommand 管理 iot_ops 归档核销的离线恢复状态。仅使用迁移作业凭据。
func ArchiveRecoveryCommand() *cobra.Command {
	var opts archiveOptions
	cmd := &cobra.Command{
		Use:   "archive-recovery status|begin|finish",
		Short: "在恢复归档库前冻结核销，在核查读端和真实留存范围后重新开放",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			change, err := opts.parse(args[0])
			if err != nil {
				return err
			}
			config, err := cmd.Flags().GetString("config")
			if err != nil {
				return err
			}
			cfg, err := conf.LoadMigration(config)
			if err != nil {
				return err
			}
			s, err := runArchiveRecovery(cmd.Context(), cfg.Migrate.Config, change)
			if err != nil {
				return err
			}
			cmd.Printf("revision=%d recovering=%t timeline_ok=%t trusted_from=%s request_id=%s\n", s.Revision,
				s.Recovering, s.TimelineOK, s.TrustedFrom.Format(time.RFC3339Nano), s.RequestID)
			return nil
		},
	}
	flags := cmd.Flags()
	flags.Int64Var(&opts.revision, "expected-revision", 0, "状态核对得到的修订号")
	flags.StringVar(&opts.request, "request-id", "", "本次操作的 UUIDv4，重试沿用")
	flags.StringVar(&opts.from, "trusted-from", "", "核准的 UTC 留存起点（RFC3339，精确到毫秒）")
	flags.BoolVar(&opts.verified, "verified", false, "已核查主库、读端、归档表及留存范围")
	return cmd
}

func (a archiveOptions) parse(op string) (*pg.ArchiveChange, error) {
	switch op {
	case "status":
		if a != (archiveOptions{}) {
			return nil, errors.New("status 不接受变更参数")
		}
		return nil, nil
	case "begin":
		if a.from != "" || a.verified {
			return nil, errors.New("begin 不接受已恢复标记和时间")
		}
	case "finish":
		if !a.verified || a.from == "" {
			return nil, errors.New("finish 需提供 --verified 和 --trusted-from")
		}
	default:
		return nil, errors.New("仅支持 status、begin、finish")
	}
	return a.change(op == "begin")
}

func (a archiveOptions) change(begin bool) (*pg.ArchiveChange, error) {
	id, err := uuid.Parse(a.request)
	if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 || id.String() != a.request || a.revision < 1 {
		return nil, errors.New("需要正修订和规范 UUIDv4 请求号")
	}
	change := &pg.ArchiveChange{ExpectedRevision: a.revision, RequestID: id, Begin: begin}
	if !change.Begin {
		at, err := time.Parse(time.RFC3339Nano, a.from)
		if err != nil || at.Location() != time.UTC || at.IsZero() || at.Nanosecond()%1e6 != 0 {
			return nil, errors.New("需要 UTC 毫秒精度的 RFC3339 留存起点")
		}
		change.TrustedFrom = at
	}
	return change, nil
}

func runArchiveRecovery(ctx context.Context, cfg db.Config, change *pg.ArchiveChange) (pg.ArchiveState, error) {
	clk := clock.Real()
	pool, err := db.Open(ctx, cfg, db.WithName("archive-recovery"), db.WithClock(clk))
	if err != nil {
		return pg.ArchiveState{}, err
	}
	defer pool.Close()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	recorder, err := audit.NewRecorder("data", writer, audit.WithClock(clk))
	if err != nil {
		return pg.ArchiveState{}, err
	}
	store := pg.Control{Evidence: pg.Evidence{DB: pool, Clock: clk}, Audit: recorder}
	if change == nil {
		return store.ArchiveStatus(ctx)
	}
	return store.ChangeArchive(ctx, *change)
}

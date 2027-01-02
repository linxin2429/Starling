package server

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/rule/conf"
	wd "github.com/linxin2429/Starling/services/rule/internal/data/workflow"
)

type recoveryOptions struct{ digest, operator string }

// SourceRecoveryCommand 核对并恢复封存的来源进度。inspect 只读，apply 只执行 inspect 核对过的状态。
func SourceRecoveryCommand() *cobra.Command {
	var opts recoveryOptions
	cmd := &cobra.Command{
		Use:   "source-recovery inspect|apply",
		Short: "流重建或连错 NATS 之后，核对并恢复封存的来源进度",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := opts.check(args[0]); err != nil {
				return err
			}
			path, err := cmd.Flags().GetString("config")
			if err != nil {
				return err
			}
			cfg, err := conf.LoadRecovery(path)
			if err != nil {
				return err
			}
			return opts.run(cmd.Context(), &cfg, args[0] == "apply", cmd.OutOrStdout())
		},
	}
	flags := cmd.Flags()
	flags.StringVar(&opts.digest, "expect", "", "apply 必填，inspect 输出的 digest")
	flags.StringVar(&opts.operator, "operator", "", "apply 必填，操作人标识，写入审计")
	return cmd
}

func (o recoveryOptions) check(action string) error {
	switch action {
	case "inspect":
		if o != (recoveryOptions{}) {
			return errors.New("inspect 不接受 --expect 和 --operator")
		}
		return nil
	case "apply":
		if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(o.digest) {
			return errors.New("apply 需要 --expect，取值为 inspect 输出的 digest")
		}
		if !regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`).MatchString(o.operator) {
			return errors.New("apply 需要 --operator，限 1～64 位字母、数字和 ._-，以字母或数字开头")
		}
		return nil
	default:
		return errors.New("仅支持 inspect、apply")
	}
}

func (o recoveryOptions) run(ctx context.Context, cfg *conf.Recovery, apply bool, out io.Writer) (result error) {
	clk := clock.Real()
	pool, err := db.Open(ctx, cfg.DB, db.WithName("source-recovery"), db.WithClock(clk))
	if err != nil {
		return err
	}
	defer pool.Close()
	bus, err := mq.Connect(ctx, cfg.NATS, mq.WithClock(clk))
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, bus.Close(context.WithoutCancel(ctx))) }()
	recorder, err := audit.NewRecorder(conf.Name,
		outbox.NewWriter(outbox.WriterOptions{Service: conf.Name, Clock: clk}), audit.WithClock(clk))
	if err != nil {
		return err
	}
	sources := &wd.Sources{Bus: bus, Store: wd.NewStore(wd.Options{DB: pool, Clock: clk, Audit: recorder})}
	var sealed wd.SealedSources
	if apply {
		sealed, err = sources.Recover(ctx, o.digest, o.operator)
	} else {
		sealed, err = sources.Sealed(ctx)
	}
	if err != nil {
		return err
	}
	// 连接地址可能带有凭据，只输出主机与端口，解析失败的错误也不能原样返回。
	addr, err := url.Parse(bus.NATS().ConnectedUrl())
	if err != nil {
		return errors.New("rule: 无法解析已连接的 NATS 地址")
	}
	report, err := json.Marshal(struct {
		NATS             string `json:"nats"`
		wd.SealedSources `json:",inline"`
	}{addr.Host, sealed}, jsontext.WithIndent("  "))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\n", report)
	return err
}

package pipeline

import (
	"context"
	"errors"
	"net"
	"net/http"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/scriptproxy"
)

func (j *job) scriptTokens() (*authn.ServiceTokenSource, error) {
	const kid = "productdev1"
	pem, err := devKey(j.l.root, kid)
	if err != nil {
		return nil, err
	}
	keys, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: kid, Keys: []authn.KeyConfig{{ID: kid, PrivateKey: string(pem)}},
	})
	if err != nil {
		return nil, err
	}
	issuer, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), keys, j.clk, idgen.V7{})
	if err != nil {
		return nil, err
	}
	return authn.NewServiceTokenSource(issuer, "product", authn.DefaultServiceTokenRefreshBefore)
}

func (j *job) calibrate(ctx context.Context) (int, error) {
	alias := "a"
	if j.l.Name == scriptAlloc {
		alias = "e"
	}
	p, err := j.cat.find(alias, "")
	if err != nil {
		return 0, err
	}
	vs, err := j.containers.replicas(ctx, "script-"+j.users[alias].Pool, 2)
	if err != nil {
		return 0, err
	}
	ip, _, err := j.containers.network(ctx, vs[0])
	if err != nil {
		return 0, err
	}
	return j.calibrateAt(ctx, p, net.JoinHostPort(ip, "9000"))
}

func (j *job) calibrateAt(ctx context.Context, p Product, address string) (int, error) {
	tokens, err := j.scriptTokens()
	if err != nil {
		return 0, err
	}
	cfg := grpcx.DefaultClientConfig("passthrough:///" + address)
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, tokens)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	const loops = 100000
	return scriptproxy.Calibrate(ctx, scriptv1.NewInternalServiceClient(conn), p.TenantID, p.ID,
		assets.RawScript(), assets.BusyFrame(loops), loops)
}

func (j *job) publish(ctx context.Context, x Product) error {
	token, err := j.users[x.Tenant].admin(ctx, j.g)
	if err != nil {
		return err
	}
	path := "products/" + x.ID + "/scriptDraft"
	draft := new(productv1.ScriptDraft)
	input := &productv1.ScriptDraft{Source: assets.RawScript() + "\n// load " + j.l.runID}
	if err := j.g.request(ctx, http.MethodPatch, path+"?updateMask=source", token, input, draft); err != nil {
		return err
	}
	body := &productv1.PublishScriptDraftRequest{Etag: draft.GetEtag()}
	out := new(productv1.ScriptVersion)
	if err := j.g.request(ctx, http.MethodPost, path+":publish", token, body, out); err != nil {
		return err
	}
	if out.GetName() == "" {
		return errors.New("未返回已发布脚本版本")
	}
	return nil
}

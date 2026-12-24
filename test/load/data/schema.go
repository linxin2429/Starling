package data

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	createdTable = "create"
	addedColumn  = "add"
	widerText    = "widen"
)

// model 三次发布先建表，再新增数值列，最后单独加宽字符串，保持其余结构不变。
func model(want shape) *productv1.ThingModel {
	out := &productv1.ThingModel{Properties: []*productv1.PropertyDefinition{{
		Identifier: "label", DisplayName: "标签", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
		DataType: &productv1.DataType{Type: productv1.DataType_TYPE_TEXT, Specs: &productv1.DataType_TextSpecs{
			TextSpecs: &productv1.TextSpecs{MaxLengthBytes: want.Width},
		}},
	}}}
	if want.Added {
		out.Properties = append(out.Properties, &productv1.PropertyDefinition{
			Identifier: "voltage", DisplayName: "电压", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
			DataType: &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE},
		})
	}
	return out
}

type publisher struct {
	clk                clock.Clock
	gateway, adapter   endpoint
	database, password string
	login              func(context.Context) (string, error)
}

func (p publisher) create(ctx context.Context, token string) (string, error) {
	product := &productv1.Product{
		DisplayName: "DDL-" + idgen.NewString(),
		NodeType:    productv1.NodeType_NODE_TYPE_DIRECT,
	}
	var out productv1.Product
	if err := p.gateway.call(ctx, token, http.MethodPost, "products", product, &out); err != nil {
		return "", err
	}
	raw, ok := strings.CutPrefix(out.GetName(), "products/")
	id, err := idgen.Parse(raw)
	if err != nil || !ok || id.String() != raw {
		return "", errors.New("产品服务未返回有效资源名")
	}
	return out.GetName(), nil
}

func (p publisher) publish(ctx context.Context, token, product string, want shape, version int64) (time.Time, error) {
	path := product + "/thingModelDraft"
	draft := &productv1.ThingModelDraft{ThingModel: model(want)}
	var draftResponse productv1.ThingModelDraft
	err := p.gateway.compute(ctx, p.clk, token, http.MethodPatch, path+"?updateMask=thing_model", draft, &draftResponse)
	if err != nil {
		return time.Time{}, fmt.Errorf("更新草稿: %w", err)
	}
	if draftResponse.GetEtag() == "" {
		return time.Time{}, errors.New("草稿缺少 etag")
	}
	before := p.clk.Now()
	event := &productv1.PublishThingModelDraftRequest{Etag: draftResponse.GetEtag()}
	var released productv1.ThingModelVersion
	if err := p.gateway.compute(ctx, p.clk, token, http.MethodPost, path+":publish", event, &released); err != nil {
		return time.Time{}, fmt.Errorf("发布物模型: %w", err)
	}
	if released.GetCreateTime().CheckValid() != nil || released.GetVersion() != version {
		return time.Time{}, errors.New("发布版本或提交时间无效")
	}
	// 版本与发布通知在同一事务内创建。用创建时间起算，包含事务提交和只读端可见性延迟。
	start := released.GetCreateTime().AsTime()
	if start.Before(before.Add(-time.Second)) || start.After(p.clk.Now()) {
		return time.Time{}, errors.New("发布端与采样时钟偏移过大")
	}
	return start, nil
}

func (p publisher) observe(ctx context.Context, product string, want shape, start time.Time) (time.Duration, error) {
	id, err := idgen.Parse(strings.TrimPrefix(product, "products/"))
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	stable := "prop_" + idgen.Compact(id)
	for {
		current, err := p.adapter.columns(ctx, p.database, stable, p.password)
		if err != nil {
			return 0, err
		}
		if current == want {
			return p.clk.Since(start), nil
		}
		if err := waitUntil(ctx, p.clk, p.clk.Now().Add(100*time.Millisecond)); err != nil {
			return 0, fmt.Errorf("列结构未收敛，最终状态 %+v，期望 %+v: %w", current, want, err)
		}
	}
}

type measurements map[string][]time.Duration

func (p publisher) evolve(ctx context.Context, count int) (measurements, error) {
	samples := make(measurements)
	var token string
	var next, refresh time.Time
	for range count {
		if !p.clk.Now().Before(refresh) {
			value, err := p.login(ctx)
			if err != nil {
				return nil, err
			}
			token, refresh = value, p.clk.Now().Add(5*time.Minute)
		}
		product, err := p.create(ctx, token)
		if err != nil {
			return nil, fmt.Errorf("创建独立测试产品: %w", err)
		}
		for i, stage := range []struct {
			name   string
			target shape
		}{
			{createdTable, shape{Width: 16}},
			{addedColumn, shape{Width: 16, Added: true}},
			{widerText, shape{Width: 256, Added: true}},
		} {
			if err := waitUntil(ctx, p.clk, next); err != nil {
				return nil, err
			}
			// 每租户 10 次/分钟，测量不包含等待发布配额的时间。
			next = p.clk.Now().Add(6100 * time.Millisecond)
			start, err := p.publish(ctx, token, product, stage.target, int64(i+1))
			if err != nil {
				return nil, err
			}
			delay, err := p.observe(ctx, product, stage.target, start)
			if err != nil {
				return nil, err
			}
			samples[stage.name] = append(samples[stage.name], delay)
		}
	}
	return samples, nil
}

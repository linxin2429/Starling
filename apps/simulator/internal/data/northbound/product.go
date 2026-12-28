package northbound

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/protocol/identity"
)

// CreateProduct 建立直连压测产品。解析脚本先于透传产品发布。
func (c *Client) CreateProduct(ctx context.Context, d scenario.Demand, name string) (provision.Product, error) {
	tenant := c.aliases[d.Tenant]
	auth := productv1.AuthType_AUTH_TYPE_DEVICE_SECRET
	if d.Auth == "x509" {
		auth = productv1.AuthType_AUTH_TYPE_X509
	}
	format := productv1.DataFormat_DATA_FORMAT_ALINK_JSON
	if d.Profile == "raw4" {
		format = productv1.DataFormat_DATA_FORMAT_RAW
	}
	model, err := assets.Model(d.Profile)
	if err != nil {
		return provision.Product{}, err
	}
	in := &productv1.Product{
		DisplayName: name, NodeType: productv1.NodeType_NODE_TYPE_DIRECT, DataFormat: format,
		Access: &productv1.AccessConfig{AuthTypes: []productv1.AuthType{auth}},
		Runtime: &productv1.RuntimeConfig{
			ValidationMode:  productv1.RuntimeConfig_VALIDATION_MODE_STRICT,
			OfflineDebounce: durationpb.New(5 * time.Second),
		},
	}
	if d.Profile == "json2" {
		in.Runtime.LateThreshold = durationpb.New(scenario.SampleThreshold)
	}
	var created productv1.Product
	if err := c.call(ctx, tenant, http.MethodPost, "products", in, &created); err != nil {
		return provision.Product{}, fmt.Errorf("创建产品: %w", err)
	}
	id, err := resource(created.GetName(), "products")
	if err != nil {
		return provision.Product{}, err
	}
	if err := c.publishModel(ctx, tenant, created.GetName(), model); err != nil {
		return provision.Product{}, err
	}
	if d.Profile == "raw4" {
		if err := c.publishScript(ctx, tenant, created.GetName()); err != nil {
			return provision.Product{}, err
		}
	}
	topic := &productv1.TopicClass{Path: "telemetry", Access: productv1.TopicClass_ACCESS_ALL}
	if err := c.call(ctx, tenant, http.MethodPost, created.GetName()+"/topicClasses", topic, nil); err != nil {
		return provision.Product{}, fmt.Errorf("创建 Topic 类: %w", err)
	}
	var p productv1.Product
	if err := c.call(ctx, tenant, http.MethodPost, created.GetName()+":publish",
		&productv1.PublishProductRequest{}, &p); err != nil {
		return provision.Product{}, fmt.Errorf("发布产品: %w", err)
	}
	if !validProduct(&p, created.GetName(), d.Profile) {
		return provision.Product{}, errors.New("发布产品的标识或版本不匹配")
	}
	var threshold int64
	if d.Profile == "json2" {
		if p.GetRuntime().GetLateThreshold().AsDuration() != scenario.SampleThreshold {
			return provision.Product{}, errors.New("双属性产品实际迟到阈值与采样计划不符")
		}
		threshold = scenario.SampleThreshold.Milliseconds()
	}
	return provision.Product{
		Key: d.Key, TenantID: tenant, ProductID: id, ProductKey: p.GetProductKey(), Profile: d.Profile,
		ScriptVersion:   p.GetScriptVersion(),
		DebounceMS:      p.GetRuntime().GetOfflineDebounce().AsDuration().Milliseconds(),
		LateThresholdMS: threshold,
	}, nil
}

func (c *Client) publishModel(ctx context.Context, tenant, name string, model []byte) error {
	path := name + "/thingModelDraft"
	var draft productv1.ThingModelDraft
	in := &productv1.ImportThingModelDraftRequest{Content: string(model)}
	if err := c.call(ctx, tenant, http.MethodPost, path+":import", in, &draft); err != nil {
		return fmt.Errorf("导入模型: %w", err)
	}
	publish := &productv1.PublishThingModelDraftRequest{Etag: draft.GetEtag(), AcknowledgeWarnings: true}
	if err := c.call(ctx, tenant, http.MethodPost, path+":publish", publish, nil); err != nil {
		return fmt.Errorf("发布模型: %w", err)
	}
	return nil
}

func (c *Client) publishScript(ctx context.Context, tenant, name string) error {
	path := name + "/scriptDraft"
	var draft productv1.ScriptDraft
	in := &productv1.ScriptDraft{Source: assets.RawScript()}
	if err := c.call(ctx, tenant, http.MethodPatch, path+"?updateMask=source", in, &draft); err != nil {
		return fmt.Errorf("更新解析脚本: %w", err)
	}
	publish := &productv1.PublishScriptDraftRequest{Etag: draft.GetEtag()}
	if err := c.call(ctx, tenant, http.MethodPost, path+":publish", publish, nil); err != nil {
		return fmt.Errorf("发布解析脚本: %w", err)
	}
	return nil
}

func validProduct(p *productv1.Product, name, profile string) bool {
	return p.GetName() == name && identity.ValidateProductKey(p.GetProductKey()) == nil &&
		p.GetState() == productv1.Product_STATE_PUBLISHED && p.GetRuntime().GetOfflineDebounce() != nil &&
		(profile != "raw4" || p.GetScriptVersion() > 0)
}

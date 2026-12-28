package workflow

import (
	"context"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/latest"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

// Projection 使用只读字段脚本，拒绝无共槽资格证明的最新值。
type Projection struct{ Reader *latest.Reader }

// Read 按设备合批读取，每字段分别核对证明和采样时间。
func (p Projection) Read(
	ctx context.Context, tenant string, fields map[string][]string,
) (map[string]map[string]wf.LatestObservation, error) {
	tid, err := idgen.Parse(tenant)
	if err != nil {
		return nil, err
	}
	request := make(map[uuid.UUID][]string, len(fields))
	for raw, names := range fields {
		device, e := idgen.Parse(raw)
		if e != nil {
			return nil, e
		}
		unique := map[string]bool{}
		for _, f := range names {
			key := propertyRoot(f)
			if !unique[key] {
				request[device] = append(request[device], key)
				unique[key] = true
			}
		}
	}
	values, err := p.Reader.GetManyFields(ctx, tid, request)
	if err != nil {
		return nil, err
	}
	result := make(map[string]map[string]wf.LatestObservation, len(values))
	for id, snapshot := range values {
		result[id.String()] = project(snapshot, fields[id.String()])
	}
	return result, nil
}

func propertyRoot(path string) string {
	if i := strings.IndexAny(path, ".["); i >= 0 {
		return path[:i]
	}
	return path
}

func project(snapshot latest.Snapshot, names []string) map[string]wf.LatestObservation {
	dst := make(map[string]ruleengine.Reading, len(snapshot.Values))
	for k, v := range snapshot.Values {
		proof, ok := snapshot.Proofs[k]
		if !ok || !proof.SampleTime.Equal(v.SampleTime) || proof.ProductID == uuid.Nil || proof.MID == uuid.Nil {
			continue
		}
		if !wire.Fields(dst, k, ruleengine.Reading{
			SampleTime: v.SampleTime, ModelVersion: proof.ModelVersion, Complete: snapshot.Complete, Eligible: true,
			Proven: true,
		}, v.Value) {
			return nil
		}
	}
	out := make(map[string]wf.LatestObservation, len(names))
	for _, path := range names {
		root := propertyRoot(path)
		if reason := snapshot.Missing[root]; reason != "" {
			out[path] = wf.LatestObservation{Reading: ruleengine.Reading{Reason: reason}}
			continue
		}
		if v, ok := dst[path]; ok {
			out[path] = wf.LatestObservation{ProductID: snapshot.Proofs[root].ProductID.String(), Reading: v}
		}
	}
	return out
}

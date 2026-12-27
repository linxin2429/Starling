package sdkdevice

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	device "github.com/linxin2429/Starling/sdk/device-go"
)

func (d *driver) register() error {
	if d.raw != nil {
		return errors.Join(d.client.HandleRaw(d.handleRaw, device.WithRawID(frameID),
			device.WithRawErrorEncoder(rawError)),
			d.client.HandleRawReply(d.rawReply))
	}
	return errors.Join(
		d.client.HandlePropertySet(d.set),
		d.client.HandlePropertyGet(d.get),
		d.client.HandleService("echo", d.service),
		d.client.HandleService("count", d.service),
		d.client.HandleService("slow", d.service))
}

func (d *driver) set(context.Context, device.PropertySet) error {
	d.handlers.Add(1)
	return nil
}

func (d *driver) get(_ context.Context, ids []string) (map[string]any, error) {
	n := d.handlers.Add(1)
	p := make(map[string]any, len(ids))
	for _, id := range ids {
		if id == "extra" {
			p[id] = "sample"
		} else {
			p[id] = n
		}
	}
	return p, nil
}

func (d *driver) service(ctx context.Context, call device.ServiceCall) (any, error) {
	return d.invoke(ctx, call.Service, call.Params)
}

func (d *driver) invoke(ctx context.Context, service string, data jsontext.Value) (any, error) {
	n := d.handlers.Add(1)
	if service == "count" {
		return event{n}, nil
	}
	var input event
	if err := json.Unmarshal(data, &input); err != nil {
		return nil, device.Error(400, "参数错误")
	}
	if service == "slow" {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-d.factory.clk.After(2 * time.Second):
		}
	}
	return input, nil
}

func (d *driver) handleRaw(ctx context.Context, b []byte) ([]byte, error) {
	f, err := parseFrame(b)
	if err != nil || f.kind != rawRequest {
		return nil, device.Error(400, "帧格式错误")
	}
	op := method(f.body)
	var out any
	switch op {
	case "thing.property.set":
		d.handlers.Add(1)
		out = struct{}{}
	case "thing.property.get":
		var input []string
		if err := json.Unmarshal(f.body[2:], &input); err != nil {
			return nil, device.Error(400, "参数错误")
		}
		out, err = d.get(ctx, input)
	default:
		out, err = d.invoke(ctx, strings.TrimPrefix(op, "thing.service."), f.body[2:])
	}
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(out, json.Deterministic(true))
	if err != nil {
		return nil, err
	}
	return response(f.id, f.body[:2], 200, data), nil
}

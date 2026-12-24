package northbound

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
)

// Latest 批量读取 seq。漏回、不完整或乱序的结果不能当成确定的最新值。
func (c *Client) Latest(ctx context.Context, tenant string, ids []string) (map[string]int64, error) {
	names := make([]string, len(ids))
	for i, id := range ids {
		names[i] = "devices/" + id + "/latestProperties"
	}
	params := url.Values{"names": names, "propertyIds": {"seq"}}
	var response datav1.BatchGetLatestPropertiesResponse
	path := "latestProperties:batchGet?" + params.Encode()
	if err := c.call(ctx, tenant, http.MethodGet, path, nil, &response); err != nil {
		return nil, err
	}
	rows := response.GetLatestProperties()
	if len(rows) != len(ids) {
		return nil, errors.New("最新值响应长度不符")
	}
	values := make(map[string]int64, len(ids))
	for i, id := range ids {
		row := rows[i]
		if row.GetName() != names[i] {
			return nil, errors.New("最新值响应设备不符")
		}

		if row.GetIncomplete() {
			values[id] = -1
			continue
		}
		for _, s := range row.GetSamples() {
			if s.GetPropertyId() == "seq" {
				values[id] = s.GetValue().GetIntValue()
			}
		}
	}
	return values, nil
}

func queryPage(filter, token string, size int) string {
	v := url.Values{"pageSize": {strconv.Itoa(size)}, "filter": {filter}}
	if token != "" {
		v.Set("pageToken", token)
	}
	return v.Encode()
}

// Online 只枚举本次运行产品。命中过多导致总数截断时，不将其当作精确快照。
func (c *Client) Online(ctx context.Context, tenant string, keys []string, token string, size int) (
	[]string, int, string, error,
) {
	clauses := make([]string, len(keys))
	for i, key := range keys {
		clauses[i] = fmt.Sprintf("product_key=%q", key)
	}
	filter := "state=STATE_ONLINE AND (" + strings.Join(clauses, " OR ") + ")"
	var response devicev1.ListDevicesResponse
	path := "devices?" + queryPage(filter, token, size)
	if err := c.call(ctx, tenant, http.MethodGet, path, nil, &response); err != nil {
		return nil, 0, "", err
	}
	if size == 1 && response.GetTotalSizeTruncated() {
		return nil, 0, "", errors.New("平台在线总数被截断")
	}
	ids := make([]string, len(response.GetDevices()))
	for i, d := range response.GetDevices() {
		id, err := resource(d.GetName(), "devices")
		if err != nil {
			return nil, 0, "", err
		}
		ids[i] = id
	}
	return ids, int(response.GetTotalSize()), response.GetNextPageToken(), nil
}

// Commands 只查询指定半开区间内创建的指令。
func (c *Client) Commands(ctx context.Context, tenant string, span verify.Span, token string) (
	[]verify.Command, string, error,
) {
	format := func(ms int64) string { return time.UnixMilli(ms).UTC().Format(time.RFC3339Nano) }
	filter := fmt.Sprintf("create_time >= %q AND create_time < %q", format(span.Start), format(span.End))
	var response commandv1.ListCommandsResponse
	path := "commands?" + queryPage(filter, token, 100)
	if err := c.call(ctx, tenant, http.MethodGet, path, nil, &response); err != nil {
		return nil, "", err
	}
	list := make([]verify.Command, len(response.GetCommands()))
	for i, v := range response.GetCommands() {
		cmd, err := fromProto(v)
		if err != nil {
			return nil, "", err
		}
		list[i] = cmd
	}
	return list, response.GetNextPageToken(), nil
}

// Command 用于识别在运行开始前创建、运行期间补发的指令。
func (c *Client) Command(ctx context.Context, tenant, id string) (*verify.Command, error) {
	var v commandv1.Command
	if err := c.call(ctx, tenant, http.MethodGet, "commands/"+url.PathEscape(id), nil, &v); err != nil {
		if status, ok := errors.AsType[statusError](err); ok && status.code == http.StatusNotFound {
			return nil, nil
		}
		return nil, err
	}
	cmd, err := fromProto(&v)
	return &cmd, err
}

func fromProto(v *commandv1.Command) (verify.Command, error) {
	id, err := resource(v.GetName(), "commands")
	if err != nil {
		return verify.Command{}, err
	}
	device, err := resource(v.GetDevice(), "devices")
	if err != nil {
		return verify.Command{}, err
	}
	if v.GetCreateTime().CheckValid() != nil {
		return verify.Command{}, errors.New("指令创建时间非法")
	}
	return verify.Command{
		ID: id, Device: device, State: strings.ToLower(strings.TrimPrefix(v.GetState().String(), "STATE_")),
		ErrorReason: v.GetErrorReason(), Revision: v.GetRevision(), ReplyCode: int(v.GetReplyCode()),
		Unconfirmed: v.GetDeliveryUnconfirmed(), CreatedMS: v.GetCreateTime().AsTime().UnixMilli(),
	}, nil
}

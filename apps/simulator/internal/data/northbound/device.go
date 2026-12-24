package northbound

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/protocol/identity"
)

// CreateDevices 每批响应只处理一次。证书设备只保存本地产生的密钥及其签发证书。
func (c *Client) CreateDevices(ctx context.Context, p *provision.Product, names []string,
) ([]provision.Credential, error) {
	a := c.accounts[p.TenantID]
	if a == nil || len(names) == 0 || len(names) > 500 {
		return nil, errors.New("无效的设备批次")
	}
	if err := a.create.Wait(ctx); err != nil {
		return nil, err
	}
	in := &devicev1.BatchCreateDevicesRequest{}
	for _, name := range names {
		d := &devicev1.Device{Product: "products/" + p.ProductID, DeviceName: name}
		in.Requests = append(in.Requests, &devicev1.CreateDeviceRequest{Device: d})
	}
	var resp devicev1.BatchCreateDevicesResponse
	if err := c.call(ctx, p.TenantID, http.MethodPost, "devices:batchCreate", in, &resp); err != nil {
		return nil, fmt.Errorf("批量创建设备: %w", err)
	}
	items := resp.GetDevices()
	if len(items) != len(names) {
		return nil, errors.New("批量创建响应数量不完整")
	}
	out := make([]provision.Credential, len(names))
	for i, name := range names {
		item := items[i]
		d := item.GetDevice()
		id, err := resource(d.GetName(), "devices")
		if err != nil {
			return nil, err
		}
		if d.GetProduct() != "products/"+p.ProductID || d.GetDeviceName() != name {
			return nil, errors.New("批量创建响应与请求不匹配")
		}
		out[i] = provision.Credential{ProductID: p.ProductID, DeviceID: id, DeviceName: name, Auth: p.Auth}
		if p.Auth == "x509" {
			if err := c.issue(ctx, p, &out[i]); err != nil {
				return nil, fmt.Errorf("签发设备证书: %w", err)
			}
		} else {
			out[i].Secret = item.GetDeviceSecret()
		}
	}
	return out, nil
}

func (c *Client) issue(ctx context.Context, p *provision.Product, d *provision.Credential) error {
	if c.cert == nil {
		return errors.New("未配置证书存储")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	cn := identity.ClientID(p.ProductKey, d.DeviceName)
	template := &x509.CertificateRequest{Subject: pkix.Name{CommonName: cn}}
	csr, err := x509.CreateCertificateRequest(rand.Reader, template, key)
	if err != nil {
		return err
	}
	in := &pkiv1.IssueDeviceCertificateRequest{
		ProductKey: p.ProductKey, DeviceName: d.DeviceName,
		CsrPem: string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr})),
	}
	var out pkiv1.DeviceCertificate
	if err := c.call(ctx, p.TenantID, http.MethodPost, "deviceCertificates:issue", in, &out); err != nil {
		return err
	}
	if out.GetDeviceName() != d.DeviceName || out.GetProductKey() != p.ProductKey {
		return errors.New("签发对象不匹配")
	}
	der, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return err
	}
	cert := out.GetCertificatePem() + "\n" + out.GetCaChainPem()
	return c.cert.SavePair(d, []byte(cert), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}))
}

// ChangeTime 返回平台在线设备的最近一次连接时间，供运行时抽样校时。
func (c *Client) ChangeTime(ctx context.Context, tenant, id string) (int64, error) {
	var d devicev1.Device
	if err := c.call(ctx, tenant, http.MethodGet, "devices/"+id, nil, &d); err != nil {
		return 0, err
	}
	s := d.GetConnectivity()
	if d.GetName() != "devices/"+id || s.GetState() != devicev1.DeviceConnectivity_STATE_ONLINE ||
		s.GetChangeTime() == nil {
		return 0, errors.New("抽样设备不在线或缺少状态时间")
	}
	return s.GetChangeTime().AsTime().UnixMilli(), nil
}

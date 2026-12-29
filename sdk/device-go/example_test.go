package device_test

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"time"

	device "github.com/linxin2429/Starling/sdk/device-go"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
)

// 上线前可以先提交测量值。WithCompletion 返回报文 ID，结束时通过回调交付结果。
func ExampleClient_ReportProperties() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 示例用随机密钥，接入平台时换为该设备的真实密钥。
	c, err := device.New(device.Config{
		ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-1",
		Credential: device.DeviceSecret(rand.Text()[:16] + rand.Text()[:16]),
		Endpoints:  []string{"tls://mqtt.example.org:8883"},
	})
	if err != nil {
		return
	}
	complete := make(chan error, 1)
	receipt, err := c.ReportProperties(ctx, device.Properties{"temperature": 22.5},
		device.WithCompletion(func(_ *device.Receipt, err error) { complete <- err }))
	if err != nil {
		return
	}
	fmt.Fprintln(os.Stdout, receipt.ID != "", c.Pending())
	cancel()
	fmt.Fprintln(os.Stdout, errors.Is(<-complete, context.Canceled), c.Pending())
	// Output:
	// true 1
	// true 0
}

// 文件存储能在重启后复用未过期且未淘汰的记录。不可重复执行的服务还须持久保存业务结果。
func ExampleClient_Run() {
	// 使用受信任的开发 CA 校验接入端证书，生产环境可以直接使用系统根。
	ca, err := os.ReadFile("mqtt-ca.pem")
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return
	}
	store, err := dedup.OpenFile("meter.dedup")
	if err != nil {
		return
	}
	defer store.Close()
	c, err := device.New(device.Config{
		ProductKey: "a1B2c3D4e5F", DeviceName: "meter",
		TLS:        &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		Credential: device.DeviceSecret(os.Getenv("DEVICE_SECRET")),
		Endpoints:  []string{"tls://mqtt.example.org:8883"},
	}, device.WithDedupStore(store))
	if err != nil {
		return
	}
	err = c.HandleService("echo", func(ctx context.Context, call device.ServiceCall) (any, error) {
		return call.Params, ctx.Err()
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if err = c.Run(ctx); errors.Is(err, device.ErrSessionTakenOver) {
		fmt.Fprintln(os.Stderr, "请检查是否有其他设备使用同一身份")
	}
}

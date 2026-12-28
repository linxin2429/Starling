package northbound

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/apps/simulator/internal/config"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type gateway struct {
	t                         *testing.T
	tenant, id, pid, key, mid string
	client                    *Client
	routes                    *http.ServeMux
	secret                    string
	nonces                    sync.Map
	csr                       chan *x509.CertificateRequest
}

func (g *gateway) SecretKey(context.Context, string) ([]byte, error) { return []byte(g.secret), nil }

func (g *gateway) Claim(_ context.Context, key string, _ time.Duration) (bool, error) {
	_, seen := g.nonces.LoadOrStore(key, true)
	return !seen, nil
}

func (g *gateway) SavePair(_ *provision.Credential, cert, key []byte) error {
	if string(cert) != "signed\nroot" {
		return errors.New("证书链不符")
	}
	b, _ := pem.Decode(key)
	if b == nil {
		return errors.New("密钥格式不符")
	}
	k, err := x509.ParseECPrivateKey(b.Bytes)
	if err != nil {
		return err
	}
	csr := <-g.csr
	if pub, ok := csr.PublicKey.(*ecdsa.PublicKey); !ok || !pub.Equal(k.Public()) {
		return errors.New("公私钥不匹配")
	}
	return nil
}

func newGateway(t *testing.T) *gateway {
	t.Helper()
	g := &gateway{
		t: t, tenant: idgen.NewString(), id: idgen.NewString(), pid: idgen.NewString(), mid: idgen.NewString(),
		key: "testproduct00002", routes: http.NewServeMux(), secret: rand.Text(), csr: make(chan *x509.CertificateRequest, 1),
	}
	clk := clock.Real()
	verifier, err := authn.NewAKSKVerifier(authn.DefaultAKSKConfig(), g, g, clk)
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ak, e := verifier.Verify(r.Context(), r)
		if !assert.NoError(t, e) || !assert.Equal(t, "simulator", ak) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		assert.Empty(t, r.Header.Get("Idempotency-Key"))
		g.routes.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	cfg := config.Northbound{URL: srv.URL, Accounts: map[string]config.Account{
		"demo": {TenantID: g.tenant, AccessKey: "simulator", SecretKey: g.secret},
	}}
	g.client, err = New(cfg, clk, g)
	require.NoError(t, err)
	t.Cleanup(g.client.Close)
	return g
}

func (g *gateway) respond(w http.ResponseWriter, out proto.Message) {
	data, err := protojson.Marshal(out)
	if assert.NoError(g.t, err) {
		_, err = w.Write(data)
		assert.NoError(g.t, err)
	}
}

func (g *gateway) decode(r *http.Request, v proto.Message) {
	b, err := io.ReadAll(r.Body)
	assert.NoError(g.t, err)
	assert.NoError(g.t, protojson.Unmarshal(b, v))
}

func (g *gateway) productRoutes(d scenario.Demand) {
	const base = "/api/v1/products"
	path := base + "/" + g.pid
	p := &productv1.Product{
		Name: "products/" + g.pid, ProductKey: g.key, State: productv1.Product_STATE_PUBLISHED,
		Runtime: &productv1.RuntimeConfig{OfflineDebounce: durationpb.New(5 * time.Second)},
	}
	if d.Profile == "raw4" {
		p.ScriptVersion = 1
	}
	if d.Profile == "json2" {
		p.Runtime.LateThreshold = durationpb.New(scenario.SampleThreshold)
	}
	g.routes.HandleFunc("POST "+base, func(w http.ResponseWriter, r *http.Request) {
		var input productv1.Product
		g.decode(r, &input)
		assert.Equal(g.t, "fixture", input.GetDisplayName())
		assert.Equal(g.t, productv1.RuntimeConfig_VALIDATION_MODE_STRICT, input.GetRuntime().GetValidationMode())
		if d.Profile == "json2" {
			assert.Equal(g.t, scenario.SampleThreshold, input.GetRuntime().GetLateThreshold().AsDuration())
		}
		if d.Profile == "raw4" {
			assert.Equal(g.t, productv1.DataFormat_DATA_FORMAT_RAW, input.GetDataFormat())
		}
		if d.Auth == "x509" {
			assert.Equal(g.t, []productv1.AuthType{productv1.AuthType_AUTH_TYPE_X509}, input.GetAccess().GetAuthTypes())
		}
		g.respond(w, p)
	})
	g.routes.HandleFunc("POST "+path+"/thingModelDraft:import", func(w http.ResponseWriter, r *http.Request) {
		var input productv1.ImportThingModelDraftRequest
		g.decode(r, &input)
		model, err := assets.Model(d.Profile)
		assert.NoError(g.t, err)
		assert.JSONEq(g.t, string(model), input.GetContent())
		g.respond(w, &productv1.ThingModelDraft{Etag: "tsl"})
	})
	g.routes.HandleFunc("POST "+path+"/thingModelDraft:publish", func(w http.ResponseWriter, r *http.Request) {
		var input productv1.PublishThingModelDraftRequest
		g.decode(r, &input)
		assert.True(g.t, input.GetAcknowledgeWarnings())
		assert.Equal(g.t, "tsl", input.GetEtag())
		w.WriteHeader(http.StatusOK)
	})
	g.routes.HandleFunc("PATCH "+path+"/scriptDraft", func(w http.ResponseWriter, r *http.Request) {
		var draft productv1.ScriptDraft
		g.decode(r, &draft)
		assert.Equal(g.t, "raw4", d.Profile)
		assert.Equal(g.t, "source", r.URL.Query().Get("updateMask"))
		assert.Equal(g.t, assets.RawScript(), draft.GetSource())
		g.respond(w, &productv1.ScriptDraft{Etag: "raw"})
	})
	g.routes.HandleFunc("POST "+path+"/scriptDraft:publish", func(w http.ResponseWriter, r *http.Request) {
		var input productv1.PublishScriptDraftRequest
		g.decode(r, &input)
		assert.Equal(g.t, "raw", input.GetEtag())
		w.WriteHeader(http.StatusOK)
	})
	g.routes.HandleFunc("POST "+path+"/topicClasses", func(w http.ResponseWriter, r *http.Request) {
		var input productv1.TopicClass
		g.decode(r, &input)
		assert.Equal(g.t, "telemetry", input.GetPath())
		w.WriteHeader(http.StatusOK)
	})
	g.routes.HandleFunc("POST "+path+":publish", func(w http.ResponseWriter, _ *http.Request) { g.respond(w, p) })
}

func (g *gateway) deviceRoutes() {
	g.routes.HandleFunc("POST /api/v1/devices:batchCreate", func(w http.ResponseWriter, r *http.Request) {
		var input devicev1.BatchCreateDevicesRequest
		g.decode(r, &input)
		if !assert.Len(g.t, input.GetRequests(), 1) {
			return
		}
		d := input.GetRequests()[0].GetDevice()
		assert.Equal(g.t, "products/"+g.pid, d.GetProduct())
		assert.Equal(g.t, "d1", d.GetDeviceName())
		d.Name = "devices/" + g.id
		b, err := protojson.Marshal(d)
		assert.NoError(g.t, err)
		_, err = io.WriteString(w, `{"devices":[{"device":`+string(b)+`,"deviceSecret":"`+rand.Text()+`"}]}`)
		assert.NoError(g.t, err)
	})
	g.routes.HandleFunc("POST /api/v1/deviceCertificates:issue", func(w http.ResponseWriter, r *http.Request) {
		var input pkiv1.IssueDeviceCertificateRequest
		g.decode(r, &input)
		b, _ := pem.Decode([]byte(input.GetCsrPem()))
		if !assert.NotNil(g.t, b) {
			return
		}
		csr, err := x509.ParseCertificateRequest(b.Bytes)
		if !assert.NoError(g.t, err) {
			return
		}
		assert.NoError(g.t, csr.CheckSignature())
		assert.Equal(g.t, g.key+".d1", csr.Subject.CommonName)
		g.csr <- csr
		g.respond(w, &pkiv1.DeviceCertificate{DeviceName: "d1", ProductKey: g.key, CertificatePem: "signed", CaChainPem: "root"})
	})
}

func TestPrepare(t *testing.T) {
	for _, tc := range []struct{ profile, auth string }{{"raw4", "secret"}, {"json4", "x509"}, {"json2", "secret"}} {
		t.Run(tc.profile, func(t *testing.T) {
			g := newGateway(t)
			d := scenario.Demand{Key: scenario.Key{Tenant: "demo", Product: tc.profile, Auth: tc.auth}, Profile: tc.profile}
			g.productRoutes(d)
			g.deviceRoutes()
			p, err := g.client.CreateProduct(t.Context(), d, "fixture")
			require.NoError(t, err)
			require.Equal(t, g.pid, p.ProductID)
			require.EqualValues(t, 5000, p.DebounceMS)
			if tc.profile == "json2" {
				require.Equal(t, scenario.SampleThreshold.Milliseconds(), p.LateThresholdMS)
			}
			creds, err := g.client.CreateDevices(t.Context(), &p, []string{"d1"})
			require.NoError(t, err)
			require.Equal(t, g.id, creds[0].DeviceID)
			require.Equal(t, tc.auth == "secret", creds[0].Secret != "")
			_, err = g.client.CreateDevices(t.Context(), &p, nil)
			require.Error(t, err)
		})
	}
}

func TestFailures(t *testing.T) {
	_, err := New(config.Northbound{URL: "://"}, clock.Real(), nil)
	require.Error(t, err)
	g := newGateway(t)
	g.routes.HandleFunc("GET /api/v1/devices/", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "json"):
			_, _ = io.WriteString(w, "invalid")
		case strings.HasSuffix(r.URL.Path, "missing"):
			_, _ = io.WriteString(w, "{}")
		default:
			http.Error(w, g.secret, http.StatusUnauthorized)
		}
	})
	for _, id := range []string{"json", "missing", "rejected"} {
		_, err = g.client.ChangeTime(t.Context(), g.tenant, id)
		require.Error(t, err)
		require.NotContains(t, err.Error(), g.secret)
	}
	_, err = g.client.ChangeTime(t.Context(), "other", "bad")
	require.Error(t, err)
	_, err = g.client.CreateProduct(t.Context(), scenario.Demand{Profile: "bad"}, "")
	require.Error(t, err)
	_, err = resource("bad", "products")
	require.Error(t, err)
}

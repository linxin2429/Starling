package testutil

import (
	"iter"
	"slices"
)

// SecurityOrigin 固定安全样本的发布者、种类和范围，编号按跨服务契约 §7.1。
type SecurityOrigin struct {
	Source, Kind, Scope string
	KindID, ScopeID     int32
}

// SecurityOrigins 独立列出合法组合，用来交叉核对契约、消费、策略与内核。
func SecurityOrigins() []SecurityOrigin {
	return []SecurityOrigin{
		{"iam", "AUTH_FAILURE", "IAM", 1, 1},
		{"device", "AUTH_FAILURE", "MQTT", 1, 2},
		{"device", "CONNECTION_FLAP", "MQTT", 2, 2},
		{"pki", "CERT_EXPIRING", "LEAF", 3, 3},
		{"device", "QUOTA_NEAR_LIMIT", "DEVICE_COUNT", 4, 4},
		{"device", "REGISTRATION_ANOMALY", "REGISTRATION", 5, 5},
		{"pki", "CERT_EXPIRING", "TENANT_CA", 3, 6},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_PRODUCTS", 4, 7},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_TSL_BYTES", 4, 8},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_RULES", 4, 9},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_FILE_BYTES", 4, 10},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_FIRMWARE_BYTES", 4, 11},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_QUEUED_COMMANDS", 4, 12},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_CONNECTIONS", 4, 13},
		{"data", "QUOTA_NEAR_LIMIT", "QUOTA_DAILY_MESSAGES", 4, 14},
	}
}

// SecurityMatrix 枚举所有组合，另加未登记的来源、种类和配额范围。
func SecurityMatrix() iter.Seq2[SecurityOrigin, bool] {
	return func(yield func(SecurityOrigin, bool) bool) {
		valid := SecurityOrigins()
		kinds := map[int32]string{99: "UNKNOWN"}
		scopes := map[int32]string{99: "QUOTA_UNKNOWN"}
		for _, test := range valid {
			kinds[test.KindID], scopes[test.ScopeID] = test.Kind, test.Scope
		}
		for _, source := range []string{"iam", "device", "pki", "data", "unknown"} {
			for k, kind := range kinds {
				for s, scope := range scopes {
					origin := SecurityOrigin{source, kind, scope, k, s}
					if !yield(origin, slices.Contains(valid, origin)) {
						return
					}
				}
			}
		}
	}
}

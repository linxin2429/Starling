package conf

import "github.com/linxin2429/Starling/pkg/conf"

// SecretPolicy 屏蔽本地固定凭据。由部署生成的其他材料通过 app.dev_secret_sha256 补充。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
		"0d76ad90868c0a40016e48c302d434242fdeddc7dbad98e5466a63ee4b245695", // IOT_VALKEY_DATA_WRITER_PASSWORD
		"b136aec0eb7a0b3973fa147238bf8d0b9ea867b65eed3d48dfa0102aeca90722", // IOT_TDENGINE_WRITER_PASSWORD
		"a2b98e79d6d6c332aa24df313682d8482e48faedfd1fc5827f5af413aad836d6", // IOT_TDENGINE_READER_PASSWORD
	}}
}

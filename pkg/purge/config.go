// Package purge 供清理参与方与编排方使用。
package purge

// Config 定义清理专用凭据。PKI 还需用于证书保留期清理，在服务入口单独检查必填。
type Config struct {
	// DB 只供本服务的清理角色使用，不修改应用连接。
	DB struct {
		// Password 由 PURGE__DB__PASSWORD_FILE 注入，默认空，禁用清理的服务通常可省略。
		Password string `koanf:"password" secret:"optional"`
	} `koanf:"db"`
}

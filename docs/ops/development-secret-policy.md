# 开发密钥拒绝清单

适用于 P1 服务和 iotctl。`staging` 和 `prod` 使用同一套凭据检查，`dev` 和 `test` 可继续使用开发材料。运行环境仍由服务的 `app.env` 或 iotctl 的 `env` 决定。

## 本地登记

在仓库根目录运行 `make env`。命令会准备本地开发凭据，最后由 `deploy/compose/register-dev-secrets.sh` 写出 `deploy/compose/data/secrets/dev-secret.sha256`。本地 Compose 将此文件只读挂到 `/run/secrets/dev-secret.sha256`。脚本只处理指定的本地材料目录，生产密钥和生产凭据目录不得作为脚本输入。

| 材料 | 指纹输入 |
|---|---|
| `keys/*.key`、`keys/*.pub` | Ed25519 的 PKCS#8 私钥或 PKIX 公钥解码后的 DER |
| `pki/ca/*.crt` | 每张证书的 DER，包含根和中间 CA |
| 本地 `*_kek`、`pki/kek.keys` | 完整密钥环文本及每个版本解码后的 32 字节 KEK |
| 本地服务口令、令牌、HMAC 密钥及分页签名密钥 | 去掉尾部换行的配置值 |

仅同步摘要清单。开发私钥、KEK、CA 密封包和 `.env` 留在原机器。脚本在本地签名密钥对的 PEM 前添加 `# Starling Local Development` 说明行，密钥字节不变。完整文件误拷时可据此拒绝，去掉说明或重排换行后仍由 DER 指纹拦截。PKI 另检查证书主题的 `Starling Local Development` 组织名。清单不会读取 CA 私钥。

## 发布与轮换

1. 收集本次发布涉及的开发环境清单和上次已发布的清单。每行应为 64 个十六进制字符。用 `LC_ALL=C sort -u` 合并，保留退役密钥的摘要。生产部署保留清单的来源和版本，按 Secret 管理访问权限。
2. 将合并文件以只读 Secret 卷挂载。服务配置 `IOT_<SVC>_APP__DEV_SECRET_SHA256_FILE=/run/secrets/dev-secret.sha256`，iotctl 配置 `IOT_IOTCTL_DEV_SECRET_SHA256_FILE=/run/secrets/dev-secret.sha256`。迁移、IAM 引导和 PKI 导入作业与常驻服务使用同一清单。
3. 先部署独立凭据并滚动重启，再执行相关运维作业。验证 PKI 导入与启动时，签发链的根和中间 CA 都会在解封前检查。恢复旧库后，PKI 在监听前检查当前签发材料，签发、CRL 和密钥重包裹时也检查对应链。
4. 更新开发密钥后再次运行 `make env`，重新同步清单并重启服务。清单在启动时加载，不会自动跨机器传播。

未配置清单时，内置弱口令规则、服务固定指纹、固定 KEK 原始字节、开发 PEM 标记和开发 CA 组织名仍会生效。随机生成且没有标记的凭据需要先同步指纹才能识别。禁止把未登记的开发凭据用于共享环境。

## 故障处置

| 现象 | 操作 |
|---|---|
| `dev_secret_sha256` 清单为空、不可读或格式非法 | 检查 Secret 的挂载路径和权限，恢复最近一份完整清单，再追加新摘要 |
| 密钥检查提示禁用指纹、开发标记或弱口令 | 按错误中的配置键定位 Secret，生成独立凭据，轮换后重启。不要输出配置内容 |
| PKI 导入或启动检查失败 | 核对 CA 公开证书的 SHA-256、签发环境及 KMS 配置，恢复同一环境的可信签发链和密封材料 |
| 回滚发布 | 使用上一版独立凭据及包含全部已禁用摘要的清单，按滚动流程回退。不得通过切换到 `dev` 跳过校验 |

## 回归

在仓库内运行 `go test ./pkg/conf ./apps/iotctl/internal/config ./services/pki/conf`。测试动态生成密钥和证书，验证重新编码、变更 KEK 版本、轮换、错误脱敏及正常凭据放行。具备 Docker 时运行 `go test -race -tags integration ./services/pki/server ./services/iam/server ./apps/iotctl/internal/cli`，验证真实导入、启动和引导命令。

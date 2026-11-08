// Package crypto 提供平台统一的密码学基础能力：
//
//   - Keyring：本地多版本 AES-256-GCM 密钥环（开发环境的 KEK，生产模式禁止使用）；
//   - KMS：密钥加密密钥（KEK）的抽象，提供本地实现 LocalKMS 与 OpenBao / Vault Transit 实现 TransitKMS；
//   - Envelope：按租户隔离数据密钥（DEK）的信封加密，密文带版本号，支持 KEK 轮换（Rewrap）与 DEK 轮换（重加密）；
//   - PasswordHasher：argon2id 口令哈希（PHC 字符串格式）；
//   - HMAC-SHA256、安全随机数与常量时间比较。
//
// 密钥层次与职责见安全编码规范第 3 节（SEC-20～SEC-23）：KEK 明文永不离开 KMS；DEK 按租户隔离，
// 被 KEK 加密后由使用它的服务保存在自己的库中（实现 DEKStore）；字段密文使用 AES-256-GCM，
// AAD 绑定租户、表名、列名与行 ID，防止密文在行或租户之间被替换。
//
// 服务在自己的库中保存 wrapped DEK 的推荐表结构（列含义与 WrappedDEK 一一对应）：
//
//	CREATE TABLE tenant_data_keys (
//	    id          uuid        NOT NULL PRIMARY KEY,
//	    tenant_id   uuid        NOT NULL,
//	    version     integer     NOT NULL,
//	    wrapped     bytea       NOT NULL,
//	    kek_version integer     NOT NULL,
//	    created_at  timestamptz NOT NULL,
//	    updated_at  timestamptz NOT NULL,
//	    created_by  text        NOT NULL,
//	    updated_by  text        NOT NULL,
//	    UNIQUE (tenant_id, version)
//	);
//
// 本包的密文格式（Keyring 与 Envelope 共用）是存储契约，已发布的格式版本不得修改语义：
//
//	0x01 | key_version（4 字节，大端）| nonce（12 字节）| AES-256-GCM 密文与 16 字节认证标签
//
// 其中格式字节与 key_version 同时作为 GCM 的附加认证数据，防止篡改版本字段。
package crypto

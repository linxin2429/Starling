# 运维手册：apigw 内部令牌密钥轮换

| 项目 | 内容 |
|---|---|
| 适用场景 | 计划内轮换或私钥疑似泄露后的紧急轮换：apigw 签发内部主体令牌（受众 `iam` 与 `internal`）使用的 Ed25519 私钥 |
| 所属服务 | `services/apigw`（签发方）；校验方为 iam 及全部登记在后端登记表中的服务 |
| 执行人 | 平台运维，apigw 与 iam 服务负责人配合 |
| 所需权限 | apigw 与各校验方的配置与 secret；`iotctl` |
| 最后验证 | 未演练（2026-12-05 随 0044 编写） |

## 1. 背景

apigw 为每个已认证或匿名的北向请求签发 60 秒寿命的内部主体令牌（ADR-0027），后端只接受登记过的 kid，且 kid 与「服务名 + 允许的主体类型」绑定：apigw 的 kid 允许 `user`、`app`、`service`，因此可以代表任意用户（含平台超级管理员），是高价值目标（设计 §13 Q4）。私钥只挂载到 apigw；iam 与其他校验方只持有公钥。

apigw 的配置（`configs/apigw.yaml`）：

```yaml
principal_token:
  active: apigwdev1          # 当前签名 kid，必须配置私钥
  keys:
    apigwdev1:
      private_key: ...       # 经 IOT_APIGW_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PRIVATE_KEY_FILE 注入
```

kid 只能是小写字母数字（`pkg/conf` 会把环境变量键转为小写）。生产模式拒绝本地开发密钥（`DevSecretFingerprints`）。

## 2. 轮换顺序

```mermaid
sequenceDiagram
  autonumber
  participant O as 运维
  participant V as 全部校验方（iam 与已接入的后端）
  participant G as apigw
  O->>O: iotctl jwt keypair 生成新 kid
  O->>V: 登记新 kid 公钥与策略 [user, app, service]，滚动重启
  O->>G: 加入新 kid 私钥，active 切换为新 kid，滚动重启
  O->>O: 等待 ≥ 65 秒（令牌寿命 60 秒 + leeway 5 秒）
  O->>V: 删除旧 kid，滚动重启
  O->>G: 删除旧 kid 私钥，销毁旧私钥
```

1. **生成**：`iotctl jwt keypair --dir <密钥目录> --kid apigwprod2`（[iotctl 运维手册](../../iotctl.md)）。
2. **先发布到全部校验方**：在 iam 配置中增加新 kid（其他已接入 apigw 的后端同样登记，见设计附录 A G-N-1）：

   ```yaml
   principal_token:
     keys:
       apigwprod2:
         service: apigw
         principal_types: [user, app, service]
   ```

   公钥经 `IOT_IAM_PRINCIPAL_TOKEN__KEYS__APIGWPROD2__PUBLIC_KEY_FILE` 注入。全部校验方滚动重启完成后再进入下一步。**顺序不能反**：apigw 先切换会让尚未登记新 kid 的校验方拒绝全部请求（401，经 apigw 表现为后端 `UNAUTHENTICATED`）。
3. **切换 apigw**：加入新 kid 的私钥（`IOT_APIGW_PRINCIPAL_TOKEN__KEYS__APIGWPROD2__PRIVATE_KEY_FILE`），把 `principal_token.active` 改为 `apigwprod2`，滚动重启 apigw。滚动期间新旧副本分别用两个 kid 签发，校验方都接受。
4. **宽限**：等待至少 65 秒，让旧 kid 签发的令牌全部过期。
5. **清理**：从全部校验方删除旧 kid 并滚动重启；从 apigw 删除旧私钥配置，销毁旧私钥。

## 3. 紧急轮换（私钥疑似泄露）

- 按第 2 节执行，但第 4 步的宽限只需覆盖 apigw 的滚动重启时间；第 5 步完成前，泄露的私钥仍能签出被接受的令牌。
- 泄露期间的影响评估：内部令牌不经过 apigw 的吊销与封禁判定，持有私钥者可直接调用后端。按 iam 的审计（`source`、`actor`）与后端访问日志核查泄露窗口内的调用，按[安全策略](../../../../SECURITY.md)处理。
- 同时检查 iam 的 `IotIamAccessKeyResolveDenied`：持有 apigw 私钥者以服务主体调用 iam 内部接口时，白名单只放行 `ResolveAccessKey` 与 `ListTenantStates`。

## 4. 验证

```promql
# apigw 签发正常（error 不增长）
sum by (audience, type, result) (rate(iot_apigw_principal_tokens_issued_total[5m]))
# 后端没有因 kid 未知而拒绝（经 apigw 的 401 不应突增）
sum by (code) (rate(iot_http_requests_total{service="apigw", server="api"}[5m]))
```

本地全栈：修改 `configs/apigw.yaml` 与 `configs/iam.yaml` 后依次 `make up`，执行 `make e2e` 确认经 apigw 的调用正常。

## 5. 本地环境

- 本地 kid 为 `apigwdev1`，密钥对由 `make env` 生成在 `deploy/compose/data/secrets/keys/`（已存在则跳过）；不要删除该目录下的密钥文件，否则 iam 与 apigw 需要一起重建。
- compose 中 apigw 只挂载自己的私钥（secret `principal_apigwdev1_key`），iam 只挂载公钥。

## 6. 相关链接

- [ADR-0027 内部主体令牌密钥](../../../adr/0027-internal-principal-token-keys.md)
- [iam 密钥轮换](../iam/key-rotation.md) 第 3 节
- [apigw 设计](../../../design/apigw.md) §13（Q4）、§17（内部令牌密钥轮换）

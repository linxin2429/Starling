# 五段分钟日历与时区清单

`cronexpr` 由调度器、业务校验和预览共用，只依赖 Go 标准库。时间边界、时区名和版本由调用方显式传入。语法、夏令时和修订切换规则见 [P3 调度设计](../../docs/design/p3-scheduler.md)。

## 数据来源与复现

构建清单使用 Go 1.27.5 随附的 `lib/time/zoneinfo.zip`。该工具链的 `lib/time/update.bash` 固定 CODE 和 DATA 为 2026c，`lib/time/README` 标注 [IANA 时区数据库](https://www.iana.org/time-zones) 为公有领域（public domain）。这里只存放 TZif 数据，没有复制更新脚本或第三方实现。

在仓库根目录复现并比对校验和。

```sh
go version
archive="$(go env GOROOT)/lib/time/zoneinfo.zip"
sha256sum "$archive"
gzip -n -9 -c "$archive" | base64 > pkg/cronexpr/tzdb/2026c.gz.b64
base64 -d pkg/cronexpr/tzdb/2026c.gz.b64 | gzip -dc | sha256sum
```

原始 ZIP 的 SHA-256 为 `b2d18a7c8fa8142097a48c99609fb3c92db5ee98bc740294e57eab8ae9f94779`。运行时在启动阶段核对摘要，加载固定档案的地理区域及地区别名，排除缩写和 `Etc/` 下的固定偏移。UTC 独立识别。清单损坏时返回错误。加载过程不读取主机时区文件、环境覆盖或网络。

## 版本变更

1. 引入新数据时保留旧版本清单、原摘要和来源说明。加入新版本向量并遍历清单检查偏移和区间。不能原位改写已登记的版本。
2. 将新旧清单部署至所有使用方。逐项比对未来一年的触发点，由业务方审核差异并以更高修订启用变更。
3. 仅在确认无活动定义、待发、留存配置仍需引用旧版本后，才可移除旧数据。已发布的流水按保存的 UTC、偏移秒数和版本解释。

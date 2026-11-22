# 弱口令表来源

`weak_passwords.txt.gz` 是 iam 口令策略内嵌的常见弱口令表（设计文档第 14 节，ASVS 2.1.7）。

| 项 | 内容 |
|---|---|
| 来源项目 | [SecLists](https://github.com/danielmiessler/SecLists) |
| 源文件 | `Passwords/Common-Credentials/xato-net-10-million-passwords-100000.txt`（原名 `10-million-password-list-top-100000.txt`，上游已更名） |
| 固定版本 | 提交 `a44ac19c0b25353b30537ffa53b6d4bb93538c91`（2026-11-22 下载） |
| 下载地址 | `https://raw.githubusercontent.com/danielmiessler/SecLists/a44ac19c0b25353b30537ffa53b6d4bb93538c91/Passwords/Common-Credentials/xato-net-10-million-passwords-100000.txt` |
| 源文件 SHA-256 | `1472aafa2561df5e3293aee252aee3ca660c12b399a283cf808bb01b39be388b`（100000 行） |
| 许可证 | SecLists 仓库为 MIT License（Copyright (c) 2018 Daniel Miessler）；原始数据集为 Mark Burnett 公开发布的 xato.net 一千万口令样本 |

## 处理方式

1. 逐行去除首尾空白并转为小写（与 `IsWeak` 的小写比较一致）。
2. 只保留 8～128 个字符的条目：口令策略的硬下限为 8、上限为 128，更短或更长的条目在长度校验阶段已被拒绝，命中表没有意义。
3. 去重、按字典序排序，每行一个，gzip 压缩（`mtime = 0`，输出可复现）。

处理结果为 38451 条，压缩后文件的 SHA-256 为 `6f01c0be2f5faa7e9ef0ee7e4d23e9c962ef25b1dec05914f0d5051f34a0eabb`。

## 更新

更换来源或版本时：按上表固定新的提交与源文件哈希，按同样的处理方式重新生成，更新本文件并在改动记录中登记来源与许可证。

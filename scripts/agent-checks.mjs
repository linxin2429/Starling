// 分开取差异，避免工作区的反向修改掩盖暂存内容。
import { execFileSync } from "node:child_process";
import { existsSync } from "node:fs";
import { relative } from "node:path";
import { fileURLToPath } from "node:url";

const git = (...args) => execFileSync("git", args, { encoding: "utf8", maxBuffer: 8 * 1024 * 1024 });
const base = process.env.BASE;
const paths = new Set();
let fork;
try {
  fork = git("merge-base", "HEAD", "--", base).trim();
  const diff = ["diff", "--no-renames", "--name-only", "-z"];
  for (const args of [
    [...diff, fork, "HEAD", "--"],
    [...diff, "--cached", "--"],
    [...diff, "--"],
    ["ls-files", "-z", "--others", "--exclude-standard"],
  ]) {
    for (const path of git(...args).split("\0")) if (path) paths.add(path);
  }
} catch (error) {
  console.error(`无法读取 Git 差异，请检查 BASE 与本地历史。\n${error.message}`);
  process.exit(1);
}
if (!paths.size) {
  console.log("没有待检查的改动");
  process.exit(0);
}

const files = [...paths].sort();
const has = pattern => files.some(path => pattern.test(path));
const proto = has(/\.proto$/);
const models = /^docs\/design\/tla\/([^/]+)\//;
const topics = new Set(files.map(path => models.exec(path)?.[1]).filter(Boolean));
const design = has(/^docs\/design\/.*\.md$/);
const tlaTool = has(/^scripts\/(check-tla|install-tla)\.sh$/);
const integration = [];
if (has(/(^pkg\/|\/internal\/data\/|\/migrations\/)/)) integration.push("基础设施或数据访问");
const rules = fileURLToPath(new URL("./agent-rules.sh", import.meta.url));
const messaging = execFileSync(rules, ["--messaging", fork], { input: files.join("\0") + "\0", encoding: "utf8" });
if (messaging.trim()) integration.push("事件或消息处理");

// 只列出工作区内有直接改动的模块。跨服务、共享库的间接影响仍由提交者判断。
function developmentModules() {
  if (!existsSync("go.work")) return [];
  const workspace = JSON.parse(execFileSync("go", ["work", "edit", "-json", "go.work"], { encoding: "utf8" }));
  const modules = (workspace.Use ?? []).map(({ DiskPath }) => relative(process.cwd(), DiskPath));
  const changed = modules.filter(name => files.some(path => path.startsWith(name + "/")));
  if (changed.length === modules.length || changed.some(name => !/^[a-zA-Z0-9_][a-zA-Z0-9_./-]*$/.test(name))) return [];
  return changed;
}

console.log(`相对 ${base} 涉及 ${files.length} 个路径。按路径和消息依赖提示，未执行检查。`);
if (tlaTool) {
  console.log("make tla  （TLC 工具变更，验证全部模型）");
} else if (design || topics.size) {
  const [topic] = topics;
  const one = topics.size === 1 && /^[a-z0-9-]+$/.test(topic) && existsSync(`docs/design/tla/${topic}`);
  console.log(`make tla${one ? " SPEC=" + topic : ""}  （设计或模型，编码前核对建模范围）`);
}
if (tlaTool || has(/^scripts\/check-tla-test\.sh$/))
  console.log("make test-tla  （使用真实 TLC 的脚本自测）");
if (proto) {
  console.log("make generate  （proto 及其生成代码）");
  console.log("make lint-breaking  （默认对比本地 main，提交前运行并确认未跳过）");
}
if (integration.length || has(/_integration_test\.go$/)) {
  const modules = developmentModules();
  if (modules.length)
    console.log(`开发时先运行 make test-integration MODULES='${modules.join(" ")}'，按间接影响补充模块。`);
}
if (proto || has(/\/migrations\/|^(protocol|api\/gen|docs\/protocol|docs\/design\/tla)\//))
  console.log("独立审查提示：核对契约、迁移、设备协议或已有模型的变化。");
console.log("人工核对权限、租户隔离、密钥、数据删除、提交点与幂等变更是否需要独立审查。");
console.log("若改变跨服务链路或用户可见行为，核对运行环境后执行 make up、make seed 和 make load SCENARIO=smoke。");
console.log("中间轮次验证受影响的路径。完成必要的独立审查和修改后，最后一轮按累计改动执行全量检查。");
if (integration.length) console.log(`make test-integration  （${integration.join("、")}，全仓重跑并生成覆盖率）`);
else if (has(/^services\/.*\.go$/))
  console.log("若间接改变了消息处理，也要在 make ci 前运行 make test-integration。");
if (has(/(^|\/)go\.(mod|sum|work|work\.sum)$|^third_party\//))
  console.log("make security  （依赖文件变动，确认是否新增或升级）");
if (has(/^(deploy\/(compose|helm|observability)|test\/helm)\//))
  console.log("make lint-helm  （Compose 或 Helm）");
console.log("make ci  （最后一轮单独执行一次完整检查）");

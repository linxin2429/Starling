import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, readdirSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { changedFiles } from "./changed-files.mjs";

// 提交钩子按暂存的文件选包。golangci-lint 读取工作区，同包或依赖中未暂存的内容也会影响结果。
const files = process.argv[2] === "--staged"
  ? execFileSync("git", ["diff", "--cached", "--no-renames", "--name-only", "-z"], { encoding: "utf8" }).split("\0")
  : changedFiles(process.env.BASE).files;

const goFiles = dir => readdirSync(dir).filter(name => name.endsWith(".go"));
const dirs = new Set();
for (const file of files) {
  // 上游 fork 不在工作区内。生成代码在 .golangci.yml 中排除。
  if (!file.endsWith(".go") || file.startsWith("third_party/") || /(^|\/)gen\//.test(file)) continue;
  const dir = dirname(file);
  // 整包删除后没有可检查的文件，仍在引用它的包由编译发现。
  if (existsSync(dir) && goFiles(dir).length) dirs.add(dir);
}
if (!dirs.size) console.log("没有需要静态检查的 Go 包");

const configured = /^ {2}build-tags:\n((?: {4}- \S+\n)+)/m.exec(readFileSync(".golangci.yml", "utf8"));
if (!configured) throw new Error("无法从 .golangci.yml 读取 build-tags");
const defaults = configured[1].match(/[^\s-]\S*/g).join(",");

// 全仓检查用通配符选包，会略过默认标签下没有文件的包。逐个指定时会报错，须换用该包自己的标签。
function buildTag(dir) {
  const tags = new Set(goFiles(dir).map(name => /^\/\/go:build (.+)$/m.exec(readFileSync(join(dir, name), "utf8"))?.[1]));
  const [tag] = tags;
  if (tags.size !== 1 || !/^\w+$/.test(tag)) throw new Error(`${dir} 在默认标签下没有可检查的文件，且无法确定构建标签`);
  return tag;
}

function lint(cwd, targets, extra) {
  if (!targets.length) return;
  const env = { ...process.env, ...extra };
  const local = dir => "./" + relative(cwd, dir);
  const empty = "{{if not (or .GoFiles .CgoFiles .TestGoFiles .XTestGoFiles)}}{{if .IgnoredGoFiles}}{{.Dir}}{{end}}{{end}}";
  const listed = execFileSync("go", ["list", "-e", "-find", "-tags", defaults, "-f", empty, ...targets.map(local)],
    { cwd, env, encoding: "utf8" });
  const excluded = new Set(listed.split("\n").filter(Boolean).map(dir => relative(".", dir)));

  const groups = new Map();
  for (const dir of targets) {
    const tag = excluded.has(dir) ? buildTag(dir) : "";
    groups.set(tag, [...(groups.get(tag) ?? []), dir]);
  }
  for (const [tag, group] of groups) {
    console.log(">> golangci-lint", ...(tag ? [`（标签 ${tag}）`] : []), ...group);
    const args = ["run", "--allow-parallel-runners", ...(tag ? ["--build-tags", tag] : []), ...group.map(local)];
    const run = spawnSync("golangci-lint", args, { cwd, env, stdio: "inherit" });
    if (run.error) throw run.error;
    if (run.status !== 0) {
      console.error(`golangci-lint 未通过（${run.signal ?? "退出码 " + run.status}）`);
      process.exitCode = 1;
    }
  }
}

const inTools = dir => dir.startsWith("tools/");
const all = [...dirs].sort();
lint(".", all.filter(dir => !inTools(dir)));
lint("tools", all.filter(inTools), { GOWORK: "off" });

// 仅供 ci-incremental。每批成功后原子替换清单，另一个进程晚发布最多造成下次未命中。
import { execFileSync, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  closeSync, existsSync, mkdirSync, openSync, readdirSync, readFileSync, realpathSync,
  renameSync, rmSync, writeFileSync
} from "node:fs";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";
import { pathToFileURL } from "node:url";

function digest(...inputs) {
  const hash = createHash("sha256");
  for (const input of inputs) hash.update(String(Buffer.byteLength(input)) + ":").update(input);
  return hash.digest("hex");
}

const script = new URL(import.meta.url);
const sourceVersion = digest(readFileSync(script), process.version);
// 只在仓库根目录共享，避免源码副本借用外层仓库的缓存。
const cache = existsSync(".git")
  ? join(execFileSync("git", ["rev-parse", "--path-format=absolute", "--git-common-dir"],
    { encoding: "utf8" }).trimEnd(), "starling-cache/docs")
  : ".cache/docs";

async function batch(name, environment, items, check) {
  const file = join(cache, name);
  const old = new Set(existsSync(file) ? readFileSync(file, "utf8").split("\n") : []);
  const version = digest(sourceVersion, ...environment);
  const keys = items.map(item => digest(version, item.path ?? "", item.content));
  const pending = items.filter((_, i) => !old.has(keys[i]));
  console.log(`>> ${name} 共 ${items.length}，复用 ${items.length - pending.length}，校验 ${pending.length}`);
  if (!pending.length) return 0;

  // 校验期间只使用虚拟目录名，进程被中断不会留下未完成的清单。
  const suffix = "." + randomUUID();
  const staged = file + suffix;
  const status = await check(pending, ".cache/docs/" + name + suffix);
  if (status !== 0) return status;
  if (digest(readFileSync(script), process.version) !== sourceVersion) throw new Error("缓存脚本发生变化，请重新检查");
  mkdirSync(dirname(file), { recursive: true });
  const fd = openSync(staged, "wx");
  try {
    try {
      writeFileSync(fd, keys.join("\n"));
    } finally {
      closeSync(fd);
    }
    renameSync(staged, file);
    return 0;
  } catch (error) {
    rmSync(staged, { force: true });
    throw error;
  }
}

const root = ".markdownlint-cli2.yaml";
function hasOtherConfig(dir) {
  return readdirSync(dir).some(f => f.startsWith(".markdownlint") && join(dir, f) !== root);
}

// Markdown 的忽略模式只决定被检查的文档，不能阻止 CLI 加载祖先目录的配置。
function hasNestedConfig(files) {
  const dirs = new Set(["."]);
  for (const file of files) {
    for (let dir = dirname(file); !dirs.has(dir); dir = dirname(dir)) {
      if (hasOtherConfig(dir)) return true;
      dirs.add(dir);
    }
  }
  return false;
}

async function markdown(bin) {
  const cli = realpathSync(bin);
  const { resolve: fromCLI } = createRequire(cli);
  const load = id => import(pathToFileURL(fromCLI(id)).href);
  const lock = resolve(dirname(cli), "../.package-lock.json");
  const toolVersion = () => digest(readFileSync(cli), readFileSync(fromCLI("markdownlint-cli2")), readFileSync(lock));
  const version = existsSync(lock) ? toolVersion() : null;
  function verifyVersion() {
    if (version !== toolVersion() || realpathSync(bin) !== cli) throw new Error("Markdown 工具发生变化，请重新检查");
  }
  const { main } = await load("markdownlint-cli2");
  const log = { logMessage: console.log, logError: console.error };
  const full = () => main(log);
  if (!version || !existsSync(root) || hasOtherConfig(".")) return full();
  const { default: parse } = await load("markdownlint-cli2/parsers/yaml");
  const source = readFileSync(root, "utf8");
  const options = parse(source);
  // 外部规则、继承或局部配置的输入不限于本文件，交给原 CLI 全量检查。
  if (!options?.config || options.config.extends ||
      Object.keys(options).some(k => !["config", "globs", "ignores"].includes(k)) ||
      options.globs?.length !== 1 || options.globs[0] !== "**/*.md") return full();

  const { globby } = await load("globby");
  const patterns = [...options.globs, ...(options.ignores ?? []).map(p => "!" + p)];
  const files = await globby(patterns, { dot: true });
  if (hasNestedConfig(files)) return full();
  const items = files.sort().map(path => ({
    path, content: readFileSync(path, "utf8")
  }));
  verifyVersion();
  return batch("Markdown", [source, version], items, async (pending, directory) => {
    // 传入已计算摘要的文本和配置快照，避免校验时重新打开已被替换的文件。
    const nonFileContents = Object.fromEntries(pending.map(({ path, content }) =>
      [resolve(directory, path), content]));
    const status = await main({ ...log, directory, nonFileContents, optionsDefault: { config: options.config } });
    if (status === 0) verifyVersion();
    return status;
  });
}

async function mermaid(dir, image, executable, ...args) {
  // 使用本次执行的命令和脚本快照，去掉挂载路径中的随机目录名。
  const env = [image, readFileSync(join(dir, "check-mermaid.sh")), readFileSync(join(dir, "render-mermaid.mjs")),
    executable, ...args.map(arg => arg.replace(dir + "/", "./"))];
  // 向渲染器传入待检查的快照，保留原编号和 index.tsv 的源码位置。
  const items = readdirSync(dir).filter(f => f.endsWith(".mmd")).map(file => ({
    file, content: readFileSync(join(dir, file))
  }));
  return batch("Mermaid", env, items, pending => {
    mkdirSync(join(dir, "pending"));
    for (const { file, content } of pending) writeFileSync(join(dir, "pending", file), content);
    const child = spawnSync(executable, args, { stdio: "inherit" });
    if (child.error) throw child.error;
    if (child.signal) throw new Error(`Mermaid 渲染器收到 ${child.signal}`);
    return child.status;
  });
}

const [, , mode, ...args] = process.argv;
if (mode === "markdown") process.exitCode = await markdown(...args);
else if (mode === "mermaid") process.exitCode = await mermaid(...args);
else throw new Error("请指定 markdown 或 mermaid");

// 工作区和暂存区各自验证，不能用未提交的证据证明待提交的内容。
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, lstatSync, readFileSync } from "node:fs";
import { dirname, relative, resolve } from "node:path";

const git = (...args) => execFileSync("git", args, { encoding: "utf8" });
const files = (...args) => git(...args).split("\0").filter(Boolean);
const recordPath = /^docs\/\d{4}-.*\.md$/;
const designPath = /^docs\/design\/(?!tla\/).+\.md$/;
const topicOf = path => /^docs\/design\/tla\/([^/]+)\/[^/]+\.(cfg|tla)$/.exec(path)?.[1];
const relevant = path => designPath.test(path) || recordPath.test(path) || topicOf(path);
let source = "工作区";
const report = message => {
  process.exitCode = 1;
  console.error("✗ " + source + "：" + message);
};

// 示例、注释与模板占位符不能作为建模或审查依据。
function prose(text) {
  return text.replace(/^ {0,3}(`{3,}|~{3,})[^\n]*\n[\s\S]*?^ {0,3}\1[ \t]*$/gm, "")
    .replace(/<!--[\s\S]*?-->/g, "").replace(/`+[^`\n]*`+/g, "_");
}

function concrete(value) {
  return value && !/^(?:[<{…]|待|TODO|TBD|(?:无|略|(?:具体)?理由|变更理由、影响和保留的验证|审查者及结论依据)[。.]?$)/i.test(value.trim()) &&
    /[\p{L}\p{N}]/u.test(value);
}

const heading = /^#{1,6} +(?:[\d.]+ +)?TLA\+ *模型 *$/m;
const legacy = new Set();
function checkDesign(path, text, prior, models) {
  const content = prose(text);
  const title = heading.exec(content);
  if (!title && prior !== undefined && !heading.test(prose(prior))) {
    if (text !== prior) legacy.add(path);
    return;
  }
  const section = title ? content.slice(title.index + title[0].length).split(/^#{1,6} +/m)[0] : "";
  const reason = section.match(/^(?:- )?不建模[：:] *(.+)$/m)?.[1];
  const links = [...section.matchAll(/(?<!!)\[[^\]\n]+\]\(([^)\s]+\.tla)(?:#[^)]+)?\)/g)];
  if (!links.length && !concrete(reason)) {
    report(`${path}：请在「TLA+ 模型」小节链接 .tla 文件，或写明「不建模：具体理由」`);
  }
  for (const [, link] of links) {
    const model = relative(".", resolve(dirname(path), link));
    if (!/^docs\/design\/tla\/[^/]+\/[^/.]+\.tla$/.test(model) || !models.has(model)) {
      report(`${path}：模型链接无效 ${link}，须指向 docs/design/tla/<主题>/ 下的模块`);
    }
  }
}

// 既有模型的一行约束就能排除故障路径。文本比较无法证明范围只增不减，交给独立审查者判断。
function modelText(text) {
  // 保留分组缩进和反例声明是否占据首行，后者决定 check-tla.sh 是否接受该配置。
  const lines = text.split(/\r?\n/).filter(line => line.trim() && !/^\s*\\\*(?! 预期反例：)/.test(line));
  return JSON.stringify([text.startsWith("\\* 预期反例："), lines]);
}

function versionOf(topic, models) {
  const hash = createHash("sha256");
  for (const path of [...models.keys()].sort()) {
    if (topicOf(path) === topic) hash.update(JSON.stringify([path, modelText(models.get(path))]));
  }
  return hash.digest("hex");
}

function checkReview(topic, records, digest) {
  const scope = `- TLA+ 范围（${topic}）：`;
  const review = `- TLA+ 独立审查（${topic}）：通过，`;
  const has = (lines, prefix) => lines.some(line => line.startsWith(prefix) && concrete(line.slice(prefix.length)));
  const version = `- TLA+ 版本（${topic}）：${digest}`;
  if (!records.some(lines => has(lines, scope) && has(lines, review) && lines.includes(version))) {
    report(`既有模型 ${topic} 的验证范围可能改变，请在同一份新增改动记录中写明：\n` +
      `${scope}<理由、影响及保留的验证>\n${review}<审查者和结论依据>\n${version}`);
  }
}

// ls-tree 和 ls-files --stage 的第二、三列顺序不同。
function objectIDs(entries, wanted) {
  const selected = new Map();
  for (const entry of entries) {
    const tab = entry.indexOf("\t");
    const path = entry.slice(tab + 1);
    if (!wanted(path)) continue;
    const [mode, item, last] = entry.slice(0, tab).split(" ");
    if (!mode.startsWith("100")) throw new Error(path + " 必须是普通文件");
    if (item !== "blob" && last !== "0") throw new Error(path + " 尚未解决合并冲突");
    selected.set(path, item === "blob" ? last : item);
  }
  return selected;
}

function baseline(base) {
  const ids = objectIDs(files("ls-tree", "-rz", base, "--", "docs/design"), relevant);
  // 分叉后新建的文件也可能在后续任务被缩减，按第一次提交的版本比较。
  const added = files("log", "--reverse", "--topo-order", "--format=", "--raw", "--no-abbrev",
    "--diff-filter=A", "--no-renames", "-z", base + "..HEAD", "--", "docs/design/tla");
  for (let i = 0; i < added.length; i += 2) {
    const path = added[i + 1];
    if (topicOf(path) && !ids.has(path)) ids.set(path, added[i].split(" ")[3]);
  }
  return blobs(ids);
}

// 由 Git 一次读取所需 blob，使用字节长度分隔中文内容。只读取设计、模型和本次新增的记录。
function blobs(selected) {
  const result = new Map();
  if (!selected.size) return result;
  const data = execFileSync("git", ["cat-file", "--batch"], {
    input: [...selected.values()].join("\n") + "\n", maxBuffer: 32 * 1024 * 1024,
  });
  let offset = 0;
  for (const [path, id] of selected) {
    const end = data.indexOf(10, offset);
    const [oid, type, size] = data.toString("ascii", offset, end).split(" ");
    if (oid !== id || type !== "blob") throw new Error("读取 Git 对象失败 " + path);
    offset = end + 1 + Number(size);
    result.set(path, data.toString("utf8", end + 1, offset));
    offset++;
  }
  return result;
}

function verify(snapshot, original) {
  const records = [];
  const topics = new Set();
  for (const [path, text] of snapshot) {
    if (designPath.test(path)) checkDesign(path, text, original.get(path), snapshot);
    else if (recordPath.test(path)) records.push(prose(text).split(/\r?\n/));
  }
  for (const [path, text] of original) {
    const topic = topicOf(path);
    if (topic && (!snapshot.has(path) || modelText(snapshot.get(path)) !== modelText(text))) topics.add(topic);
  }
  for (const topic of topics) checkReview(topic, records, versionOf(topic, snapshot));
}

const ref = process.argv[2];
const stagedOnly = process.argv[3] === "--staged";
const staged = files("diff", "--cached", "--no-renames", "--name-only", "-z", "HEAD", "--", "docs").filter(relevant);
if (stagedOnly && !staged.length) process.exit(0);
let base;
try {
  base = git("merge-base", "HEAD", ref).trim();
} catch {
  console.error(`✗ 无法确定 TLA+ 检查基线 ${ref}，请核对 BASE 和 Git 历史`);
  process.exit(1);
}
const original = baseline(base);
const oldRecords = new Set(files("ls-tree", "-z", "--name-only", base, "docs/"));
const wanted = path => relevant(path) && !oldRecords.has(path);
const stagedTopics = new Set(staged.map(topicOf).filter(Boolean));
const working = new Map();
for (const path of files("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "docs")) {
  if (stagedOnly && !stagedTopics.has(topicOf(path))) continue;
  if (!wanted(path) || !existsSync(path)) continue;
  if (!lstatSync(path).isFile()) throw new Error(path + " 必须是普通文件");
  working.set(path, readFileSync(path, "utf8"));
}
if (!stagedOnly) verify(working, original);
if (staged.length) {
  source = "暂存区";
  const index = blobs(objectIDs(files("ls-files", "--stage", "-z", "--", "docs"), wanted));
  verify(index, original);
  // TLC 运行工作区文件，不能把它的成功结果算给同主题的另一个暂存版本。
  for (const topic of stagedTopics) {
    if (versionOf(topic, index) !== versionOf(topic, working)) {
      report(topic + " 的模型或配置与工作区不一致，请核对暂存内容后重新运行 make tla");
    }
  }
}
if (legacy.size) console.warn("旧设计缺少建模说明，若修改功能请补齐：" + [...legacy].join("、"));
if (!process.exitCode) console.log("✓ TLA+ 设计与审查依据检查通过");

// make docs-lint 从仓库根目录运行。用工作区内容检查，覆盖未跟踪和已暂存的设计。
import { execFileSync } from "node:child_process";
import { existsSync, lstatSync, readFileSync } from "node:fs";
import { dirname, relative, resolve } from "node:path";

const git = (...args) => execFileSync("git", args, { encoding: "utf8" });
const files = (...args) => git(...args).split("\0").filter(Boolean);
const read = path => readFileSync(path, "utf8");
const report = message => {
  process.exitCode = 1;
  console.error("✗ " + message);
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
function checkDesign(path, text, prior) {
  const content = prose(text);
  const title = heading.exec(content);
  if (!title && prior && !heading.test(prose(prior()))) return;
  const section = title ? content.slice(title.index + title[0].length).split(/^#{1,6} +/m)[0] : "";
  const reason = section.match(/^(?:- )?不建模[：:] *(.+)$/m)?.[1];
  const links = [...section.matchAll(/(?<!!)\[[^\]\n]+\]\(([^)\s]+\.tla)(?:#[^)]+)?\)/g)];
  if (!links.length && !concrete(reason)) {
    report(`${path}：请在「TLA+ 模型」小节链接 .tla 文件，或写明「不建模：具体理由」`);
  }
  for (const [, link] of links) {
    const model = relative(".", resolve(dirname(path), link));
    if (!/^docs\/design\/tla\/[^/]+\/[^/.]+\.tla$/.test(model) ||
        !existsSync(model) || !lstatSync(model).isFile()) {
      report(`${path}：模型链接无效 ${link}，须指向 docs/design/tla/<主题>/ 下的模块`);
    }
  }
}

// 既有模型的一行约束就能排除故障路径。文本比较无法证明范围只增不减，交给独立审查者判断。
function modelText(text) {
  // TLA+ 中合取、析取的分组取决于行首缩进。
  return text.split(/\r?\n/).filter(line => line.trim() && !/^\s*\\\*(?! 预期反例：)/.test(line)).join("\n");
}

function checkReview(topic, records) {
  const scope = `- TLA+ 范围（${topic}）：`;
  const review = `- TLA+ 独立审查（${topic}）：通过，`;
  const has = (lines, prefix) => lines.some(line => line.startsWith(prefix) && concrete(line.slice(prefix.length)));
  if (!records.some(lines => has(lines, scope) && has(lines, review))) {
    report(`既有模型 ${topic} 的验证范围可能改变，请在同一份新增改动记录中写明：\n` +
      `${scope}<理由、影响及保留的验证>\n${review}<审查者和结论依据>`);
  }
}

const ref = process.argv[2];
let base;
try {
  base = git("merge-base", "HEAD", ref).trim();
} catch {
  console.error(`✗ 无法确定 TLA+ 检查基线 ${ref}，请核对 BASE 和 Git 历史`);
  process.exit(1);
}
const original = new Set(files("ls-tree", "-rz", "--name-only", base, "--", "docs"));
const changed = new Set(files("diff", "--no-renames", "-z", "--name-only", base, "--", "docs/design"));
const records = [];
for (const path of files("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "docs")) {
  if (!existsSync(path)) continue;
  const prior = original.has(path) ? () => git("show", `${base}:${path}`) : undefined;
  if (/^docs\/design\/(?!tla\/).+\.md$/.test(path)) {
    const text = read(path);
    if (!prior || changed.has(path) || heading.test(text)) checkDesign(path, text, prior);
  } else if (!prior && /^docs\/\d{4}-.*\.md$/.test(path)) {
    records.push(prose(read(path)).split(/\r?\n/));
  }
}

const topics = new Set();
for (const path of changed) {
  const topic = /^docs\/design\/tla\/([^/]+)\/[^/]+\.(cfg|tla)$/.exec(path)?.[1];
  if (!topic || !original.has(path)) continue;
  if (!existsSync(path) || modelText(read(path)) !== modelText(git("show", `${base}:${path}`))) {
    topics.add(topic);
  }
}
for (const topic of topics) checkReview(topic, records);
if (!process.exitCode) console.log("✓ TLA+ 设计与审查依据检查通过");

import { spawnSync } from "node:child_process";
import { existsSync, realpathSync, statSync } from "node:fs";
import { basename, dirname, relative, resolve } from "node:path";
import { changedFiles } from "./changed-files.mjs";

const [go, ...prefix] = process.argv.slice(2);
const { BASE, PACKAGES } = process.env;

function selected() {
  const dirs = new Map();
  const add = (dir, file) => {
    if (!dirs.has(dir)) {
      if (!/^[\w-][\w./-]*$/.test(dir) || dir.includes("...") || relative(".", dir) !== dir ||
          realpathSync(dir) !== resolve(dir) || !statSync(dir).isDirectory())
        throw new Error(`请指定仓库内的包目录：${JSON.stringify(dir)}`);
      dirs.set(dir, []);
    }
    // 删除普通文件后仍能验证所在包。删除集成用例时，不能用同包单测代表该改动。
    if (file && (file.endsWith("_integration_test.go") || existsSync(file))) dirs.get(dir).push(basename(file));
  };
  if (PACKAGES !== undefined) {
    for (const dir of PACKAGES.trim().split(/\s+/)) add(dir.replace(/^\.\//, "").replace(/\/$/, ""));
  } else {
    for (const file of changedFiles(BASE).files) if (file.endsWith(".go")) add(dirname(file), file);
  }
  if (!dirs.size) throw new Error("没有改动的 Go 包。可用 PACKAGES 指定要运行的包目录。");
  return dirs;
}

function execute(args, cwd) {
  // 空 GOFLAGS 仍会读取 go env -w 保存的筛选参数和输出路径。
  const env = { ...process.env, GOFLAGS: "-trimpath" };
  if (cwd === "tools") env.GOWORK = "off";
  const result = spawnSync(go, [...prefix, ...args], {
    cwd, env, encoding: "utf8", stdio: ["ignore", "pipe", "inherit"], maxBuffer: 32 * 1024 * 1024,
  });
  if (result.error) throw result.error;
  if (result.signal) throw new Error(`Go 命令被 ${result.signal} 中断`);
  return result;
}

const key = (pkg, name) => pkg + "\0" + name;

function reportFailure(output) {
  // 超时时可能只有包级 fail，panic 和调用栈仍在尚未结束的用例名下。
  const events = output.split("\n").filter(Boolean).map(line => JSON.parse(line));
  const done = new Set(events.filter(e => e.Action === "pass" || e.Action === "skip").map(e => key(e.Package, e.Test)));
  for (const e of events) {
    if (e.Output && !done.has(key(e.Package, e.Test))) process.stderr.write(e.Output);
  }
}

function checkResults(output, expected) {
  const leaves = new Set();
  const passed = new Set();
  for (const line of output.split("\n")) {
    if (!line) continue;
    const { Action: action, Package: pkg, Test: name, Elapsed: elapsed = 0 } = JSON.parse(line);
    if (action === "run") {
      // 全部子测试跳过时父测试仍可通过，只认可实际运行并通过的叶子。
      for (let i = name.indexOf("/"); i >= 0; i = name.indexOf("/", i + 1)) leaves.delete(key(pkg, name.slice(0, i)));
      leaves.add(key(pkg, name));
    } else if (action === "pass" && name && leaves.delete(key(pkg, name))) {
      passed.add(pkg);
    } else if (action === "pass" && !name && passed.has(pkg)) {
      expected.delete(pkg);
      console.log(`ok\t${pkg}\t${elapsed.toFixed(3)}s`);
    }
  }
  if (expected.size) throw new Error(`未运行有效单测：${[...expected].join(" ")}。请检查用例及构建标签。`);
}

// 由 Go 判断文件在当前平台和构建标签下是否生效。仅凭目录中有 _test.go 会漏掉集成专属改动。
function run(cwd, dirs, changed) {
  if (!dirs.length) return;
  const targets = dirs.map(dir => "./" + relative(cwd, dir));
  const format = ["{{.Dir}}", "{{.ImportPath}}", ...["GoFiles", "CgoFiles", "TestGoFiles", "XTestGoFiles"]
    .map(field => `{{join .${field} "\\t"}}`)].join("\t");
  const list = execute(["list", "-find", "-race", "-f", format, ...targets], cwd);
  if (list.status !== 0) {
    process.exitCode = list.status;
    throw new Error("Go 包枚举失败");
  }
  const pending = new Set(dirs);
  const expected = new Set();
  for (const line of list.stdout.trimEnd().split("\n")) {
    const [absolute, name, ...files] = line.split("\t");
    const dir = relative(".", absolute);
    if (!name || !pending.delete(dir)) throw new Error(`未知的 Go 包：${line}`);
    for (const file of changed.get(dir)) {
      if (!files.includes(file)) throw new Error(`${dir}/${file} 未参与单测，请按构建标签运行对应专项检查。`);
    }
    expected.add(name);
  }
  if (pending.size) throw new Error(`未枚举到 Go 包：${[...pending].join(" ")}`);

  console.log(">> 单测", ...dirs);
  const test = execute(["test", "-json", "-race", "-count=1", "-shuffle=on", ...targets], cwd);
  if (test.status !== 0) {
    process.exitCode = test.status;
    reportFailure(test.stdout);
    throw new Error("单测失败");
  }
  checkResults(test.stdout, expected);
}

try {
  const changed = selected();
  const dirs = [...changed.keys()];
  run(".", dirs.filter(dir => !dir.startsWith("tools/")), changed);
  run("tools", dirs.filter(dir => dir.startsWith("tools/")), changed);
} catch (error) {
  console.error(error.message);
  process.exitCode ??= 1;
}

import { execFileSync } from "node:child_process";

const git = (...args) => execFileSync("git", args, { encoding: "utf8", maxBuffer: 8 * 1024 * 1024 });

// 分开取差异，避免工作区的反向修改掩盖暂存内容。
export function changedFiles(base) {
  const paths = new Set();
  try {
    const fork = git("merge-base", "HEAD", "--", base).trim();
    const diff = ["diff", "--no-renames", "--name-only", "-z"];
    for (const args of [
      [...diff, fork, "HEAD", "--"],
      [...diff, "--cached", "--"],
      [...diff, "--"],
      ["ls-files", "-z", "--others", "--exclude-standard"],
    ]) {
      for (const path of git(...args).split("\0")) if (path) paths.add(path);
    }
    return { fork, files: [...paths].sort() };
  } catch (error) {
    console.error(`无法读取 Git 差异，请检查 BASE 与本地历史。\n${error.message}`);
    process.exit(1);
  }
}

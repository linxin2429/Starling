// 渲染目录中的全部 .mmd 文件（由 check-mermaid.sh 调用）：
//   node render-mermaid.mjs <mmdc 的实际路径> <目录> [puppeteer 配置文件]
// mermaid 与 puppeteer 取自 mermaid-cli 的依赖，版本随 mermaid-cli 固定。
// 每张图输出一行「FAIL <文件名>」并把原因写入 <文件名>.log；全部成功时退出码为 0。
// mermaid-cli 每张图都要重新加载页面、mermaid 与字体，这里在同一页面内依次渲染，省去重复加载。
import { readdir, readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { availableParallelism } from "node:os";
import { basename, dirname, join } from "node:path";
import { pathToFileURL } from "node:url";

const [cliPath, dir, configPath] = process.argv.slice(2);
const { resolve } = createRequire(cliPath);
const { default: puppeteer } = await import(pathToFileURL(resolve("puppeteer")).href);
const pageURL = pathToFileURL(join(dirname(cliPath), "..", "dist", "index.html")).href;
const mermaidURL = pathToFileURL(join(dirname(resolve("mermaid")), "mermaid.esm.mjs")).href;
const config = configPath ? JSON.parse(await readFile(configPath, "utf8")) : {};

const queue = (await readdir(dir)).filter((name) => name.endsWith(".mmd")).sort();

// 同源页面共用一个渲染进程，并行只能依靠多个浏览器
async function renderQueue() {
  const browser = await puppeteer.launch({
    headless: "shell",
    ...config,
    // 允许 file:// 页面以 ESM 方式加载本地的 mermaid
    args: [...(config.args ?? []), "--allow-file-access-from-files"],
  });
  try {
    const page = await browser.newPage();
    await page.goto(pageURL);
    await page.evaluate(async (url) => {
      const { default: mermaid } = await import(url);
      mermaid.initialize({ startOnLoad: false });
      globalThis.mermaid = mermaid;
    }, mermaidURL);

    for (let name = queue.shift(); name; name = queue.shift()) {
      const source = await readFile(join(dir, name), "utf8");
      try {
        await page.evaluate(async (definition) => {
          const container = document.querySelector("#container");
          try {
            const { svg } = await globalThis.mermaid.render("diagram", definition, container);
            if (!svg) throw new Error("渲染结果为空");
          } finally {
            container.replaceChildren();
          }
        }, source);
      } catch (error) {
        const id = basename(name, ".mmd");
        await writeFile(join(dir, `${id}.log`), `${error.message}\n`);
        console.log(`FAIL ${id}`);
        process.exitCode = 1;
      }
    }
  } finally {
    await browser.close();
  }
}

await Promise.all(Array.from({ length: Math.min(4, availableParallelism(), queue.length) }, renderQueue));

# epg-trigger：外部定时触发 GitHub Actions

本目录是一个独立的 Cloudflare Worker，用 Cron Trigger 调用 GitHub Actions 的
`workflow_dispatch` 接口，替代 `my-epg-generator` 仓库本身不生效的 `on.schedule`。

**为什么不直接改根目录的 `wrangler.toml`**：根目录那份是给 Cloudflare Pages（`functions/diyp.js`）用的，
Pages Functions 不支持 cron 触发器；往根 `wrangler.toml` 里加 `main` / `[triggers]` 会让 `wrangler pages deploy` 报错或行为改变。
所以这里单独一份配置、单独一个 Worker。

## 一、创建 PAT

GitHub → Settings → Developer settings → Personal access tokens

- Fine-grained token：只勾选仓库 `jackycher/my-epg-generator`，权限 **Actions: Read and write**
- 或 Classic token：勾 `repo` + `workflow`

## 二、部署

```bash
cd worker
npx wrangler login                                  # 首次需要浏览器授权
npx wrangler secret put GH_PAT                       # 粘贴上一步的 PAT
npx wrangler secret put DISPATCH_KEY                 # 可选，手动测试口令
npx wrangler deploy
```

部署成功后会输出形如 `https://epg-trigger.<你的子域>.workers.dev` 的地址。

## 三、验证

```bash
# 看配置是否读到 token
curl https://epg-trigger.<子域>.workers.dev/

# 手动触发一次 main.yml（等于点了 Run workflow）
curl "https://epg-trigger.<子域>.workers.dev/run?key=<DISPATCH_KEY>"

# 触发其它工作流
curl "https://epg-trigger.<子域>.workers.dev/run?workflow=epg.yml&key=<DISPATCH_KEY>"
```

然后去 https://github.com/jackycher/my-epg-generator/actions 看是否出现一条
`workflow_dispatch` 触发的运行。

## 四、定时

见 `wrangler.toml`：

```toml
[triggers]
crons = ["0 0 * * *"]   # UTC 00:00 = 北京时间 08:00
```

Cloudflare 的 cron 也是 UTC。改完重新 `npx wrangler deploy` 即生效。
Cloudflare 的定时触发准时度远好于 GitHub 内置 cron，通常秒级。

## 五、日志

```bash
npx wrangler tail
```

可以看到每次 cron 的 `[cron 0 0 * * *] dispatched` 记录，以及失败原因。

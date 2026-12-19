/**
 * epg-trigger —— 用 Cloudflare Cron Trigger 触发 GitHub Actions 的 workflow_dispatch
 *
 * 背景：my-epg-generator 仓库的 on.schedule 事件未被 GitHub 派发
 *      （push / workflow_dispatch 均正常），因此用外部定时兜底。
 *
 * 定时：见 wrangler.toml 的 [triggers].crons，UTC 时间。
 * 手动测试：GET https://<worker域名>/run?key=<DISPATCH_KEY>
 *          GET https://<worker域名>/run?workflow=epg.yml&key=<DISPATCH_KEY>
 * 健康检查：GET https://<worker域名>/
 */

const DEFAULTS = {
  owner: "jackycher",
  repo: "my-epg-generator",
  workflow: "main.yml",
  ref: "main",
};

function cfg(env) {
  return {
    owner: env.GITHUB_OWNER || DEFAULTS.owner,
    repo: env.GITHUB_REPO || DEFAULTS.repo,
    workflow: env.WORKFLOW_FILE || DEFAULTS.workflow,
    ref: env.WORKFLOW_REF || DEFAULTS.ref,
  };
}

function json(body, status = 200) {
  return new Response(JSON.stringify(body, null, 2), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  });
}

/**
 * 调用 GitHub workflow_dispatch 接口
 * 成功返回 204（无响应体），失败返回错误信息
 */
async function dispatchWorkflow(env, workflow) {
  const c = cfg(env);
  if (!env.GH_PAT) {
    throw new Error("缺少 GH_PAT secret（需要 repo + workflow 权限的 PAT）");
  }
  const url = `https://api.github.com/repos/${c.owner}/${c.repo}/actions/workflows/${workflow}/dispatches`;
  const res = await fetch(url, {
    method: "POST",
    headers: {
      Authorization: `Bearer ${env.GH_PAT}`,
      Accept: "application/vnd.github+json",
      "User-Agent": "epg-trigger-worker",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ ref: c.ref }),
  });
  const text = await res.text();
  if (!res.ok) {
    throw new Error(`GitHub API ${res.status}: ${text.slice(0, 300)}`);
  }
  return { workflow, ref: c.ref, status: res.status || 204 };
}

export default {
  /** Cron Trigger 入口 */
  async scheduled(controller, env, ctx) {
    const cron = controller.cron;
    try {
      const r = await dispatchWorkflow(env, cfg(env).workflow);
      console.log(`[cron ${cron}] dispatched`, JSON.stringify(r));
    } catch (e) {
      console.error(`[cron ${cron}] failed:`, e.message);
      throw e;
    }
  },

  /** HTTP 入口，用于手动测试 */
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/") {
      const c = cfg(env);
      return json({
        ok: true,
        service: "epg-trigger",
        target: `${c.owner}/${c.repo}`,
        defaultWorkflow: c.workflow,
        ref: c.ref,
        hasToken: Boolean(env.GH_PAT),
        usage: "/run?key=<DISPATCH_KEY>[&workflow=epg.yml]",
      });
    }

    if (url.pathname === "/run") {
      const key = url.searchParams.get("key");
      if (env.DISPATCH_KEY && key !== env.DISPATCH_KEY) {
        return json({ ok: false, error: "forbidden" }, 403);
      }
      const workflow = url.searchParams.get("workflow") || cfg(env).workflow;
      try {
        const r = await dispatchWorkflow(env, workflow);
        return json({ ok: true, ...r });
      } catch (e) {
        return json({ ok: false, error: e.message }, 500);
      }
    }

    return json({ ok: false, error: "not found" }, 404);
  },
};

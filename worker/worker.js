export default {
  async scheduled(_event, env, ctx) {
    ctx.waitUntil(ping(env));
  },

  async fetch(_request, env) {
    const result = await ping(env);
    return new Response(JSON.stringify(result, null, 2), {
      status: result.ok ? 200 : 502,
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": "no-store",
      },
    });
  },
};

async function ping(env) {
  const url = (env.PING_URL || "").trim();
  if (!url) {
    return { ok: false, error: "PING_URL is not configured", at: new Date().toISOString() };
  }

  const timeoutMs = Math.max(1000, Number(env.PING_TIMEOUT_MS || 10000) || 10000);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort("timeout"), timeoutMs);
  const started = Date.now();

  try {
    const res = await fetch(url, {
      method: "GET",
      headers: {
        "user-agent": "trawl-keepalive/1.0",
        "accept": "application/json,text/plain,*/*",
      },
      signal: controller.signal,
    });
    const body = await res.text();
    return {
      ok: res.ok,
      url,
      status: res.status,
      ms: Date.now() - started,
      body: body.slice(0, 300),
      at: new Date().toISOString(),
    };
  } catch (err) {
    return {
      ok: false,
      url,
      status: null,
      ms: Date.now() - started,
      error: String(err && err.message ? err.message : err),
      at: new Date().toISOString(),
    };
  } finally {
    clearTimeout(timer);
  }
}

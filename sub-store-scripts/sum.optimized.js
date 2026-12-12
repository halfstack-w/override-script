/**
 * @name sum.optimized.js
 * @description Sub-Store 组合订阅流量统计合并
 * @maintainer halfstack-w
 * @repository https://github.com/halfstack-w/override-script
 * @version 1.0.0
 * @date 2026-12-12
 * @updated 2026-12-12
 */

// 合并组合订阅流量，仅做加法。
// 保留旧版 collections 写入和 >= 2.20.69 实时响应头。
// 参数 concurrency=4（默认），可设为 1~8；debug 输出统计。
async function operator(proxies = [], targetPlatform, context) {
  const $ = $substore;
  const collection = context && context.source && context.source._collection;
  if (!collection || Object.keys(context.source).length > 1) {
    throw new Error("暂时仅支持组合订阅, 请在组合订阅中使用此脚本");
  }
  const args = typeof $arguments !== "undefined" && $arguments || {};
  const { parseFlowHeaders, getFlowHeaders, normalizeFlowHeader } = flowUtils;
  const allSubs = $.read("subs") || [];
  const names = new Set(collection.subscriptions || []);
  const tags = new Set(collection.subscriptionTags || []);
  const seen = new Set();
  const selected = allSubs.filter(sub => {
    if (!sub || seen.has(sub.name)) return false;
    if (!names.has(sub.name) && !(Array.isArray(sub.tag) && sub.tag.some(t => tags.has(t)))) return false;
    seen.add(sub.name);
    return true;
  });
  const enabled = v => v != null && !["false","0","off","no"].includes(String(v).toLowerCase());
  const decode = v => { try { return decodeURIComponent(v); } catch (_) { return v; } };
  const http = v => /^https?:\/\//i.test(v);
  const safeNumber = v => {
    const n = Number(v);
    return Number.isFinite(n) && n > 0 ? n : 0;
  };
  const logError = (sub, stage) => {
    if (typeof $.error === "function") $.error("订阅 " + sub.name + " " + stage + "失败");
  };
  function parseUrl(raw) {
    const line = String(raw || "").split(/[\r\n]+/).map(s=>s.trim()).find(Boolean) || "";
    const i = line.indexOf("#");
    if (i < 0) return {url:line, options:{}};
    const fragment = line.slice(i+1);
    try {
      const parsed = JSON.parse(decodeURIComponent(fragment));
      if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
        return {url:line.slice(0,i), options:parsed};
      }
    } catch (_) {}
    const options = Object.create(null);
    for (const pair of fragment.split("&")) {
      const j = pair.indexOf("=");
      const key = decode(j < 0 ? pair : pair.slice(0,j));
      if (!key) continue;
      const value = j < 0 ? "" : pair.slice(j+1);
      options[key] = value === "" ? true : decode(value);
    }
    return {url:line.slice(0,i), options};
  }
  function normalized(value) {
    if (!value) return undefined;
    const headers = normalizeFlowHeader(value,true);
    return headers && headers["subscription-userinfo"];
  }
  async function readSub(sub) {
    let flowInfo, subInfo;
    if (sub.source !== "local" || ["localFirst","remoteFirst"].includes(sub.mergeSources)) {
      try {
        const {url,options} = parseUrl(sub.url);
        if (!enabled(options.noFlow) && http(url)) {
          flowInfo = await getFlowHeaders(enabled(options.insecure) ? url+"#insecure" : url,
            options.flowUserAgent,undefined,sub.proxy,options.flowUrl);
          subInfo = normalized(flowInfo);
        }
      } catch (_) { logError(sub,"获取远程流量"); }
    }
    if (sub.subUserinfo) {
      try {
        const custom = http(sub.subUserinfo)
          ? await getFlowHeaders(undefined,undefined,undefined,sub.proxy,sub.subUserinfo)
          : sub.subUserinfo;
        const combined = normalized([custom,flowInfo].filter(Boolean).join(";"));
        if (combined) subInfo = combined;
      } catch (_) { logError(sub,"获取自定义流量"); }
    }
    if (!subInfo) return null;
    try {
      const parsed = parseFlowHeaders(subInfo);
      const usage = parsed.usage || {};
      return {upload:safeNumber(usage.upload),download:safeNumber(usage.download),
        total:safeNumber(parsed.total),expires:safeNumber(parsed.expires)};
    } catch (_) { logError(sub,"解析流量"); return null; }
  }
  const requested = Number(args.concurrency);
  const concurrency = Number.isFinite(requested) && requested >= 1
    ? Math.min(8,Math.floor(requested)) : 4;
  const results = new Array(selected.length);
  let cursor = 0;
  async function worker() {
    while (cursor < selected.length) {
      const i = cursor++;
      try { results[i] = await readSub(selected[i]); }
      catch (_) { logError(selected[i],"处理订阅"); }
    }
  }
  await Promise.all(Array.from({length:Math.min(concurrency,selected.length)},()=>worker()));
  let upload = 0, download = 0, total = 0, expire;
  const now = Date.now()/1000;
  let success = 0;
  for (const info of results) {
    if (!info) continue;
    success++;
    upload += info.upload;
    download += info.download;
    total += info.total;
    if (info.expires > now) expire = expire ? Math.min(expire,info.expires) : info.expires;
  }
  // 全部失败时不覆盖上一次有效统计；空组合仍返回零。
  if (selected.length && !success) {
    if (typeof $.error === "function") $.error("组合订阅未获取到有效流量，保留原统计");
    return proxies;
  }
  const value = "upload="+upload+"; download="+download+"; total="+total+
    (expire ? "; expire="+expire : "");
  // 先设置实时响应头，旧版持久化失败不影响返回。
  if (typeof $options !== "undefined" && $options) {
    const res = $options._res || {};
    $options._res = {...res,headers:{...(res.headers || {}),"subscription-userinfo":value}};
  }
  try {
    const cols = $.read("collections") || [];
    const item = cols.find(c=>c.name === collection.name);
    if (item && item.subUserinfo !== value) {
      item.subUserinfo = value;
      $.write(cols,"collections");
    }
  } catch (_) {
    if (typeof $.error === "function") $.error("组合订阅流量信息持久化失败");
  }
  if (enabled(args.debug) && typeof $.info === "function") {
    $.info("流量统计: "+success+"/"+selected.length+" 个订阅成功");
  }
  return proxies;
}

/**
 * 优化来源与原作者说明
 * 基于本仓库原始 sum.js 优化，原作者及具体版本日期未在原文件中标注。
 * 原版：https://github.com/halfstack-w/override-script/blob/main/sub-store-scripts/sum.js
 * 原版 blob SHA：4bc271ee13bed29fb4813db9415f48a3a019e850
 * 原版说明：Sub-Store 后端 >= 2.20.69 支持实时流量响应头。
 */

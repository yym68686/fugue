// Outbound-only, one trusted repository and role per installation. Node 24+.
// The worker executes only operator-installed recipes, never remote commands.
import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { createWriteStream } from "node:fs";
import { access, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join } from "node:path";
import { pipeline } from "node:stream/promises";
import { setTimeout as sleep } from "node:timers/promises";
import { pathToFileURL } from "node:url";

const safeName = /^[a-zA-Z0-9][a-zA-Z0-9._+-]{0,179}$/;
const version = /^(0|[1-9]\d{0,8})\.(0|[1-9]\d{0,8})\.(0|[1-9]\d{0,8})$/;
const native = (process.platform === "win32" ? "windows" : process.platform) + "-" + process.arch;
function requireTrue(ok) { if (!ok) throw new Error("invalid worker input"); }

export function client(config, token, request = fetch) {
  const origin = new URL(config.api);
  requireTrue(origin.protocol === "https:" && origin.origin === config.api && token &&
    /^project_[a-zA-Z0-9_-]+$/.test(config.project) &&
    /^[\w-]+\/[\w.-]+$/.test(config.repository));
  const url = config.api + "/v1/projects/" + config.project + "/package-releases";
  return async (path, data, signal) => {
    const res = await request(url + path, {
      method: data ? "POST" : "GET", redirect: "error",
      headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" },
      body: data ? JSON.stringify(data) : undefined,
      signal: AbortSignal.any([AbortSignal.timeout(25000), ...(signal ? [signal] : [])]),
    });
    if (!res.ok) { await res.body?.cancel(); throw new Error("API " + res.status); }
    return res.json();
  };
}

// The local recipe must run repository code in an isolated build environment.
// It gets the job description, never the control-plane credential or lease.
async function execLocal(argv, cwd, signal) {
  const env = {};
  for (const name of ["PATH", "SystemRoot", "ComSpec", "TMPDIR", "TEMP", "TMP", "LANG"]) {
    if (process.env[name]) env[name] = process.env[name];
  }
  env.HOME = cwd;
  return new Promise((resolve, reject) => {
    const proc = spawn(argv[0], argv.slice(1), { cwd, env, signal, windowsHide: true,
      stdio: ["ignore", "pipe", "ignore"], shell: false });
    let stdout = "";
    proc.stdout.setEncoding("utf8");
    proc.stdout.on("data", data => {
      if (stdout.length < 65536) stdout += data;
      if (stdout.length >= 65536) proc.kill();
    });
    proc.on("error", reject);
    proc.on("close", code => code === 0 && stdout.length < 65536
      ? resolve(stdout.trim()) : reject(new Error("local step failed")));
  });
}

async function checkout(c, cwd, signal, sha) {
  requireTrue(typeof c.mirror === "string" && isAbsolute(c.mirror) &&
    /^[A-Za-z0-9][A-Za-z0-9._/-]{0,150}$/.test(c.branch) && !c.branch.includes(".."));
  const run = (...args) => execLocal(["git", "-C", c.mirror, ...args], cwd, signal);
  const ref = "refs/heads/" + c.branch;
  // A bare, operator-owned mirror. Private installations can have a
  // dedicated Git sync service and leave sync disabled on the job host.
  if (c.sync === true) {
    const origin = await run("remote", "get-url", "origin");
    requireTrue(origin === "https://github.com/" + c.repository + ".git");
    await run("fetch", "--no-tags", "origin", ref + ":" + ref);
  }
  const head = await run("rev-parse", "--verify", ref);
  requireTrue(/^[0-9a-f]{40}$/.test(head));
  if (!sha) return head;
  requireTrue(/^[0-9a-f]{40}$/.test(sha));
  await run("merge-base", "--is-ancestor", sha, ref);
  if (c.target !== "publish") {
    // Only data enters the build directory. Never copy mirror credentials/config.
    await run("archive", "--format=tar", "--output=" + join(cwd, "source.tar"), sha);
  }
}

export async function verifyFile(a, origins, destination, signal, request = fetch) {
  const url = new URL(a.url);
  requireTrue(safeName.test(a.name) && /^[a-f0-9]{64}$/.test(a.sha256) &&
    Number.isSafeInteger(a.size) && a.size > 0 && a.size <= 2 ** 40 &&
    origins.includes(url.origin) && url.protocol === "https:" && !url.search &&
    !url.username && !url.password && !url.hash && url.pathname.endsWith("/" + a.name));
  const res = await request(url, { redirect: "error", signal, headers: { "Accept-Encoding": "identity" } });
  requireTrue(res.status === 200 && res.body);
  const hash = createHash("sha256");
  let bytes = 0;
  async function* checked() {
    for await (const chunk of res.body) {
      bytes += chunk.byteLength;
      requireTrue(bytes <= a.size);
      hash.update(chunk);
      yield chunk;
    }
  }
  if (destination) await pipeline(checked(), createWriteStream(join(destination, a.name), { flags: "wx" }), { signal });
  else for await (const _ of checked()) { /* hash only */ }
  requireTrue(bytes === a.size && hash.digest("hex") === a.sha256);
}

export function nextPlan(c, latest, head) {
  if (latest && (latest.revision === head || !["published", "cancelled"].includes(latest.state))) return;
  requireTrue(version.test(c.firstVersion));
  const numbers = (latest?.version || c.firstVersion).split(".").map(Number);
  if (latest) numbers[2]++;
  const selected = numbers.join(".");
  requireTrue(version.test(selected));
  return { action: "enqueue", repository: c.repository, revision: head,
    version: selected, targets: c.targets, automatic: c.automatic === true };
}

export async function once(c, api, run = execLocal, source = checkout, verify = verifyFile) {
  requireTrue(["watch", "publish", native].includes(c.target));
  const root = await mkdtemp(join(tmpdir(), "package-job-"));
  const stop = new AbortController();
  const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(3600000)]);
  let heartbeat;
  try {
    if (c.target === "watch") {
      const latest = (await api("")).releases[0];
      requireTrue(!latest || latest.repository === c.repository);
      const plan = nextPlan(c, latest, await source(c, root, signal));
      if (plan) await api("", plan, signal);
      return;
    }
    if (c.target === "publish") {
      requireTrue(Array.isArray(c.targets) && c.targets.length > 0);
    }
    requireTrue(Array.isArray(c.recipe) && isAbsolute(c.recipe[0]) &&
      Array.isArray(c.origins) && c.origins.length > 0);
    await access(c.recipe[0]);
    const identity = { repository: c.repository, target: c.target };
    const job = await api("/worker", { ...identity, action: "claim" }, signal);
    if (!job.lease) return;
    const task = job.release;
    requireTrue(task.repository === c.repository && version.test(task.version));
    const report = (action, extra = {}) => api("/worker",
      { ...identity, version: task.version, lease: job.lease, action, ...extra });
    heartbeat = setInterval(() => report("heartbeat").catch(() => stop.abort()), 60000);
    const publish = c.target === "publish";
    let reason = "source";
    try {
      await source(c, root, signal, task.revision);
      const inputs = join(root, "inputs");
      if (publish) {
        reason = "verify";
        const targets = task.jobs.filter(j => j.target !== "publish").map(j => j.target);
        requireTrue(targets.sort().join(",") === [...c.targets].sort().join(","));
        await report("heartbeat");
        await mkdir(inputs);
        for (const j of task.jobs.filter(j => j.target !== "publish")) {
          requireTrue(j.state === "succeeded" && j.artifacts?.length);
          for (const a of j.artifacts) await verify(a, c.origins, inputs, signal);
        }
      }
      if (publish) await report("heartbeat");
      signal.throwIfAborted();
      reason = publish ? "publish" : "build";
      await writeFile(join(root, "job.json"), JSON.stringify({ ...identity, version: task.version,
        revision: task.revision, jobs: task.jobs }), { mode: 0o600 });
      await run(c.recipe, root, signal);
      reason = "verify";
      const files = JSON.parse(await readFile(join(root, "artifacts.json"), "utf8"));
      requireTrue(Array.isArray(files) && files.length >= 1 && files.length <= 16);
      for (const a of files) await verify(a, c.origins, null, signal);
      signal.throwIfAborted();
      await report("complete", { artifacts: files });
    } catch (e) {
      // Leave an uncertain publication fenced for explicit recovery.
      if (!stop.signal.aborted) await report("fail", { reason: signal.aborted ? "timeout" : reason }).catch(() => {});
      throw e;
    }
  } finally {
    clearInterval(heartbeat);
    stop.abort();
    await rm(root, { recursive: true, force: true });
  }
}

async function main() {
  const c = JSON.parse(await readFile(process.argv[2], "utf8"));
  const api = client(c, process.env.FUGUE_PACKAGE_TOKEN);
  delete process.env.FUGUE_PACKAGE_TOKEN;
  if (process.argv.includes("--once")) return once(c, api);
  for (;;) {
    try { await once(c, api); }
    catch { console.error("Worker check failed. Inspect the release events and local recipe."); }
    await sleep(60000);
  }
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(() => { console.error("Package worker failed"); process.exitCode = 1; });
}

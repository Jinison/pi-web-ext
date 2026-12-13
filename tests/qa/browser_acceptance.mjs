const fs = await import("node:fs/promises");
const path = await import("node:path");
const config = globalThis.__qaInput;
if (!config?.run || !config?.fixtureUrl) throw new Error("Run through evidence.py browser with explicit inputs");
const task = await useTaskSpace(config.spaceId);
const page = task.page(config.pageLabel);
const run = config.run;
const BASE = config.fixtureUrl;
let currentUrl = BASE;
const existingCases = await fs.readdir(path.join(run, "cases"));
let stepSequence = Math.max(0, ...existingCases.map(name => Number(name.split("-")[0]) || 0));
const allRecords = [];

async function snapshot(caseId) {
  const text = await page.snapshot({scope: "full_page"});
  await fs.writeFile(path.join(run, "logs", caseId + ".snapshot.txt"), text);
}

async function capture(caseId, title, steps, assertions, targets = [], executor = "simulated RPC / actual browser", statusOverride = null) {
  stepSequence += 1;
  const slug = String(stepSequence).padStart(3, "0") + "-" + caseId;
  const screenshot = "raw/" + slug + ".png";
  const details = await page.evaluate((targets) => {
    const annotations = [];
    for (const target of targets) {
      let node = target.selector ? document.querySelector(target.selector) : null;
      if (!node && target.text) node = [...document.querySelectorAll("button,span,div,h1,h2,h3,input")].find(n => n.textContent.trim() === target.text);
      if (!node) continue;
      const r = node.getBoundingClientRect();
      if (r.width > 0 && r.height > 0) annotations.push({label: target.label, x: r.x + scrollX, y: r.y + scrollY, w: r.width, h: r.height});
    }
    return {annotations, viewport: {width: innerWidth, height: innerHeight, captureWidth: document.documentElement.clientWidth,
      captureHeight: Math.max(document.documentElement.scrollHeight, document.body.scrollHeight)}, url: location.href,
      title: document.title};
  }, targets);
  const status = statusOverride || (assertions.every(a => a.passed) ? "PASS" : "FAIL");
  const record = {caseId, title, status, executor, timestamp: new Date().toISOString(), steps, assertions,
    ...details, title, screenshot: null, screenshotStatus: "NOT_CAPTURED"};
  const recordPath = path.join(run, "cases", slug + ".json");
  await fs.writeFile(recordPath, JSON.stringify(record, null, 2), {flag: "wx"});
  try {
    await snapshot(slug);
    if (config.captureScreenshots === false) throw new Error("Screenshot collection blocked after repeated engine timeouts; DOM assertion only, not visual acceptance");
    await page.screenshot({path: path.join(run, screenshot), raw: true, fullPage: true});
    record.screenshot = screenshot;
    record.screenshotStatus = "CAPTURED";
  } catch (error) {
    record.screenshotError = String(error);
    record.screenshotStatus = "BLOCKED";
    if (record.status === "PASS") record.status = "EVIDENCE_MISSING";
    config.captureScreenshots = false;
  }
  await fs.writeFile(recordPath, JSON.stringify(record, null, 2));
  allRecords.push(record);
  console.log(caseId, record.status);
  return record;
}

async function test(caseId, title, action) {
  try { await action(); }
  catch (error) {
    await capture(caseId, title, ["执行场景遇到异常，停止本用例并保留现场"], [{name: "场景执行无异常", passed: false, actual: String(error)}], [], "actual browser", "ERROR");
  }
}

async function api(route, body = null) {
  const result = await page.fetch(route, body == null ? {} : {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)});
  const data = JSON.parse(result.body);
  return {httpStatus: result.status, ...data};
}

async function gotoSessions() {
  await page.goto(BASE + "/#/sessions");
  await page.waitForFunction(() => document.querySelector("#connText")?.textContent === "已连接", undefined, {timeout: 10000});
}

async function submit(name, prompt, type = "code") {
  await gotoSessions();
  await page.selectOption("#fTaskType", type);
  await page.fill("#fName", name);
  await page.fill("#fPrompt", prompt);
  await page.click("#btnSubmit");
  // Navigate after the POST response is visible; the fresh page fetches the
  // server's committed task snapshot, without injecting or editing its DOM.
  await page.waitForFunction(() => document.querySelector("#fPrompt")?.value === "", undefined, {timeout: 10000});
  await gotoSessions();
  await page.waitForFunction((name) => document.querySelector("#taskList")?.innerText.includes(name), name, {timeout: 10000});
  const data = await api("/api/tasks");
  const item = data.tasks.find(t => t.name === name);
  if (!item) throw new Error("submitted task missing from API");
  return item;
}

async function detail(id, terminal = true) {
  await page.goto(BASE + "/#/session/" + id);
  await page.waitForFunction(() => document.querySelector(".detail-head"), undefined, {timeout: 10000});
  if (terminal) await page.waitForFunction(() => ["完成", "失败", "已中止"].includes(document.querySelector(".detail-head .status-badge")?.textContent), undefined, {timeout: 20000});
}

await test("UI-001", "空会话库与默认模型", async () => {
  await gotoSessions();
  await page.waitForFunction(() => document.querySelector("#fModel")?.options.length > 0, undefined, {timeout: 10000});
  const state = await page.evaluate(() => ({types: document.querySelector("#fTaskType").options.length,
    provider: document.querySelector("#fProvider").value, model: document.querySelector("#fModel").value,
    taskCards: document.querySelectorAll("#taskList .task-card").length, connected: document.querySelector("#connText").textContent}));
  await capture("UI-001", "空会话库与默认模型", ["进入独立测试端口", "等待 SSE 连接和模型目录"], [
    {name: "SSE 已连接", passed: state.connected === "已连接", actual: state.connected},
    {name: "五种任务类型", passed: state.types === 5, actual: state.types},
    {name: "模型目录加载", passed: !!state.provider && !!state.model, actual: state.provider + "/" + state.model}
  ], [{selector: "#connText", label: "SSE 状态"}, {selector: "#fTaskType", label: "任务类型"}, {selector: ".model-preset-row", label: "本机模型目录"}]);
});

for (const [type, labels] of Object.entries({code: ["目标行为", "验收标准"], review: ["审查范围", "关注重点"], debug: ["观察到的错误", "复现步骤"], research: ["研究问题", "范围与来源偏好"], deploy: ["目标环境", "风险与回滚"]})) {
  await test("UI-TYPE-" + type, "任务类型 " + type, async () => {
    await gotoSessions();
    await page.selectOption("#fTaskType", type);
    const visible = await page.evaluate(() => document.querySelector("#taskContextFields").innerText);
    await capture("UI-TYPE-" + type, "任务类型 " + type, ["选择 " + type, "检查对应补充字段"], labels.map(label => ({name: label, passed: visible.includes(label), actual: visible})),
      [{selector: "#fTaskType", label: type}, {selector: "#taskContextFields", label: "类型专属字段"}]);
  });
}

await test("UI-VALIDATE", "空任务提交校验", async () => {
  await gotoSessions();
  await page.fill("#fPrompt", "");
  await page.click("#btnSubmit");
  const text = await page.evaluate(() => document.body.innerText);
  await capture("UI-VALIDATE", "空任务提交校验", ["清空任务内容", "点击提交"], [{name: "提示任务内容不能为空", passed: text.includes("任务内容不能为空"), actual: text.slice(-150)}], [{selector: "#fPrompt", label: "空任务输入"}, {selector: ".toast", label: "校验提示"}]);
});

await test("UI-AUTH", "写授权门禁", async () => {
  await gotoSessions();
  await page.selectOption("#fWorkMode", "engineering");
  await page.selectOption("#fAuthorization", "owner_approved_write");
  await page.fill("#fPrompt", "QA 授权门禁测试，不执行真实写入");
  await page.click("#btnSubmit");
  const text = await page.evaluate(() => document.body.innerText);
  await capture("UI-AUTH", "写授权门禁", ["工程模式选择写授权", "不填写授权说明提交"], [{name: "阻止缺少说明的写授权", passed: text.includes("需要填写授权说明"), actual: text.slice(-160)}], [{selector: "#fAuthorization", label: "写授权"}, {selector: "#fAuthorizationNote", label: "说明必填"}, {selector: ".toast", label: "阻止提交"}]);
  await page.selectOption("#fWorkMode", "daily");
  await page.fill("#fPrompt", "");
});

let completedTask;
await test("UI-SUBMIT", "模拟 RPC 提交与完成", async () => {
  completedTask = await submit("QA-simulated-complete", "QA_BASIC simulated RPC", "debug");
  await detail(completedTask.id);
  const result = await api("/api/tasks/" + completedTask.id);
  await capture("UI-SUBMIT", "模拟 RPC 提交与完成", ["真实浏览器填写调试任务", "点击真实产品提交按钮", "进入详情并检查真实页面状态"], [
    {name: "终态 done", passed: result.task.status === "done", actual: result.task.status},
    {name: "agent_settled", passed: result.task.endReason === "agent_settled", actual: result.task.endReason},
    {name: "会话路径已落盘", passed: !!result.task.sessionFile, actual: !!result.task.sessionFile}
  ], [{selector: ".detail-head", label: "任务终态"}, {selector: ".task-console", label: "Pi 控制台"}, {selector: ".log-pane", label: "日志区域"}]);
});

await test("UI-TERMINAL-COMPACT", "终态压缩操作返回正确错误", async () => {
  await detail(completedTask.id);
  await page.click('loc=role:button[name="压缩上下文"]');
  await page.waitForFunction(() => document.body.innerText.includes("task_not_running"), undefined, {timeout: 5000});
  const text = await page.evaluate(() => document.body.innerText);
  await capture("UI-TERMINAL-COMPACT", "终态压缩操作返回正确错误", ["已完成会话点击压缩上下文", "检查错误反馈"], [{name: "后端拒绝非运行中任务", passed: text.includes("task_not_running"), actual: text.slice(-200)}], [{selector: ".task-console", label: "终态操作仍可点击"}, {selector: ".toast", label: "预期拒绝反馈"}]);
});

await test("UI-RESUME", "续接新任务并保留原任务", async () => {
  await detail(completedTask.id);
  await page.fill('input[name="resume_message"]', "QA_BASIC continue simulated RPC");
  await page.click('loc=role:button[name="基于此会话继续"]');
  await page.waitForFunction((source) => location.hash.startsWith("#/session/") && !location.hash.endsWith(source), completedTask.id, {timeout: 10000});
  const id = await page.evaluate(() => location.hash.split("/").pop());
  const child = await api("/api/tasks/" + id);
  await detail(id);
  const parent = await api("/api/tasks/" + completedTask.id);
  await capture("UI-RESUME", "续接新任务并保留原任务", ["在真实页面填写续接消息", "点击真实续接按钮", "检查页面路由和父子任务关联"], [
    {name: "新 child", passed: id !== completedTask.id && child.task.parentTaskId === completedTask.id, actual: child.task.parentTaskId},
    {name: "父任务仍完成", passed: parent.task.status === "done", actual: parent.task.status}
  ], [{selector: ".detail-head", label: "新续接任务"}, {selector: ".task-ops", label: "会话操作"}]);
});

await test("UI-PROVIDER-ERROR", "模拟 provider 错误不能当成功", async () => {
  const item = await submit("QA-injected-provider-error", "QA_ERROR simulated provider error");
  await detail(item.id);
  const result = await api("/api/tasks/" + item.id);
  await capture("UI-PROVIDER-ERROR", "模拟 provider 错误不能当成功", ["提交带故障注入标记的模拟 RPC 任务", "检查真实详情页面失败状态"], [{name: "状态 failed", passed: result.task.status === "failed", actual: result.task.status}, {name: "错误可观察", passed: result.task.error.includes("QA injected"), actual: result.task.error}], [{selector: ".detail-head", label: "失败状态"}, {selector: ".dl-log", label: "错误日志"}]);
});

await test("UI-QUEUE-ABORT", "单 worker 排队和中止", async () => {
  const hold = await submit("QA-held-task", "QA_HOLD waiting for abort");
  await detail(hold.id, false);
  await page.waitForFunction(() => document.querySelector(".detail-head .status-badge")?.textContent === "运行中", undefined, {timeout: 10000});
  const queued = await submit("QA-queued-task", "QA_BASIC queued simulated task");
  const pending = await api("/api/tasks/" + queued.id);
  await capture("UI-QUEUE", "单 worker 排队可见", ["第一个模拟任务保持运行", "提交第二个任务"], [{name: "第二个排队", passed: pending.task.status === "queued", actual: pending.task.status}], [{selector: "#taskList", label: "运行与排队"}]);
  await detail(hold.id, false);
  await page.click('button[title="中止运行中的会话（不删数据）"]');
  await page.waitForFunction(() => document.querySelector(".detail-head .status-badge")?.textContent === "已中止", undefined, {timeout: 15000});
  const stopped = await api("/api/tasks/" + hold.id);
  await capture("UI-QUEUE-ABORT", "中止释放 worker", ["点击中止运行会话", "验证中止状态"], [{name: "任务 aborted", passed: stopped.task.status === "aborted", actual: stopped.task.status}], [{selector: ".detail-head", label: "中止后状态"}]);
});

await test("UI-GENUI", "模拟 GenUI 表格图表渲染", async () => {
  const item = await submit("QA-genui-fixture", "QA_GENUI simulated renderer test");
  await detail(item.id);
  await page.waitForFunction(() => document.body.innerText.includes("QA 模拟预检面板"), undefined, {timeout: 10000});
  const data = await api("/api/tasks/" + item.id);
  const visible = await page.evaluate(() => ({table: !!document.querySelector(".genui-host table"), svg: !!document.querySelector(".genui-host svg"), text: document.body.innerText}));
  await capture("UI-GENUI", "模拟 GenUI 表格图表渲染", ["提交模拟 GenUI RPC 场景", "检查真实产品 DOM 表格和图表"], [{name: "surface 提取", passed: data.task.uiSurfaces.length > 0, actual: data.task.uiSurfaces.length}, {name: "Table 渲染", passed: visible.table, actual: visible.table}, {name: "Chart 渲染", passed: visible.svg, actual: visible.svg}], [{selector: ".genui-host", label: "真实 DOM 的模拟 GenUI"}]);
});

await test("UI-MODEL-PICK", "详情模型选择器保持用户选择", async () => {
  await detail(completedTask.id);
  const options = await page.evaluate(() => [...document.querySelectorAll(".task-console select")][1]?.options.length);
  if (options < 2) throw new Error("model catalog has fewer than two models");
  const wanted = await page.evaluate(() => document.querySelectorAll(".task-console select")[1].options[0].value);
  await page.selectOption('.task-console select >> nth=1', wanted);
  const actual = await page.evaluate(() => document.querySelectorAll(".task-console select")[1].value);
  await capture("UI-MODEL-PICK", "详情模型选择器保持用户选择", ["选择非当前模型", "检查选择值是否被 onchange 重置"], [{name: "选中值未被重置", passed: actual === wanted, actual: {expected: wanted, actual}}], [{selector: ".task-console-controls", label: "模型选择是否生效"}]);
});

if (config.realUrl) {
  await test("REAL-LOCAL-PI", "真实 Pi 浏览器提交与结果", async () => {
    await page.goto(config.realUrl + "/#/sessions");
    await page.waitForFunction(() => document.querySelector("#connText")?.textContent === "已连接", undefined, {timeout: 10000});
    await page.fill("#fName", "QA-real-Pi-smoke");
    await page.fill("#fPrompt", "只回复 OK，不要调用工具");
    await page.click("#btnSubmit");
    await page.waitForFunction(() => document.querySelector("#taskList")?.innerText.includes("QA-real-Pi-smoke"), undefined, {timeout: 10000});
    const list = await api("/api/tasks");
    const item = list.tasks.find(t => t.name === "QA-real-Pi-smoke");
    await page.goto(config.realUrl + "/#/session/" + item.id);
    await page.waitForFunction(() => ["完成", "失败", "已中止"].includes(document.querySelector(".detail-head .status-badge")?.textContent), undefined, {timeout: 90000});
    const result = await api("/api/tasks/" + item.id);
    const log = await api("/api/tasks/" + item.id + "/log");
    await fs.writeFile(path.join(run, "logs", "real-pi-result.json"), JSON.stringify({task: result.task, log: log.records}, null, 2));
    await capture("REAL-LOCAL-PI", "真实 Pi 浏览器提交与结果", ["真实产品浏览器页面提交到独立本机 Pi 服务", "Pi 只回复 OK", "核对同一任务 API 终态和日志"], [{name: "done/agent_settled", passed: result.task.status === "done" && result.task.endReason === "agent_settled", actual: result.task.status + "/" + result.task.endReason}, {name: "真实回复 OK", passed: log.records.some(r => r.kind === "text" && r.text.trim() === "OK"), actual: log.records.filter(r => r.kind === "text").map(r => r.text)}], [{selector: ".detail-head", label: "真实 Pi 完成"}, {selector: ".dl-log", label: "真实回复证据"}], "real Pi / single host");
  });
}

console.log(JSON.stringify({records: allRecords.length, status: allRecords.reduce((a, r) => ((a[r.status] = (a[r.status] || 0) + 1), a), {})}));
if (allRecords.some(record => record.status !== "PASS")) process.exitCode = 1;

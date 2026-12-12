import assert from "node:assert/strict";
import test from "node:test";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { archive } from "../src/observations/archive.js";
import { readLog } from "../src/xml/ledger-reader.js";
import type { Audit, Lecturer } from "../src/observations/schema.js";
import { issue } from "../src/custody/snapshot.js";
import { Journal, intakeBatchLimit } from "../src/intake/journal.js";
import { TimedStore } from "../src/intake/timed.js";
import { arrivalSummary, participation, recheckReceipt, reviewAt } from "../src/intake/review.js";
import { fragments, full, logs, project } from "../examples/fixtures.js";

interface Stage {
  directory: string;
  sources: Record<string, string>;
}

async function prepare(): Promise<Stage> {
  const f = project();
  const directory = await mkdtemp(join(tmpdir(), "intake-journal-"));
  const write = async (name: string, records: Parameters<typeof full>[0]) => {
    const path = join(directory, name + ".xml");
    await writeFile(path, full(records));
    return path;
  };
  const sources = {
    session: await write("session", f.sources.session),
    field: await write("field", f.sources.field),
    teacher: await write("teacher", f.sources.teacher),
  };
  return { directory, sources };
}

async function ingestChunks(journal: Journal, source: string, path: string, arrival: number, xml: Buffer, chunk: number) {
  return journal.ingest(source, path, arrival, fragments(xml, chunk));
}

/** 每次到达落到独立且之后不可变的文件，符合真实补签流的保管方式。 */
async function batchFile(directory: string, name: string, records: Parameters<typeof full>[0]) {
  const path = join(directory, name + "-" + Math.random().toString(36).slice(2) + ".xml");
  await writeFile(path, full(records));
  return path;
}

test("arrival journal is identical for any chunking, including one-byte and tag-splitting feeds", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const xml = full(f.sources.teacher);
  const reference = await (async () => {
    const journal = await Journal.open(join(stage.directory, "ref"));
    const result = await journal.ingest("teacher", stage.sources.teacher, 180, [xml]);
    return { result, batches: journal.batches(), index: journal.index() };
  })();
  for (const size of [1, 2, 3, 7, 31, 128, 4096]) {
    const journal = await Journal.open(join(stage.directory, "size-" + size));
    const result = await ingestChunks(journal, "teacher", stage.sources.teacher, 180, xml, size);
    assert.deepEqual(result.batch, reference.result.batch);
    assert.deepEqual(journal.index(), reference.index);
  }
  const reopened = await Journal.open(join(stage.directory, "ref"));
  assert.deepEqual(reopened.batches(), reference.batches);
  assert.deepEqual(reopened.index(), reference.index);
});

test("a batch above the per-arrival limit is refused regardless of framing", async t => {
  const directory = await mkdtemp(join(tmpdir(), "intake-cap-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const f = project();
  const oversized = full(Array.from({ length: intakeBatchLimit + 1 }, (_, i) => ({ ...f.sky, id: "sky-" + i })));
  const path = join(directory, "big.xml");
  await writeFile(path, oversized);
  const journal = await Journal.open(join(directory, "store"));
  await assert.rejects(journal.ingest("field", path, 10, fragments(oversized, 1)), /at most 6000/);
  const empty = await TimedStore.open(join(directory, "store"));
  assert.deepEqual(empty.journal.batches(), []);
  await empty.close();
});

test("late retroactive second review strengthens the current conclusion but never rewrites the receipt", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  // 当天到达的完整材料，本身足以在 180 成立并签发回执。
  const teacherPath = await batchFile(stage.directory, "teacher-early", f.sources.teacher);
  const sessionPath = await batchFile(stage.directory, "session-early", f.sources.session);
  const fieldPath = await batchFile(stage.directory, "field-early", f.sources.field);
  await journal.ingest("teacher", teacherPath, 175, [full(f.sources.teacher)]);
  await journal.ingest("session", sessionPath, 175, [full(f.sources.session)]);
  await journal.ingest("field", fieldPath, 175, [full(f.sources.field)]);

  let store = await TimedStore.open(storeDir);
  const before = await reviewAt(store, "training", 175, 180);
  assert.equal(before.status, "ready");
  const receipt = issue(await store.collectionAsOf(175), "training", 180);
  assert.ok(receipt);
  await store.close();

  // 补签流：另一位独立教育者的授权与复核，业务生效时间 122（早于开证 180），实际次日 1460 才到。
  const authority: Lecturer = { ...f.authorize, id: "retro-authority", educator: "tutor-retro", from: 100, to: 200 };
  const retro: Audit = { ...f.captureReview, id: "retro-moon", at: 122, observer: authority.educator };
  const retroXml = full([authority, retro]);
  const retroPath = await batchFile(stage.directory, "retro", [authority, retro]);
  // 同一份补签无论按 1 字节还是整块到达，所有时点结果等价。
  const splitJournal = await Journal.open(join(stage.directory, "split-store"));
  const splitTeacher = await batchFile(stage.directory, "split-teacher", f.sources.teacher);
  const splitSession = await batchFile(stage.directory, "split-session", f.sources.session);
  const splitField = await batchFile(stage.directory, "split-field", f.sources.field);
  const splitRetro = await batchFile(stage.directory, "split-retro", [authority, retro]);
  await splitJournal.ingest("teacher", splitTeacher, 175, [full(f.sources.teacher)]);
  await splitJournal.ingest("session", splitSession, 175, [full(f.sources.session)]);
  await splitJournal.ingest("field", splitField, 175, [full(f.sources.field)]);
  await splitJournal.ingest("retro", splitRetro, 1460, fragments(retroXml, 1));
  await journal.ingest("retro", retroPath, 1460, [retroXml]);

  // 补签写入后重新打开存储；旧时点（截止 175）结论与回执均不受次日到达影响。
  store = await TimedStore.open(storeDir);
  const splitStore = await TimedStore.open(join(stage.directory, "split-store"));
  const historical = await recheckReceipt(store, receipt, 175, 180);
  assert.equal(historical.receiptStillConfirmed, true);
  assert.equal(historical.currentStatus, "ready");

  // 新时点：补签已进入掌握范围，当前判断仍成立；业务结论未翻转，但证据集已扩充，
  // 因此回执不再能逐字节复算，而其摘要与历史判断原样保留。
  const after = await reviewAt(store, "training", 1500, 180);
  assert.equal(after.status, "ready");
  assert.deepEqual(await reviewAt(splitStore, "training", 1500, 180), after);
  const recheck = await recheckReceipt(store, receipt, 1500, 180);
  assert.equal(recheck.receiptDigest, receipt.digest);
  assert.equal(recheck.currentStatus, "ready");
  assert.equal(recheck.conclusionChanged, false);
  assert.equal(recheck.receiptReplayableNow, false);
  assert.equal(recheck.receiptReason, "snapshot witnesses have changed");

  const ledger = arrivalSummary(store);
  assert.equal(ledger.batches, 4);
  assert.deepEqual(ledger.sources.map(row => row.source).sort(), ["field", "retro", "session", "teacher"]);
  await store.close();
  await splitStore.close();
});

test("a later approval that invalidates an earlier one is visible only after its arrival", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  await journal.ingest("session", await batchFile(stage.directory, "session", f.sources.session), 175, [full(f.sources.session)]);
  await journal.ingest("field", await batchFile(stage.directory, "field", f.sources.field), 175, [full(f.sources.field)]);
  await journal.ingest("teacher", await batchFile(stage.directory, "teacher", f.sources.teacher), 175, [full(f.sources.teacher)]);
  const receipt = issue(logs(f.sources), "training", 180);
  assert.ok(receipt);

  // 后来失效的审批：对 moon 在 130 作出拒绝，业务上取代 122 的接受。
  const refusal: Audit = { ...f.captureReview, id: "refusal-moon", at: 130, outcome: "rejected" };
  const refusalPath = await batchFile(stage.directory, "refusal", [refusal]);
  await journal.ingest("late", refusalPath, 2000, [full([refusal])]);

  const store = await TimedStore.open(storeDir);
  const early = await reviewAt(store, "training", 175, 180);
  assert.equal(early.status, "ready");
  const late = await reviewAt(store, "training", 2000, 180);
  assert.equal(late.status, "pending");
  const recheck = await recheckReceipt(store, receipt, 2000, 180);
  // 业务结论由 ready 翻转为 pending；回执无法再复算，但其文件与摘要原样保留。
  assert.equal(recheck.receiptStillConfirmed, false);
  assert.equal(recheck.receiptReplayableNow, false);
  assert.equal(recheck.receiptReason, "review is no longer definitive");
  assert.equal(recheck.currentStatus, "pending");
  assert.equal(recheck.conclusionChanged, true);
  // 回执本身仍可独立解析，且它引用的每条来源片段仍可按索引定位核验。
  for (const witness of receipt.witnesses) {
    const located = await store.fetch(witness.origin, witness.ordinal);
    assert.equal(located.status, "found");
  }
  await store.close();
});

test("participation report separates receipt evidence from late arrivals and current judgment", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  await journal.ingest("session", await batchFile(stage.directory, "p-session", f.sources.session), 175, [full(f.sources.session)]);
  await journal.ingest("field", await batchFile(stage.directory, "p-field", f.sources.field), 175, [full(f.sources.field)]);
  const earlyTeacher = f.sources.teacher.filter(row => row.id !== f.captureReview.id && row.id !== f.authorize.id);
  await journal.ingest("teacher", await batchFile(stage.directory, "p-teacher", earlyTeacher), 175, [full(earlyTeacher)]);
  assert.equal(issue(logs({ ...f.sources, teacher: earlyTeacher }), "training", 180), null);
  const complete = issue(logs(f.sources), "training", 180);
  assert.ok(complete);
  // 补签流同时带来独立教育者的授权与审批，业务生效时间早于开证、实际到达在第二天。
  const authority: Lecturer = { ...f.authorize, id: "retro-authority", educator: "tutor-retro", from: 100, to: 200 };
  const retro: Audit = { ...f.captureReview, id: "retro-moon", at: 122, observer: authority.educator };
  const retroXml = full([authority, retro]);
  const retroPath = await batchFile(stage.directory, "p-retro", [authority, retro]);
  await journal.ingest("retro", retroPath, 1460, [retroXml]);

  const store = await TimedStore.open(storeDir);
  const report = await participation(store, complete, 1500, 180, 200);
  assert.ok(report.totals.arrivedAfterReceipt >= 1);
  const retroRow = report.rows.find(row => row.origin === "retro");
  assert.ok(retroRow);
  assert.equal(retroRow!.usedByReceipt, false);
  assert.equal(retroRow!.usedByCurrent, true);
  assert.equal(retroRow!.arrivedAfterReceipt, true);
  for (const row of report.rows.filter(row => row.origin !== "retro")) {
    assert.equal(row.arrivedAfterReceipt, false);
    assert.equal(row.usedByReceipt, true);
  }
  const capped = await participation(store, complete, 1500, 180, 2);
  assert.equal(capped.rows.length, 2);
  assert.ok(capped.omitted > 0);
  await store.close();
});

test("indexed fetch reads only the cited byte range and refuses unknown or future ordinals", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  await journal.ingest("field", stage.sources.field, 175, fragments(full(f.sources.field), 1));
  const store = await TimedStore.open(storeDir);
  const first = await store.fetch("field", 1);
  assert.equal(first.status, "found");
  if (first.status === "found") {
    assert.equal(first.item.record.id, f.capture.id);
    const indexed = journal.index("field")[0]!;
    assert.deepEqual(first.item.witnesses[0], { origin: indexed.origin, ordinal: indexed.ordinal,
      from: indexed.from, to: indexed.to, canonical: indexed.canonical });
  }
  const second = await store.fetch("field", 2);
  assert.equal(second.status, "found");
  if (second.status === "found") {
    assert.equal(second.item.record.id, f.sky.id);
  }
  assert.deepEqual(await store.fetch("field", 3), { status: "not-arrived-yet", arrivedAt: 175 });
  assert.deepEqual(await store.fetch("ghost", 1), { status: "unknown-source" });
  await store.close();
});

test("a source arriving in several batches keeps continuous ordinals and per-batch time isolation", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  const firstPath = await batchFile(stage.directory, "field-a", [f.capture]);
  const secondPath = await batchFile(stage.directory, "field-b", [f.sky]);
  await journal.ingest("field", firstPath, 100, fragments(full([f.capture]), 1));
  await journal.ingest("field", secondPath, 200, fragments(full([f.sky]), 1));
  assert.deepEqual(journal.batches().map(b => b.ordinals), [{ first: 1, last: 1 }, { first: 2, last: 2 }]);
  const store = await TimedStore.open(storeDir);
  const atFirst = await store.collectionAsOf(100);
  assert.deepEqual([...atFirst.values.keys()], [f.capture.id]);
  const atSecond = await store.collectionAsOf(200);
  assert.deepEqual([...atSecond.values.keys()].sort(), [f.capture.id, f.sky.id].sort());
  // 两个批次各自指向独立文件，按全局序号定位取回且来源坐标连续。
  const one = await store.fetch("field", 1);
  const two = await store.fetch("field", 2);
  assert.equal(one.status === "found" && one.item.record.id, f.capture.id);
  assert.equal(two.status === "found" && two.item.record.id, f.sky.id);
  if (one.status === "found" && two.status === "found") {
    assert.equal(one.item.witnesses[0].ordinal, 1);
    assert.equal(two.item.witnesses[0].ordinal, 2);
    assert.ok(two.item.witnesses[0].from > one.item.witnesses[0].to);
  }
  await store.close();
});

test("rebuilt collections keep source byte accounting and match direct archives", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  for (const [name, records] of Object.entries(f.sources)) {
    await journal.ingest(name, stage.sources[name as keyof typeof stage.sources], 175, fragments(full(records), 3));
  }
  const store = await TimedStore.open(storeDir);
  const rebuilt = await store.collectionAsOf(175);
  const direct = logs(f.sources, 7);
  assert.equal(rebuilt.values.size, direct.values.size);
  assert.deepEqual([...rebuilt.values.keys()].sort(), [...direct.values.keys()].sort());
  const review = await reviewAt(store, "training", 175, 180);
  assert.equal(review.status, "ready");
  assert.equal(review.evidence.length, 8);
  await store.close();
});

test("tampered origin bytes are detected when an indexed range is replayed", async t => {
  const stage = await prepare();
  t.after(() => rm(stage.directory, { recursive: true, force: true }));
  const f = project();
  const storeDir = join(stage.directory, "store");
  const journal = await Journal.open(storeDir);
  await journal.ingest("field", stage.sources.field, 175, [full(f.sources.field)]);
  await writeFile(stage.sources.field, full([{ ...f.capture, label: "tampered" }, f.sky]));
  const store = await TimedStore.open(storeDir);
  // 无论篡改表现为截断、解析失败还是摘要不符，定位读取都必须拒绝该来源片段。
  await assert.rejects(store.fetch("field", 1), /no longer (match|parses)|truncated/);
  await assert.rejects(store.collectionAsOf(175), /no longer (match|parses)|truncated/);
  await store.close();
});

test("journal replay rejects broken sequence and digest lines", async t => {
  const directory = await mkdtemp(join(tmpdir(), "intake-tamper-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const f = project();
  const path = join(directory, "field.xml");
  await writeFile(path, full(f.sources.field));
  const journal = await Journal.open(join(directory, "store"));
  await journal.ingest("field", path, 10, [full(f.sources.field)]);
  const target = join(directory, "store", "journal.jsonl");
  const { readFile } = await import("node:fs/promises");
  const raw = await readFile(target, "utf-8");
  const line = JSON.parse(raw.split("\n")[0]!) as { entry: { arrival: number }; digest: string };
  line.entry.arrival = 999;
  await writeFile(target, JSON.stringify(line) + "\n");
  await assert.rejects(Journal.open(join(directory, "store")), /digest/);
});

test("archive helper still rejects the same canonical record under two fingerprints", () => {
  const f = project();
  const a = readLog("field", [full([f.capture])]);
  const b = readLog("mirror", [full([{ ...f.capture, label: "other" }])]);
  const data = archive([a, b]);
  assert.equal(data.conflicts.has(f.capture.id), true);
});

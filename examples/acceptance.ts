import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assess } from "../src/lesson/review.js";
import { issue, verify } from "../src/custody/snapshot.js";
import { certifyPacket, studyPacket } from "../src/custody/transcript.js";
import { Journal, intakeBatchLimit } from "../src/intake/journal.js";
import { TimedStore } from "../src/intake/timed.js";
import { participation, recheckReceipt, reviewAt } from "../src/intake/review.js";
import type { Audit, Evidence, Lecturer } from "../src/observations/schema.js";
import { fragments, full, logs, project } from "./fixtures.js";

const sample = project();
const coarse = logs(sample.sources, 16384);
const fine = logs(sample.sources, 1);
assert.deepEqual(assess(coarse, "training", 180), assess(fine, "training", 180));
const receipt = issue(coarse, "training", 180);
assert.ok(receipt);
assert.deepEqual(verify(fine, receipt), { valid: true });
const output = studyPacket(coarse, receipt, 16_000);
assert.equal(output.ready, true);
assert.equal(certifyPacket(Buffer.from(output.xml), receipt).valid, true);
assert.equal(studyPacket(fine, receipt, output.bytes - 1).ready, false);
const missing = logs({ ...sample.sources, field: [sample.capture, { ...sample.sky, from: 111 }] }, 2);
const next = assess(missing, "training", 180);
assert.equal(next.status, "pending");
assert.equal(issue(missing, "training", 180), null);

// 双时态保管：早期回执独立保留；补签业务时间更早、实际次日到达，只在授权时点进入当前判断。
const directory = await mkdtemp(join(tmpdir(), "acceptance-intake-"));
try {
  const writeBatch = async (name: string, records: Evidence[]) => {
    const path = join(directory, name + ".xml");
    await writeFile(path, full(records));
    return path;
  };
  const storeDir = join(directory, "store");
  const journal = await Journal.open(storeDir);
  const teacherPath = await writeBatch("teacher", sample.sources.teacher);
  const sessionPath = await writeBatch("session", sample.sources.session);
  const fieldPath = await writeBatch("field", sample.sources.field);
  await journal.ingest("teacher", teacherPath, 175, fragments(full(sample.sources.teacher), 13));
  await journal.ingest("session", sessionPath, 175, fragments(full(sample.sources.session), 13));
  await journal.ingest("field", fieldPath, 175, fragments(full(sample.sources.field), 13));
  let store = await TimedStore.open(storeDir);
  assert.equal((await reviewAt(store, "training", 175, 180)).status, "ready");
  const earlyReceipt = issue(await store.collectionAsOf(175), "training", 180);
  assert.ok(earlyReceipt);
  await store.close();

  const authority: Lecturer = { ...sample.authorize, id: "retro-authority", educator: "tutor-retro", from: 100, to: 200 };
  const retro: Audit = { ...sample.captureReview, id: "retro-moon", at: 122, observer: authority.educator };
  const retroRecords = [authority, retro];
  const retroXml = full(retroRecords);
  const retroPath = await writeBatch("retro", retroRecords);
  // 同一份补签按单字节喂入，与整块到达在所有时点结果等价。
  const splitJournal = await Journal.open(join(directory, "split"));
  await splitJournal.ingest("teacher", await writeBatch("split-teacher", sample.sources.teacher), 175,
    fragments(full(sample.sources.teacher), 1));
  await splitJournal.ingest("session", await writeBatch("split-session", sample.sources.session), 175,
    fragments(full(sample.sources.session), 1));
  await splitJournal.ingest("field", await writeBatch("split-field", sample.sources.field), 175,
    fragments(full(sample.sources.field), 1));
  await splitJournal.ingest("retro", await writeBatch("split-retro", retroRecords), 1460, fragments(retroXml, 1));
  await journal.ingest("retro", retroPath, 1460, [retroXml]);

  store = await TimedStore.open(storeDir);
  const splitStore = await TimedStore.open(join(directory, "split"));
  assert.deepEqual(await reviewAt(store, "training", 1500, 180),
    await reviewAt(splitStore, "training", 1500, 180));
  const historical = await recheckReceipt(store, earlyReceipt, 175, 180);
  assert.equal(historical.receiptStillConfirmed, true);
  const current = await recheckReceipt(store, earlyReceipt, 1500, 180);
  assert.equal(current.conclusionChanged, false);
  const report = await participation(store, earlyReceipt, 1500, 180, 200);
  assert.ok(report.rows.some(row => row.origin === "retro" && row.arrivedAfterReceipt && !row.usedByReceipt));
  assert.equal(intakeBatchLimit, 6000);
  await store.close();
  await splitStore.close();
} finally {
  await rm(directory, { recursive: true, force: true });
}

console.log(JSON.stringify({ coarseEqualsFine: true, accepted: receipt.material.length, receipt: receipt.digest,
  bytes: output.bytes, partial: next.status, bitemporal: true }));

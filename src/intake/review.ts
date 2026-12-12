import { assess } from "../lesson/review.js";
import { parse, verify } from "../custody/snapshot.js";
import { dedup } from "../observations/archive.js";
import { code, count, type Original } from "../observations/schema.js";
import type { TimedStore } from "./timed.js";

export interface TimedReview {
  session: string;
  arrivalCutoff: number;
  businessAt: number;
  status: string;
  problems: string[];
  arrival: { sources: number; batches: number; records: number; latest: number | null };
  evidence: Original[];
}

/** 在“到达截止时间 + 业务核查时点”两个独立维度上复核一节课。 */
export async function reviewAt(store: TimedStore, session: string, arrivalCutoff: number,
  businessAt: number): Promise<TimedReview> {
  code(session);
  count(arrivalCutoff, 0, 1_000_000, "arrival cutoff");
  count(businessAt, 0, 1_000_000, "business review time");
  const collection = await store.collectionAsOf(arrivalCutoff);
  const result = assess(collection, session, businessAt);
  const batches = store.journal.batches().filter(batch => batch.arrival <= arrivalCutoff);
  const sources = new Set(batches.map(batch => batch.source));
  const latest = batches.reduce((max, batch) => Math.max(max, batch.arrival), -1);
  return { session, arrivalCutoff, businessAt, status: result.status, problems: result.problems ?? [],
    arrival: { sources: sources.size, batches: batches.length,
      records: batches.reduce((sum, batch) => sum + batch.accepted, 0), latest: latest < 0 ? null : latest },
    evidence: result.status === "unknown" ? [] : dedup(result.evidence) };
}

export interface ReceiptRecheck {
  receiptDigest: string;
  issuedAt: number;
  arrivalCutoff: number;
  businessAt: number;
  /** 历史回执自身是否仍可由该时点掌握的材料独立复算（旧判断原样保留的依据）。 */
  receiptStillConfirmed: boolean;
  receiptReason: string | null;
  /** 按指定到达时点重建后，当前业务判断是什么（迟到且有权限的材料可以改变它）。 */
  currentStatus: string;
  currentProblems: string[];
  /** 业务结论是否相对回执（ready）发生翻转；证据集的扩充不视为结论改变。 */
  conclusionChanged: boolean;
  /** 当前掌握材料能否逐字节复算出回执（迟到证据会改变证据集，但不动业务结论）。 */
  receiptReplayableNow: boolean;
}

/** 接收端同时复查旧回执与指定时点的新结论，两者互不覆盖。 */
export async function recheckReceipt(store: TimedStore, raw: unknown, arrivalCutoff: number,
  businessAt: number): Promise<ReceiptRecheck> {
  const saved = parse(raw);
  const historical = await store.collectionAsOf(arrivalCutoff);
  const check = verify(historical, saved);
  const current = assess(historical, saved.session, businessAt);
  return { receiptDigest: saved.digest, issuedAt: saved.at, arrivalCutoff, businessAt,
    receiptStillConfirmed: check.valid, receiptReason: check.valid ? null : check.reason,
    currentStatus: current.status, currentProblems: current.problems ?? [],
    conclusionChanged: current.status !== "ready", receiptReplayableNow: check.valid };
}

export interface ParticipationRow {
  origin: string;
  ordinal: number;
  from: number;
  to: number;
  canonical: string;
  arrivedAt: number;
  recordId: string;
  kind: string;
  usedByReceipt: boolean;
  usedByCurrent: boolean;
  arrivedAfterReceipt: boolean;
}

/**
 * 逐条列出某次判断用到的来源片段：回执当时引用了哪些、指定时点的当前判断引用了哪些、
 * 哪些是回执签发之后才到达的。接收端据此单独复查每份材料参与了哪次判断。
 */
export async function participation(store: TimedStore, raw: unknown, arrivalCutoff: number,
  businessAt: number, limit: number) {
  count(limit, 1, 200, "participation row limit");
  const saved = parse(raw);
  const receiptRefs = new Map(saved.witnesses.map(ref => [ref.origin + "/" + ref.ordinal, ref]));
  const collection = await store.collectionAsOf(arrivalCutoff);
  const current = assess(collection, saved.session, businessAt);
  const currentRefs = new Map((current.status === "unknown" ? [] : current.evidence)
    .map(ref => [ref.origin + "/" + ref.ordinal, ref]));
  const rows: ParticipationRow[] = [];
  const seen = new Set<string>();
  const index = store.journal.index();
  // 预计算每条来源序号对应的到达时间，避免对每个引用重新扫描全部批次。
  const arrivalByRef = new Map<string, number>();
  for (const batch of store.journal.batches()) {
    for (let ordinal = batch.ordinals.first; ordinal <= batch.ordinals.last; ordinal++) {
      arrivalByRef.set(batch.source + "/" + ordinal, batch.arrival);
    }
  }
  for (const ref of [...receiptRefs.values(), ...currentRefs.values()]) {
    const key = ref.origin + "/" + ref.ordinal;
    if (seen.has(key)) {
      continue;
    }
    seen.add(key);
    const indexed = index.find(row => row.origin === ref.origin && row.ordinal === ref.ordinal);
    const arrivedAt = arrivalByRef.get(key) ?? null;
    rows.push({ origin: ref.origin, ordinal: ref.ordinal, from: ref.from, to: ref.to,
      canonical: ref.canonical, arrivedAt: arrivedAt ?? -1,
      recordId: indexed?.id ?? "unindexed", kind: indexed?.kind ?? "unindexed",
      usedByReceipt: receiptRefs.has(key), usedByCurrent: currentRefs.has(key),
      arrivedAfterReceipt: arrivedAt !== null && arrivedAt > saved.at });
  }
  rows.sort((a, b) => a.origin.localeCompare(b.origin, "en") || a.ordinal - b.ordinal);
  const totals = { receiptOnly: 0, currentOnly: 0, shared: 0, arrivedAfterReceipt: 0 };
  for (const row of rows) {
    if (row.usedByReceipt && row.usedByCurrent) {
      totals.shared++;
    } else if (row.usedByReceipt) {
      totals.receiptOnly++;
    } else {
      totals.currentOnly++;
    }
    if (row.arrivedAfterReceipt) {
      totals.arrivedAfterReceipt++;
    }
  }
  return { session: saved.session, issuedAt: saved.at, arrivalCutoff, businessAt, totals,
    omitted: Math.max(0, rows.length - limit), rows: rows.slice(0, limit) };
}

export function arrivalSummary(store: TimedStore) {
  const batches = store.journal.batches();
  const sources = new Map<string, { source: string; batches: number; records: number; rejected: number;
    firstArrival: number; lastArrival: number; bytes: number }>();
  for (const batch of batches) {
    const row = sources.get(batch.source) ?? { source: batch.source, batches: 0, records: 0, rejected: 0,
      firstArrival: batch.arrival, lastArrival: batch.arrival, bytes: 0 };
    row.batches++;
    row.records += batch.accepted;
    row.rejected += batch.rejected;
    row.firstArrival = Math.min(row.firstArrival, batch.arrival);
    row.lastArrival = Math.max(row.lastArrival, batch.arrival);
    row.bytes = Math.max(row.bytes, batch.bytes.end);
    sources.set(batch.source, row);
  }
  return { batches: batches.length, sources: Array.from(sources.values())
    .sort((a, b) => a.source.localeCompare(b.source, "en")) };
}

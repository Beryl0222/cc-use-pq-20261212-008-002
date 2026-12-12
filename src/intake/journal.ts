import { mkdir, open } from "node:fs/promises";
import { join } from "node:path";
import { code, count, fingerprint, type Evidence, type Original } from "../observations/schema.js";
import { hash, limits } from "../xml/tokenizer.js";
import { DocumentStream } from "../xml/ledger-reader.js";

/** 单批（一次到达）最多接受的材料条数。 */
export const intakeBatchLimit = 6000;

/** 一次到达的一批材料。同一来源可分任意多次到达，序号在来源内连续。 */
export interface BatchEntry {
  source: string;
  arrival: number;
  sequence: number;
  ordinals: { first: number; last: number };
  bytes: { start: number; end: number };
  accepted: number;
  rejected: number;
  digest: string;
}

/** 索引行：全局来源坐标 + 该到达批次自己文件内的局部字节区间。 */
export interface IndexLine extends Original {
  id: string;
  kind: Evidence["kind"];
  canonical: string;
  path: string;
  localFrom: number;
  localTo: number;
}

interface PersistedEntry {
  type: "batch";
  path: string;
  entry: BatchEntry;
  index: IndexLine[];
  digest: string;
}

interface StoredLine {
  path: string;
  batch: BatchEntry;
  index: IndexLine[];
}

/** 追加写、按来源维护字节偏移索引的到达日志。 */
export class Journal {
  private readonly lines: StoredLine[] = [];
  private readonly nextSequence = new Map<string, number>();
  private readonly nextOrdinal = new Map<string, number>();
  private readonly lastArrival = new Map<string, number>();
  private readonly bytesTotal = new Map<string, number>();

  private constructor(private readonly directory: string) {}

  static async open(directory: string) {
    const journal = new Journal(directory);
    await mkdir(join(directory, "index"), { recursive: true });
    const file = join(directory, "journal.jsonl");
    const handle = await open(file, "a+").catch(error => {
      if (error && typeof error === "object" && "code" in error && (error as NodeJS.ErrnoException).code === "ENOENT") {
        return null;
      }
      throw error;
    });
    if (!handle) {
      return journal;
    }
    try {
      const raw = await handle.readFile("utf-8");
      for (const line of raw.split("\n")) {
        if (!line) {
          continue;
        }
        journal.commit(journal.restore(line));
      }
    } finally {
      await handle.close();
    }
    return journal;
  }

  private restore(line: string): StoredLine {
    let parsed: PersistedEntry;
    try {
      parsed = JSON.parse(line) as PersistedEntry;
    } catch {
      throw new RangeError("journal contains an unreadable line");
    }
    if (!parsed || parsed.type !== "batch" || typeof parsed.path !== "string" || !parsed.path
      || !parsed.entry || !Array.isArray(parsed.index) || typeof parsed.digest !== "string") {
      throw new RangeError("invalid journal entry");
    }
    const payload = { type: parsed.type, path: parsed.path, entry: parsed.entry, index: parsed.index };
    if (hash(JSON.stringify(payload)) !== parsed.digest) {
      throw new RangeError("journal line no longer agrees with its digest");
    }
    const b = parsed.entry;
    const source = code(b.source);
    const arrival = count(b.arrival, 0, 1_000_000, "arrival time");
    const sequence = count(b.sequence, 1, 1_000_000, "batch sequence");
    const accepted = count(b.accepted, 0, intakeBatchLimit, "batch accepted count");
    const rejected = count(b.rejected, 0, 1_000_000, "batch rejected count");
    const ordinals = { first: count(b.ordinals.first, 1, limits.elements, "first ordinal"),
      last: count(b.ordinals.last, b.ordinals.first, limits.elements, "last ordinal") };
    const bytes = { start: count(b.bytes.start, 0, limits.stream - 1, "source start"),
      end: count(b.bytes.end, b.bytes.start + 1, limits.stream, "source end") };
    const digest = typeof b.digest === "string" && /^[0-9a-f]{64}$/.test(b.digest) ? b.digest
      : (() => { throw new RangeError("invalid batch digest"); })();
    const index: IndexLine[] = parsed.index.map(item => {
      const from = count(item.from, bytes.start, bytes.end - 1, "index beginning");
      const to = count(item.to, from + 1, bytes.end, "index end");
      const localFrom = count(item.localFrom, 0, item.localTo - 1, "local index beginning");
      const localTo = count(item.localTo, localFrom + 1, limits.stream, "local index end");
      const kinds = ["session", "capture", "weather", "audit", "lecturer", "reservation"] as const;
      if (typeof item.kind !== "string" || !kinds.includes(item.kind as (typeof kinds)[number])) {
        throw new RangeError("invalid indexed record kind");
      }
      if (typeof item.path !== "string" || item.path !== parsed.path) {
        throw new RangeError("index path must point at its batch origin");
      }
      if (typeof item.canonical !== "string" || !/^[0-9a-f]{64}$/.test(item.canonical)) {
        throw new RangeError("invalid indexed evidence digest");
      }
      return { id: code(item.id), kind: item.kind, origin: source,
        ordinal: count(item.ordinal, ordinals.first, ordinals.last, "index ordinal"),
        from, to, canonical: item.canonical, path: item.path, localFrom, localTo };
    });
    return { path: parsed.path, batch: { source, arrival, sequence, ordinals, bytes, accepted, rejected, digest }, index };
  }

  private commit(line: StoredLine) {
    const { batch, index } = line;
    const expectedSequence = this.nextSequence.get(batch.source) ?? 1;
    if (batch.sequence !== expectedSequence) {
      throw new RangeError("journal batch sequence is not continuous");
    }
    const expectedOrdinal = this.nextOrdinal.get(batch.source) ?? 1;
    if (batch.ordinals.first !== expectedOrdinal) {
      throw new RangeError("journal ordinal sequence is not continuous");
    }
    if (index.length !== batch.accepted || batch.ordinals.last !== expectedOrdinal + batch.accepted - 1) {
      throw new RangeError("journal index does not match its batch");
    }
    let previous = batch.ordinals.first - 1;
    for (const row of index) {
      if (row.ordinal !== previous + 1 || row.from < batch.bytes.start || row.to > batch.bytes.end
        || row.path !== line.path) {
        throw new RangeError("journal index range is outside its batch");
      }
      previous = row.ordinal;
    }
    const priorArrival = this.lastArrival.get(batch.source);
    if (priorArrival !== undefined && batch.arrival < priorArrival) {
      throw new RangeError("arrival times must not move backwards for a source");
    }
    this.lines.push(line);
    this.nextSequence.set(batch.source, expectedSequence + 1);
    this.nextOrdinal.set(batch.source, batch.ordinals.last + 1);
    this.lastArrival.set(batch.source, batch.arrival);
    this.bytesTotal.set(batch.source, batch.bytes.end);
  }

  batches() {
    return this.lines.map(({ batch }) => ({ ...batch }));
  }

  index(source?: string) {
    const rows = this.lines.flatMap(({ index }) => index);
    return (source ? rows.filter(row => row.origin === source) : rows).map(row => ({ ...row }));
  }

  arrivals() {
    return Array.from(this.lastArrival.entries()).map(([source, arrival]) => ({ source, arrival }))
      .sort((a, b) => a.source.localeCompare(b.source, "en"));
  }

  /**
   * 接收一次到达。chunks 可以是任意短块，逐字节喂入流式解析器；
   * 同一份材料无论怎样切分（甚至在多字节字符或标签中间断开），
   * 归档出的规范记录与字节范围都完全一致。
   */
  async ingest(source: string, path: string, arrival: number, chunks: Iterable<Uint8Array>) {
    code(source);
    count(arrival, 0, 1_000_000, "arrival time");
    const priorArrival = this.lastArrival.get(source);
    if (priorArrival !== undefined && arrival < priorArrival) {
      throw new RangeError("arrival times must not move backwards for a source");
    }
    const reader = new DocumentStream(source);
    let fed = 0;
    for (const chunk of chunks) {
      fed += chunk.length;
      reader.feed(chunk);
    }
    const parsed = reader.finish();
    if (parsed.bytes !== fed) {
      throw new RangeError("stream byte accounting mismatch");
    }
    if (parsed.entries.length > intakeBatchLimit) {
      throw new RangeError("a single arrival batch holds at most " + intakeBatchLimit + " materials");
    }
    const sequence = this.nextSequence.get(source) ?? 1;
    const first = this.nextOrdinal.get(source) ?? 1;
    const start = this.bytesTotal.get(source) ?? 0;
    if (start + parsed.bytes > limits.stream) {
      throw new RangeError("source byte ceiling reached");
    }
    if (first - 1 + parsed.entries.length > limits.elements) {
      throw new RangeError("source record ceiling reached");
    }
    const index: IndexLine[] = parsed.entries.map((entry, position) => {
      const witness = entry.witnesses[0];
      if (witness.ordinal !== position + 1) {
        throw new RangeError("stream ordinal accounting mismatch");
      }
      return { id: entry.record.id, kind: entry.record.kind, origin: source,
        ordinal: first + position, from: start + witness.from, to: start + witness.to,
        canonical: fingerprint(entry.record), path, localFrom: witness.from, localTo: witness.to };
    });
    const batch: BatchEntry = { source, arrival, sequence,
      ordinals: { first, last: first + parsed.entries.length - 1 },
      bytes: { start, end: start + parsed.bytes },
      accepted: parsed.entries.length, rejected: parsed.rejected,
      digest: hash(source + ":" + sequence + ":" + arrival + ":" + start + ":" + parsed.bytes) };
    const line: StoredLine = { path, batch, index };
    await this.persist(line);
    this.commit(line);
    return { batch: { ...batch }, issues: parsed.issues, rejected: parsed.rejected };
  }

  private async persist(line: StoredLine) {
    const payload = { type: "batch" as const, path: line.path, entry: line.batch, index: line.index };
    const record: PersistedEntry = { ...payload, digest: hash(JSON.stringify(payload)) };
    const journal = await open(join(this.directory, "journal.jsonl"), "a");
    try {
      await journal.appendFile(JSON.stringify(record) + "\n", "utf-8");
      await journal.sync();
    } finally {
      await journal.close();
    }
    const indexHandle = await open(join(this.directory, "index", line.batch.source + ".ndjson"), "a");
    try {
      for (const row of line.index) {
        await indexHandle.appendFile(JSON.stringify(row) + "\n", "utf-8");
      }
      await indexHandle.sync();
    } finally {
      await indexHandle.close();
    }
  }
}

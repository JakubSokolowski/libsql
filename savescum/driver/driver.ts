import * as sdk from "./savescum.ts";

const PRIMARY_URL = (process.env.PRIMARY_URL ?? "http://primary:8080").replace(/\/+$/, "");
const REPLICA_URLS = (process.env.REPLICA_URLS ?? "http://replica1:8080,http://replica2:8080")
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

interface NodeInfo {
  name: string;
  url: string;
  role: "primary" | "replica";
}

const ALL_NODES: NodeInfo[] = [
  { name: "primary", url: PRIMARY_URL, role: "primary" },
  ...REPLICA_URLS.map((url, idx) => ({
    name: `replica${idx + 1}`,
    url,
    role: "replica" as const,
  })),
];

const KV_KEYS = ["k0", "k1", "k2", "k3"] as const;
const ELLE_KEYS = ["x0", "x1", "x2", "x3"] as const;

type HranaArg =
  | { type: "null" }
  | { type: "integer"; value: string }
  | { type: "text"; value: string };

interface HranaStmt {
  sql: string;
  args?: HranaArg[];
  want_rows?: boolean;
  replication_index?: string;
}

type HranaReq =
  | { type: "execute"; stmt: HranaStmt }
  | { type: "close" };

interface HranaCell {
  type: "null" | "integer" | "float" | "text" | "blob";
  value?: string | number;
  base64?: string;
}

interface HranaStmtResult {
  cols?: Array<{ name?: string | null }>;
  rows?: HranaCell[][];
  affected_row_count?: number;
  last_insert_rowid?: string | null;
  replication_index?: string | null;
}

interface HranaStreamResult {
  type: "ok" | "error";
  response?: {
    type: string;
    result?: HranaStmtResult;
  };
  error?: {
    message?: string;
    code?: string;
  };
}

interface HranaPipelineResp {
  baton?: string | null;
  base_url?: string | null;
  results?: HranaStreamResult[];
}

type PipelineOutcome =
  | {
      kind: "ok";
      baton: string | null;
      results: HranaStmtResult[];
      maxRepIdx: bigint | null;
    }
  | {
      kind: "sql_error";
      code: string;
      message: string;
      baton: string | null;
      failedIndex: number;
    }
  | {
      kind: "transport_error";
      status: number;
      message: string;
    };

function cellText(cell: HranaCell | undefined): string | null {
  if (!cell || cell.type === "null") return null;
  if (cell.value !== undefined) return String(cell.value);
  return null;
}

function cellInt(cell: HranaCell | undefined): number | null {
  const s = cellText(cell);
  if (s === null) return null;
  const n = Number(s);
  return Number.isFinite(n) ? n : null;
}

function parseRepIdx(raw: string | null | undefined): bigint | null {
  if (!raw) return null;
  try {
    return BigInt(raw);
  } catch {
    return null;
  }
}

async function checkHealth(node: NodeInfo, timeoutMs = 600): Promise<boolean> {
  try {
    const res = await fetch(`${node.url}/health`, {
      method: "GET",
      signal: AbortSignal.timeout(timeoutMs),
    });
    await res.body?.cancel?.().catch(() => {});
    return res.status === 200;
  } catch {
    return false;
  }
}

async function hranaPipeline(
  node: NodeInfo,
  requests: HranaReq[],
  baton: string | null = null,
  timeoutMs = 1200
): Promise<PipelineOutcome> {
  try {
    const res = await fetch(`${node.url}/v2/pipeline`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ baton, requests }),
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (res.status !== 200) {
      const text = await res.text().catch(() => "");
      return {
        kind: "transport_error",
        status: res.status,
        message: `http_${res.status}:${text.slice(0, 120)}`,
      };
    }
    const body = (await res.json()) as HranaPipelineResp;
    const rawResults = Array.isArray(body.results) ? body.results : [];
    const stmtResults: HranaStmtResult[] = [];
    let maxRepIdx: bigint | null = null;

    for (let i = 0; i < rawResults.length; i++) {
      const entry = rawResults[i]!;
      if (entry.type === "error") {
        return {
          kind: "sql_error",
          code: entry.error?.code ?? "SQL_ERROR",
          message: entry.error?.message ?? "unknown sql error",
          baton: body.baton ?? null,
          failedIndex: i,
        };
      }
      if (entry.response?.type === "execute" && entry.response.result) {
        const sr = entry.response.result;
        stmtResults.push(sr);
        const idx = parseRepIdx(sr.replication_index);
        if (idx !== null && (maxRepIdx === null || idx > maxRepIdx)) {
          maxRepIdx = idx;
        }
      }
    }

    return {
      kind: "ok",
      baton: body.baton ?? null,
      results: stmtResults,
      maxRepIdx,
    };
  } catch (err) {
    return {
      kind: "transport_error",
      status: 0,
      message: err instanceof Error ? err.message : String(err),
    };
  }
}

async function execOne(
  node: NodeInfo,
  stmt: HranaStmt,
  timeoutMs = 1200
): Promise<PipelineOutcome> {
  return hranaPipeline(node, [{ type: "execute", stmt }, { type: "close" }], null, timeoutMs);
}

async function closeBatonQuietly(node: NodeInfo, baton: string | null): Promise<void> {
  if (!baton) return;
  await hranaPipeline(
    node,
    [
      { type: "execute", stmt: { sql: "ROLLBACK", want_rows: false } },
      { type: "close" },
    ],
    baton,
    500
  ).catch(() => {});
}

// Persistent model state across workload episodes (the database persists across episodes).
const model = {
  // Authoritative latest replication index reported by primary (or a replica-forwarded write).
  // May move backwards if primary resets its replication log after a dirty restart.
  primaryRepIdx: 0n,
  // Lifetime monotonic peak used only for guidance telemetry (maximize / sometimesGte).
  peakRepIdx: 0n,
  nextKvOpId: 1,
  nextKvVersion: 1,
  nextTxId: 1,
  nextAppendVal: 1,
  nextLedgerSeq: 1,
  ackedLedgerSeqs: new Set<number>(),
  maxObservedLedgerCount: 0,
  lastKnownKv: new Map<string, string>(),
  committedTxCount: 0,
  abortedTxCount: 0,
  milestones: {
    primaryWrote: false,
    replica1Read: false,
    replica2Read: false,
    replicaForwarded: false,
    txCommitted: false,
    casOk: false,
  },
  stepsSinceHeal: 0,
};

function observeRepIdx(
  node: NodeInfo,
  idx: bigint | null,
  isPrimaryAuthoritative = node.role === "primary"
): void {
  if (idx === null) return;
  if (isPrimaryAuthoritative) {
    if (idx < model.primaryRepIdx) {
      sdk.reachable("primary_rep_idx_reset");
    }
    model.primaryRepIdx = idx;
  }
  if (idx > model.peakRepIdx) {
    model.peakRepIdx = idx;
    const asNum = Number(idx);
    if (Number.isSafeInteger(asNum)) {
      sdk.maximize("max_replication_index", asNum);
      sdk.sometimesGte("replication_index_depth", asNum, 15);
    }
  }
}

function recordClusterProgress(ok: boolean, node: NodeInfo): void {
  if (!ok) return;
  if (node.name === "primary") model.milestones.primaryWrote = true;
  if (node.name === "replica1") model.milestones.replica1Read = true;
  if (node.name === "replica2") model.milestones.replica2Read = true;
  sdk.sometimesAll("full_cluster_exercised", {
    primary_wrote: model.milestones.primaryWrote,
    replica1_read: model.milestones.replica1Read,
    replica2_read: model.milestones.replica2Read,
    tx_committed: model.milestones.txCommitted,
    cas_ok: model.milestones.casOk,
  });
}

function isExpectedSqlTransientError(code: string, message: string): boolean {
  return sdk.isScopedTransientError(
    { code, message },
    {
      basePatterns: [
        "database is locked",
        "database is busy",
        "sqlite_busy",
        "sqlite_locked",
        "disk i/o error",
        "database or disk is full",
        "out of memory",
        "no space left",
        "read-only",
        "readonly",
        "stream closed",
        "transport error",
        "connection",
        "timeout",
        "timed out",
        "unavailable",
        "cancelled",
        "canceled",
        "broken pipe",
        "reset by peer",
        "proxy",
        "replication",
        "cannot rollback",
        "no transaction is active",
        "cannot start a transaction within a transaction",
        "baton",
      ],
    }
  );
}

function checkUnexpectedSqlError(node: NodeInfo, opLabel: string, code: string, message: string): void {
  const lower = `${code} ${message}`.toLowerCase();
  if (lower.includes("malformed") || lower.includes("sqlite_corrupt")) {
    const isProxiedPrimaryError =
      node.role === "replica" &&
      (code === "PROXY_ERROR" || lower.includes("error executing a request on the primary"));
    const corruptOwner = isProxiedPrimaryError ? "primary" : node.name;
    sdk.always(
      "no_sqlite_corruption_error",
      false,
      {
        node: node.name,
        corruptNode: corruptOwner,
        proxied: isProxiedPrimaryError,
        op: opLabel,
        code,
        message: message.slice(0, 160),
      },
      { signature: `corrupt_${corruptOwner}` }
    );
    return;
  }
  sdk.always("no_sqlite_corruption_error", true);
  if (!isExpectedSqlTransientError(code, message)) {
    sdk.explore("unusual_sql_error", `${node.name}_${code}`);
  }
}

function pickWriteTarget(ctx: { drawChoice<T>(items: readonly T[]): T }): NodeInfo {
  const forwardToReplica =
    REPLICA_URLS.length > 0 &&
    (sdk.buggify("replica_write_forward", 0.35) || ctx.drawChoice([0, 1, 2]) === 0);
  if (forwardToReplica) {
    return ctx.drawChoice(ALL_NODES.slice(1));
  }
  return ALL_NODES[0]!;
}

function pickReadTarget(ctx: { drawChoice<T>(items: readonly T[]): T }): NodeInfo {
  return ctx.drawChoice(ALL_NODES);
}

// Track 1: Linearizable KV (put / get / cas / delete) -> Wing-and-Gong `history_linearizable`
async function runKvOp(
  ctx: {
    drawChoice<T>(items: readonly T[]): T;
    drawBool(p?: number): boolean;
  },
  clientTag: string
): Promise<void> {
  const key = ctx.drawChoice(KV_KEYS);
  const kind = ctx.drawChoice(["put", "get", "cas", "delete"] as const);
  const opId = String(model.nextKvOpId++);

  if (kind === "put") {
    const target = pickWriteTarget(ctx);
    const val = `v${model.nextKvVersion++}`;
    sdk.kvInvoke(clientTag, opId, "put", key, val);
    const res = await execOne(target, {
      sql: "INSERT INTO kv (k, val) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET val = excluded.val",
      args: [
        { type: "text", value: key },
        { type: "text", value: val },
      ],
      want_rows: false,
    });
    if (res.kind === "ok") {
      observeRepIdx(target, res.maxRepIdx, true);
      model.lastKnownKv.set(key, val);
      sdk.kvComplete(clientTag, opId, "ok");
      recordClusterProgress(true, target);
      if (target.role === "replica") {
        model.milestones.replicaForwarded = true;
        sdk.sometimes("replica_forwarded_write", true);
      }
    } else if (res.kind === "sql_error") {
      checkUnexpectedSqlError(target, "kv_put", res.code, res.message);
      // A SQL error returned from the server before commit is a definitive failure.
      sdk.kvComplete(clientTag, opId, "fail");
    } else {
      // Transport/HTTP failure: write may or may not have committed on primary.
      sdk.kvComplete(clientTag, opId, "info");
    }
    return;
  }

  if (kind === "get") {
    const target = pickReadTarget(ctx);
    const minRepIdx = model.primaryRepIdx;
    sdk.kvInvoke(clientTag, opId, "get", key);
    const stmt: HranaStmt = {
      sql: "SELECT val FROM kv WHERE k = ?",
      args: [{ type: "text", value: key }],
      want_rows: true,
    };
    if (target.role === "replica" && minRepIdx > 0n) {
      stmt.replication_index = minRepIdx.toString();
    }
    const res = await execOne(target, stmt);
    if (res.kind === "ok") {
      observeRepIdx(target, res.maxRepIdx);
      const row = res.results[0]?.rows?.[0];
      const val = row ? cellText(row[0]) : null;
      if (val !== null) {
        model.lastKnownKv.set(key, val);
        sdk.kvComplete(clientTag, opId, "ok", { found: true, value: val });
      } else {
        sdk.kvComplete(clientTag, opId, "not_found", { found: false });
      }
      recordClusterProgress(true, target);
      if (target.role === "replica") {
        sdk.sometimes("replica_served_fresh_read", true);
      }
    } else if (res.kind === "sql_error") {
      checkUnexpectedSqlError(target, "kv_get", res.code, res.message);
      sdk.kvComplete(clientTag, opId, "fail");
    } else {
      sdk.kvComplete(clientTag, opId, "fail");
    }
    return;
  }

  if (kind === "cas") {
    const target = pickWriteTarget(ctx);
    const known = model.lastKnownKv.get(key) ?? null;
    const expected = ctx.drawBool(0.65) ? known : ctx.drawBool(0.5) ? null : "stale_expected";
    const nextVal = `v${model.nextKvVersion++}`;
    sdk.kvInvoke(clientTag, opId, "cas", key, nextVal, expected);

    const stmt: HranaStmt =
      expected === null
        ? {
            sql: "INSERT OR IGNORE INTO kv (k, val) VALUES (?, ?)",
            args: [
              { type: "text", value: key },
              { type: "text", value: nextVal },
            ],
            want_rows: false,
          }
        : {
            sql: "UPDATE kv SET val = ? WHERE k = ? AND val = ?",
            args: [
              { type: "text", value: nextVal },
              { type: "text", value: key },
              { type: "text", value: expected },
            ],
            want_rows: false,
          };

    const res = await execOne(target, stmt);
    if (res.kind === "ok") {
      observeRepIdx(target, res.maxRepIdx, true);
      const affected = res.results[0]?.affected_row_count ?? 0;
      if (affected > 0) {
        model.lastKnownKv.set(key, nextVal);
        model.milestones.casOk = true;
        sdk.sometimes("kv_cas_succeeded", true);
        sdk.kvComplete(clientTag, opId, "ok", { swapped: true });
      } else {
        sdk.sometimes("kv_cas_rejected_stale", true);
        sdk.kvComplete(clientTag, opId, "false", { swapped: false });
      }
      recordClusterProgress(true, target);
      if (target.role === "replica") {
        model.milestones.replicaForwarded = true;
        sdk.sometimes("replica_forwarded_write", true);
      }
    } else if (res.kind === "sql_error") {
      checkUnexpectedSqlError(target, "kv_cas", res.code, res.message);
      sdk.kvComplete(clientTag, opId, "fail");
    } else {
      sdk.kvComplete(clientTag, opId, "info");
    }
    return;
  }

  // delete
  const target = pickWriteTarget(ctx);
  sdk.kvInvoke(clientTag, opId, "delete", key);
  const res = await execOne(target, {
    sql: "DELETE FROM kv WHERE k = ?",
    args: [{ type: "text", value: key }],
    want_rows: false,
  });
  if (res.kind === "ok") {
    observeRepIdx(target, res.maxRepIdx, true);
    const affected = res.results[0]?.affected_row_count ?? 0;
    model.lastKnownKv.delete(key);
    if (affected > 0) {
      sdk.kvComplete(clientTag, opId, "deleted", { existed: true });
    } else {
      sdk.kvComplete(clientTag, opId, "not_found", { existed: false });
    }
    recordClusterProgress(true, target);
  } else if (res.kind === "sql_error") {
    checkUnexpectedSqlError(target, "kv_delete", res.code, res.message);
    sdk.kvComplete(clientTag, opId, "fail");
  } else {
    sdk.kvComplete(clientTag, opId, "info");
  }
}

// Track 2: Elle List-Append Interactive SQL Transactions -> `history_isolation` (Serializable)
async function runElleTransaction(ctx: {
  drawChoice<T>(items: readonly T[]): T;
  drawInt(min: number, max: number): number;
  drawBool(p?: number): boolean;
}): Promise<void> {
  // Pre-draw all choices synchronously before any await so concurrent bursts keep Hegel's choice stream structured.
  const target = pickWriteTarget(ctx);
  const txId = `t${model.nextTxId++}`;
  const opCount = ctx.drawInt(2, 4);
  const plannedSteps: Array<{ key: string; isAppend: boolean }> = [];
  for (let step = 0; step < opCount; step++) {
    plannedSteps.push({
      key: ctx.drawChoice(ELLE_KEYS),
      isAppend: step === 0 ? ctx.drawBool(0.5) : ctx.drawBool(0.55),
    });
  }
  const useDeferred = sdk.buggify("deferred_tx_begin", 0.25);
  const plannedRollback = sdk.buggify("rollback_after_append", 0.2);
  const abandonBaton = !plannedRollback && sdk.buggify("abrupt_baton_abandon", 0.1);

  sdk.op("tx_begin", { tx: txId, node: target.name });

  const beginRes = await hranaPipeline(target, [
    {
      type: "execute",
      stmt: { sql: useDeferred ? "BEGIN" : "BEGIN IMMEDIATE", want_rows: false },
    },
  ]);

  if (beginRes.kind !== "ok" || !beginRes.baton) {
    if (beginRes.kind === "sql_error") {
      checkUnexpectedSqlError(target, "tx_begin", beginRes.code, beginRes.message);
    }
    sdk.op("tx_abort", { tx: txId });
    return;
  }

  let baton: string | null = beginRes.baton;
  let didWrite = false;
  let recordedOps = 0;

  for (const { key, isAppend } of plannedSteps) {

    if (isAppend) {
      const appendVal = model.nextAppendVal++;
      const appendRes = await hranaPipeline(
        target,
        [
          {
            type: "execute",
            stmt: {
              sql: "INSERT INTO elle_lists (k, vals) VALUES (?, ?) ON CONFLICT(k) DO UPDATE SET vals = CASE WHEN vals = '' THEN excluded.vals ELSE vals || ',' || excluded.vals END",
              args: [
                { type: "text", value: key },
                { type: "text", value: String(appendVal) },
              ],
              want_rows: false,
            },
          },
        ],
        baton
      );

      if (appendRes.kind === "ok") {
        baton = appendRes.baton;
        didWrite = true;
        recordedOps += 1;
        sdk.op("tx_op", { tx: txId, op: "append", key, value: appendVal });
      } else {
        if (appendRes.kind === "sql_error") {
          checkUnexpectedSqlError(target, "tx_append", appendRes.code, appendRes.message);
          await closeBatonQuietly(target, appendRes.baton ?? baton);
          sdk.op("tx_abort", { tx: txId });
        } else {
          await closeBatonQuietly(target, baton);
          sdk.op("tx_info", { tx: txId });
        }
        return;
      }
    } else {
      const stmt: HranaStmt = {
        sql: "SELECT vals FROM elle_lists WHERE k = ?",
        args: [{ type: "text", value: key }],
        want_rows: true,
      };
      if (target.role === "replica" && !didWrite && model.primaryRepIdx > 0n) {
        stmt.replication_index = model.primaryRepIdx.toString();
      }
      const readRes = await hranaPipeline(target, [{ type: "execute", stmt }], baton);

      if (readRes.kind === "ok") {
        baton = readRes.baton;
        const raw = cellText(readRes.results[0]?.rows?.[0]?.[0]);
        const values = raw
          ? raw
              .split(",")
              .filter(Boolean)
              .map((s) => Number(s))
              .filter((n) => Number.isFinite(n))
          : [];
        recordedOps += 1;
        sdk.op("tx_op", { tx: txId, op: "read_list", key, values });
      } else {
        if (readRes.kind === "sql_error") {
          checkUnexpectedSqlError(target, "tx_read", readRes.code, readRes.message);
          await closeBatonQuietly(target, readRes.baton ?? baton);
          sdk.op("tx_abort", { tx: txId });
        } else {
          await closeBatonQuietly(target, baton);
          sdk.op("tx_info", { tx: txId });
        }
        return;
      }
    }
  }

  if (abandonBaton) {
    // Deliberately drop the Hrana baton without COMMIT/CLOSE to test server cleanup & lock release.
    sdk.reachable("buggify_abandoned_baton");
    sdk.op("tx_info", { tx: txId });
    return;
  }

  if (plannedRollback) {
    const rbRes = await hranaPipeline(
      target,
      [
        { type: "execute", stmt: { sql: "ROLLBACK", want_rows: false } },
        { type: "close" },
      ],
      baton
    );
    if (rbRes.kind === "ok") {
      model.abortedTxCount += 1;
      sdk.sometimes("elle_tx_aborted_cleanly", true);
      sdk.op("tx_abort", { tx: txId });
    } else {
      sdk.op("tx_info", { tx: txId });
    }
    return;
  }

  const commitRes = await hranaPipeline(
    target,
    [
      { type: "execute", stmt: { sql: "COMMIT", want_rows: false } },
      { type: "close" },
    ],
    baton
  );

  if (commitRes.kind === "ok") {
    observeRepIdx(target, commitRes.maxRepIdx, true);
    model.committedTxCount += 1;
    model.milestones.txCommitted = true;
    sdk.sometimes("elle_tx_committed", true);
    sdk.maximize("max_committed_tx_count", model.committedTxCount);
    if (recordedOps > 0) {
      sdk.op("tx_commit", { tx: txId });
    } else {
      sdk.op("tx_abort", { tx: txId });
    }
    recordClusterProgress(true, target);
  } else if (commitRes.kind === "sql_error") {
    checkUnexpectedSqlError(target, "tx_commit", commitRes.code, commitRes.message);
    await closeBatonQuietly(target, commitRes.baton ?? baton);
    sdk.op("tx_abort", { tx: txId });
  } else {
    sdk.op("tx_info", { tx: txId });
  }
}

// Track 3: Append-only Ledger Durability & Monotonicity
async function runLedgerWrite(ctx: { drawChoice<T>(items: readonly T[]): T }): Promise<void> {
  const target = pickWriteTarget(ctx);
  const seq = model.nextLedgerSeq++;
  const payload = `seq_${seq}_node_${target.name}`;
  const res = await execOne(target, {
    sql: "INSERT INTO ledger (seq, writer, payload) VALUES (?, ?, ?)",
    args: [
      { type: "integer", value: String(seq) },
      { type: "text", value: target.name },
      { type: "text", value: payload },
    ],
    want_rows: false,
  });

  if (res.kind === "ok") {
    observeRepIdx(target, res.maxRepIdx, true);
    model.ackedLedgerSeqs.add(seq);
    sdk.maximize("max_acked_ledger_seqs", model.ackedLedgerSeqs.size);
    recordClusterProgress(true, target);
  } else if (res.kind === "sql_error") {
    checkUnexpectedSqlError(target, "ledger_insert", res.code, res.message);
  }
}

async function verifyPrimaryLedgerDurability(): Promise<void> {
  const primary = ALL_NODES[0]!;
  const res = await execOne(primary, {
    sql: "SELECT seq, payload FROM ledger ORDER BY seq ASC",
    want_rows: true,
  });
  if (res.kind !== "ok") {
    if (res.kind === "sql_error") {
      checkUnexpectedSqlError(primary, "ledger_verify", res.code, res.message);
    }
    return;
  }
  observeRepIdx(primary, res.maxRepIdx, true);
  const rows = res.results[0]?.rows ?? [];
  const present = new Set<number>();
  for (const row of rows) {
    const seq = cellInt(row[0]);
    if (seq !== null) present.add(seq);
  }

  // Monotonic row count check using rich guidance assertion alwaysGte!
  sdk.alwaysGte("primary_ledger_monotonic", present.size, model.maxObservedLedgerCount, {
    observed: present.size,
    previousMax: model.maxObservedLedgerCount,
  });
  if (present.size > model.maxObservedLedgerCount) {
    model.maxObservedLedgerCount = present.size;
  }

  const missing: number[] = [];
  for (const acked of model.ackedLedgerSeqs) {
    if (!present.has(acked)) {
      missing.push(acked);
    }
  }
  const fstate = await sdk.faultState();
  const hadBitrot = fstate.everInjected("primary", "disk_corrupt");
  if (!hadBitrot) {
    sdk.always(
      "acked_ledger_durable",
      missing.length === 0,
      missing.length > 0
        ? {
            missingCount: missing.length,
            sampleMissing: missing.slice(0, 8),
            ackedTotal: model.ackedLedgerSeqs.size,
            presentTotal: present.size,
          }
        : undefined
    );
  }
}

async function runIntegrityCheck(ctx: { drawChoice<T>(items: readonly T[]): T }): Promise<void> {
  const node = ctx.drawChoice(ALL_NODES);
  const res = await execOne(node, {
    sql: "PRAGMA quick_check",
    want_rows: true,
  });
  if (res.kind !== "ok") {
    if (res.kind === "sql_error") {
      checkUnexpectedSqlError(node, "quick_check", res.code, res.message);
    }
    return;
  }
  const fstate = await sdk.faultState();
  if (fstate.everInjected(node.name, "disk_corrupt")) {
    return;
  }
  const val = cellText(res.results[0]?.rows?.[0]?.[0]);
  sdk.always(
    "sqlite_quick_check_ok",
    val === "ok",
    val !== "ok" ? { node: node.name, result: val } : undefined,
    { signature: `quick_check_${node.name}` }
  );
}

async function checkClusterLivenessOrFault(): Promise<void> {
  const probeOnce = async () => {
    const [pOk, r1Ok, r2Ok, fstate] = await Promise.all([
      checkHealth(ALL_NODES[0]!, 400),
      ALL_NODES[1] ? checkHealth(ALL_NODES[1]!, 400) : Promise.resolve(false),
      ALL_NODES[2] ? checkHealth(ALL_NODES[2]!, 400) : Promise.resolve(false),
      sdk.faultState(),
    ]);
    const anyFaultActive =
      fstate.globalActive.length > 0 ||
      Object.values(fstate.active).some((kinds) => kinds.length > 0);
    return { pOk, r1Ok, r2Ok, anyFaultActive };
  };

  let res = await probeOnce();
  if (!res.pOk && !res.r1Ok && !res.r2Ok && !res.anyFaultActive) {
    await new Promise((r) => setTimeout(r, 500));
    res = await probeOnce();
  }
  sdk.alwaysSome("cluster_healthy_or_fault_active", {
    primary_ok: res.pOk,
    replica1_ok: res.r1Ok,
    replica2_ok: res.r2Ok,
    fault_active: res.anyFaultActive,
  });
}

async function readTableDigest(node: NodeInfo, minRepIdx?: bigint): Promise<{
  ledgerCount: number;
  ledgerMaxSeq: number;
  kvDump: string;
  elleDump: string;
  maxRepIdx: bigint | null;
} | null> {
  const repStr =
    node.role === "replica" && minRepIdx !== undefined && minRepIdx > 0n
      ? minRepIdx.toString()
      : undefined;
  const res = await hranaPipeline(
    node,
    [
      {
        type: "execute",
        stmt: {
          sql: "SELECT COUNT(*), COALESCE(MAX(seq), 0) FROM ledger",
          want_rows: true,
          replication_index: repStr,
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "SELECT k, val FROM kv ORDER BY k ASC",
          want_rows: true,
          replication_index: repStr,
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "SELECT k, vals FROM elle_lists ORDER BY k ASC",
          want_rows: true,
          replication_index: repStr,
        },
      },
      { type: "close" },
    ],
    null,
    2000
  );
  if (res.kind !== "ok" || res.results.length < 3) {
    return null;
  }
  observeRepIdx(node, res.maxRepIdx);
  const ledgerRow = res.results[0]!.rows?.[0];
  const ledgerCount = cellInt(ledgerRow?.[0]) ?? 0;
  const ledgerMaxSeq = cellInt(ledgerRow?.[1]) ?? 0;
  const kvDump = (res.results[1]!.rows ?? [])
    .map((r) => `${cellText(r[0])}=${cellText(r[1])}`)
    .join(";");
  const elleDump = (res.results[2]!.rows ?? [])
    .map((r) => `${cellText(r[0])}=[${cellText(r[1])}]`)
    .join(";");
  return { ledgerCount, ledgerMaxSeq, kvDump, elleDump, maxRepIdx: res.maxRepIdx };
}

async function verifyAfterHealConvergence(): Promise<void> {
  await sdk.afterHealInvariant(
    "replicas_converge_after_heal",
    async () => {
      const primary = ALL_NODES[0]!;
      const pDigest = await readTableDigest(primary);
      if (!pDigest) return false;

      // Also verify no acked ledger seq disappeared on primary after heal!
      await verifyPrimaryLedgerDurability();

      const targetRepIdx = pDigest.maxRepIdx ?? model.primaryRepIdx;
      let maxLag = 0;
      for (const replica of ALL_NODES.slice(1)) {
        const rDigest = await readTableDigest(replica, targetRepIdx);
        if (!rDigest) return false;
        const lag = Math.abs(pDigest.ledgerCount - rDigest.ledgerCount);
        if (lag > maxLag) maxLag = lag;
        if (
          rDigest.ledgerCount !== pDigest.ledgerCount ||
          rDigest.ledgerMaxSeq !== pDigest.ledgerMaxSeq ||
          rDigest.kvDump !== pDigest.kvDump ||
          rDigest.elleDump !== pDigest.elleDump
        ) {
          return false;
        }
      }

      sdk.alwaysLte("replica_lag_zero_after_heal", maxLag, 0, {
        maxLag,
        primaryLedgerCount: pDigest.ledgerCount,
      });
      return true;
    },
    {
      settleMs: 300,
      timeoutMs: 8000,
      pollIntervalMs: 150,
    }
  );
}

async function bootstrapCluster(): Promise<void> {
  const booted = await sdk.eventuallyWithin(
    "cluster_boot_healthy",
    20_000,
    async () => {
      const checks = await Promise.all(ALL_NODES.map((n) => checkHealth(n, 400)));
      return checks.every(Boolean);
    },
    { pollIntervalMs: 100 }
  );
  if (!booted) {
    throw new Error("libsql cluster did not become healthy during boot");
  }

  const primary = ALL_NODES[0]!;
  const ddl = await hranaPipeline(
    primary,
    [
      {
        type: "execute",
        stmt: {
          sql: "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, val TEXT NOT NULL)",
          want_rows: false,
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "CREATE TABLE IF NOT EXISTS elle_lists (k TEXT PRIMARY KEY, vals TEXT NOT NULL)",
          want_rows: false,
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "CREATE TABLE IF NOT EXISTS ledger (seq INTEGER PRIMARY KEY, writer TEXT NOT NULL, payload TEXT NOT NULL)",
          want_rows: false,
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "INSERT OR IGNORE INTO ledger (seq, writer, payload) VALUES (0, 'bootstrap', 'init')",
          want_rows: false,
        },
      },
      { type: "close" },
    ],
    null,
    5000
  );

  sdk.always("bootstrap_schema_created", ddl.kind === "ok", ddl.kind !== "ok" ? { ddl } : undefined);
  if (ddl.kind !== "ok") {
    throw new Error(`bootstrap DDL failed: ${JSON.stringify(ddl)}`);
  }
  observeRepIdx(primary, ddl.maxRepIdx, true);
  model.ackedLedgerSeqs.add(0);
  model.maxObservedLedgerCount = 1;

  // Wait for both replicas to sync the initial bootstrap row before setupComplete().
  await sdk.eventuallyWithin(
    "replicas_synced_before_setup",
    10_000,
    async () => {
      for (const replica of ALL_NODES.slice(1)) {
        const d = await readTableDigest(replica, model.primaryRepIdx);
        if (!d || d.ledgerCount < 1) return false;
      }
      return true;
    },
    { pollIntervalMs: 100 }
  );
}

async function main(): Promise<void> {
  // Prepare Hegel/Swarm engine before setupComplete so warmup is baked into the base snapshot.
  const prepared = await sdk.prepareWorkload({ defaultEngine: "libhegel" });
  await bootstrapCluster();

  sdk.setupComplete();

  const features = sdk.swarmFeatures(
    [
      "linearizable_kv",
      "elle_transactions",
      "ledger_durability",
      "concurrent_bursts",
      "integrity_checks",
    ] as const,
    { minActive: 2, allOnProbability: 0.3 }
  );

  interface EpisodeState {
    step: number;
  }

  await sdk.runWorkload<EpisodeState>({
    prepared,
    initialState: () => ({ step: 0 }),
    stepCount: 40,
    maxEpisodes: 100,
    rules: {
      kv_op: {
        when: () => features.linearizable_kv,
        weight: 4,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await runKvOp(ctx, "c1");
        },
      },
      kv_concurrent_pair: {
        when: () => features.linearizable_kv && features.concurrent_bursts,
        weight: 3,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          const burstSize = sdk.buggify("kv_triple_burst", 0.3) ? 3 : 2;
          const tasks: Promise<void>[] = [];
          for (let i = 0; i < burstSize; i++) {
            tasks.push(runKvOp(ctx, `c${i + 1}`));
          }
          await Promise.all(tasks);
        },
      },
      elle_tx: {
        when: () => features.elle_transactions,
        weight: 4,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await runElleTransaction(ctx);
        },
      },
      elle_concurrent_txs: {
        when: () => features.elle_transactions && features.concurrent_bursts,
        weight: 3,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          const n = sdk.buggify("concurrent_tx_storm", 0.35) ? 3 : 2;
          await Promise.all(Array.from({ length: n }, () => runElleTransaction(ctx)));
        },
      },
      ledger_write: {
        when: () => features.ledger_durability,
        weight: 3,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await runLedgerWrite(ctx);
        },
      },
      ledger_verify: {
        when: () => features.ledger_durability,
        weight: 2,
        apply: async (_ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await verifyPrimaryLedgerDurability();
        },
      },
      integrity_check: {
        when: () => features.integrity_checks,
        weight: 1,
        apply: async (ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await runIntegrityCheck(ctx);
        },
      },
      liveness_probe: {
        weight: 1,
        apply: async (_ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal += 1;
          await checkClusterLivenessOrFault();
        },
      },
      heal_and_converge: {
        when: () => model.stepsSinceHeal >= 25,
        weight: 2,
        apply: async (_ctx, state) => {
          state.step += 1;
          model.stepsSinceHeal = 0;
          await verifyAfterHealConvergence();
        },
      },
    },
    invariants: {
      durability_and_convergence: {
        alwaysCheck: false,
        check: async () => {
          await verifyPrimaryLedgerDurability();
        },
      },
    },
  });

  await verifyAfterHealConvergence();
  await sdk.flush();
}

main().catch((err) => {
  sdk.always("driver_no_uncaught_error", false, err instanceof Error ? err.message : String(err));
  console.error("[driver] fatal:", err);
  process.exit(1);
});

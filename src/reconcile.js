import { mergeRanges } from "./ranges.js";

/**
 * 审计对账纯函数。
 *
 * 输入：
 * - requests: 全量访问请求（审计基准，含 requestId/seq/时间等）
 * - targetLog: 当前目标 bucket 中可见的日志条目
 * - bufferEntries: 本地缓冲当前状态
 * - batches: 本地批次记录（含 lost 标记）
 * - events: 管道事件（restart / acl-change / upload-fail / prune / upload-ok）
 *
 * 输出：缺失访问、重复记录、恢复范围与覆盖率，并显式区分
 * “审计空档（日志缺失）”和“确实没有访问（请求序列本身不存在）”。
 */
export function computeAuditCoverage({
  requests = [],
  targetLog = [],
  bufferEntries = [],
  batches = [],
  events = [],
}) {
  const requestBySeq = new Map(requests.map((request) => [request.seq, request]));
  const bufferByRequestId = new Map(bufferEntries.map((entry) => [entry.requestId, entry]));

  const targetByRequestId = new Map();
  const duplicateRecords = [];
  const seen = new Set();

  for (const row of targetLog) {
    if (!targetByRequestId.has(row.requestId)) {
      targetByRequestId.set(row.requestId, row);
    }
    if (seen.has(row.requestId)) {
      duplicateRecords.push({
        requestId: row.requestId,
        seq: row.seq,
        batchId: row.batchId,
        reason: "duplicate-batch",
      });
    }
    seen.add(row.requestId);
  }

  const restarted = events.some((event) => event.type === "restart");
  const aclDeniedSeqs = new Set(
    events
      .filter((event) => event.type === "acl-change" && event.mode === "deny")
      .flatMap((event) => event.seqs || []),
  );
  const failedUploadSeqs = new Set(
    events
      .filter((event) => event.type === "upload-fail")
      .flatMap((event) => event.seqs || []),
  );
  const prunedSeqs = new Set(
    events.filter((event) => event.type === "prune").flatMap((event) => event.seqs || []),
  );

  const missing = [];
  for (const request of requests.sort((a, b) => a.seq - b.seq)) {
    if (targetByRequestId.has(request.requestId)) {
      continue;
    }

    const buffered = bufferByRequestId.get(request.requestId);
    const batch = batches.find((candidate) =>
      candidate.entries.some((entry) => entry.requestId === request.requestId),
    );

    let reason;
    if (aclDeniedSeqs.has(request.seq)) {
      reason = "acl-denied";
    } else if (prunedSeqs.has(request.seq)) {
      reason = "rotation-loss";
    } else if (restarted && (!buffered || (batch && batch.lost))) {
      reason = "restart-loss";
    } else if (failedUploadSeqs.has(request.seq)) {
      reason = "upload-failure";
    } else if (buffered) {
      reason = "in-flight";
    } else {
      reason = "unknown";
    }

    const durableLocalCopy = Boolean(buffered && buffered.durable);
    const retainedBatch = Boolean(batch && !batch.lost);
    const recoverable = durableLocalCopy || retainedBatch;

    missing.push({
      requestId: request.requestId,
      seq: request.seq,
      reason,
      recoverable,
      localState: buffered ? buffered.state : "absent",
      batchId: (buffered && buffered.batchId) || (batch && batch.batchId) || null,
    });
  }

  const recoveredSeqs = events
    .filter((event) => event.type === "upload-ok" && Array.isArray(event.recoveredSeqs))
    .flatMap((event) => event.recoveredSeqs);

  const missingGroups = new Map();
  for (const item of missing) {
    const key = `${item.reason}|${item.recoverable}`;
    if (!missingGroups.has(key)) {
      missingGroups.set(key, []);
    }
    missingGroups.get(key).push(item.seq);
  }

  const missingRanges = [...missingGroups.entries()].map(([key, seqs]) => {
    const [reason, recoverable] = key.split("|");
    return {
      reason,
      recoverable: recoverable === "true",
      ranges: mergeRanges(seqs),
    };
  });

  const recoverableRanges = mergeRanges(
    missing.filter((item) => item.recoverable).map((item) => item.seq),
  );
  const unrecoverableRanges = mergeRanges(
    missing.filter((item) => !item.recoverable).map((item) => item.seq),
  );

  const targetSeqs = [...targetByRequestId.values()].map((row) => row.seq);
  const coverage =
    requests.length === 0
      ? 1
      : targetByRequestId.size / requests.length;

  const uploadedSeqs = new Set(targetSeqs);
  const observedGaps = [];
  if (requests.length > 0 && uploadedSeqs.size > 0) {
    const minUploaded = Math.min(...uploadedSeqs);
    const maxUploaded = Math.max(...uploadedSeqs);
    const gapSeqs = [];
    for (let seq = minUploaded; seq <= maxUploaded; seq += 1) {
      if (!uploadedSeqs.has(seq)) {
        gapSeqs.push(seq);
      }
    }
    observedGaps.push(...mergeRanges(gapSeqs));
  }

  const noAccessRanges = noAccessGaps(requests.map((request) => request.seq));

  return {
    totalRequests: requests.length,
    visibleInTarget: targetByRequestId.size,
    missingCount: missing.length,
    duplicateCount: duplicateRecords.length,
    coverage: Number(coverage.toFixed(4)),
    missing,
    missingRanges,
    duplicateRecords,
    recoveredRanges: mergeRanges(recoveredSeqs),
    recoverableRanges,
    unrecoverableRanges,
    observedAuditGaps: observedGaps,
    noAccessRanges,
  };
}

/**
 * 请求序列自身的空档（没有任何访问请求），与日志丢失造成的审计空档区分开。
 */
function noAccessGaps(requestSeqs) {
  const set = new Set(requestSeqs);
  if (set.size === 0) {
    return [];
  }
  const min = Math.min(...set);
  const max = Math.max(...set);
  const gaps = [];
  for (let seq = min; seq <= max; seq += 1) {
    if (!set.has(seq)) {
      gaps.push(seq);
    }
  }
  return mergeRanges(gaps);
}

import { test } from "node:test";
import assert from "node:assert/strict";

import { computeAuditCoverage } from "../src/reconcile.js";

function request(seq, requestId = `req-${seq}`) {
  return { requestId, seq, action: "GET", key: `obj-${seq}`, durable: true, at: seq };
}

test("纯函数：区分审计空档与无访问空档", () => {
  const requests = [request(1), request(2), request(4), request(5)];
  const targetLog = [
    { ...request(1), batchId: "batch-1" },
    { ...request(4), batchId: "batch-1" },
  ];

  const report = computeAuditCoverage({
    requests,
    targetLog,
    bufferEntries: [
      { ...request(2), state: "buffered", batchId: null, durable: true },
      { ...request(5), state: "buffered", batchId: null, durable: true },
    ],
    batches: [],
    events: [],
  });

  assert.deepEqual(report.noAccessRanges, [{ from: 3, to: 3 }]);
  assert.deepEqual(report.observedAuditGaps, [{ from: 2, to: 3 }]);
  assert.deepEqual(report.missing.map((item) => item.seq), [2, 5]);
  assert.equal(report.coverage, 0.5);
});

test("纯函数：重复批次在目标日志中被识别", () => {
  const requests = [request(1), request(2)];
  const targetLog = [
    { ...request(1), batchId: "batch-1" },
    { ...request(1), batchId: "batch-1" },
    { ...request(2), batchId: "batch-1" },
  ];

  const report = computeAuditCoverage({ requests, targetLog, bufferEntries: [], batches: [], events: [] });

  assert.equal(report.visibleInTarget, 2);
  assert.equal(report.duplicateCount, 1);
  assert.equal(report.duplicateRecords[0].requestId, "req-1");
});

test("纯函数：不可恢复的重启丢失与可恢复的 ACL 失败分开分组", () => {
  const requests = [request(1), request(2), request(3)];
  const targetLog = [{ ...request(1), batchId: "batch-1" }];

  const report = computeAuditCoverage({
    requests,
    targetLog,
    bufferEntries: [{ ...request(2), state: "buffered", batchId: null, durable: true }],
    batches: [
      {
        batchId: "batch-1",
        lost: false,
        entries: [request(1), request(2), request(3)],
      },
    ],
    events: [
      { type: "restart", lostRequestIds: ["req-3"] },
      { type: "acl-change", mode: "deny", seqs: [2] },
    ],
  });

  const bySeq = new Map(report.missing.map((item) => [item.seq, item]));
  assert.equal(bySeq.get(2).reason, "acl-denied");
  assert.equal(bySeq.get(2).recoverable, true);
  assert.equal(bySeq.get(3).reason, "restart-loss");
  assert.equal(bySeq.get(3).recoverable, true);
  assert.deepEqual(report.unrecoverableRanges, []);
  assert.deepEqual(report.recoverableRanges, [{ from: 2, to: 3 }]);
});

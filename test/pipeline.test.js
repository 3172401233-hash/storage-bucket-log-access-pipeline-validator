import { test } from "node:test";
import assert from "node:assert/strict";

import { AuditPipeline } from "../src/pipeline.js";
import { AclDeniedError, UploadFailureError } from "../src/errors.js";

function record(pipeline, count, options = {}) {
  const entries = [];
  for (let index = 0; index < count; index += 1) {
    entries.push(
      pipeline.recordAccess({
        action: options.action || "GET",
        key: `object-${index}`,
        durable: options.durable ?? true,
      }),
    );
  }
  return entries;
}

test("全部上传成功时审计覆盖 100%，无缺失无重复", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 4);
  const batch = pipeline.flush();
  const receipt = await pipeline.uploadBatch(batch.batchId);

  assert.equal(receipt.status, "ok");
  const report = pipeline.audit();
  assert.equal(report.totalRequests, 4);
  assert.equal(report.coverage, 1);
  assert.equal(report.missingCount, 0);
  assert.equal(report.duplicateCount, 0);
  assert.deepEqual(report.observedAuditGaps, []);
});

test("重复批次：幂等重试不产生重复，强制重传被审计识别", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 2);
  const batch = pipeline.flush();
  await pipeline.uploadBatch(batch.batchId);

  const idempotent = await pipeline.uploadBatch(batch.batchId);
  assert.equal(pipeline.bucket.readTargetLog().length, 2);

  await pipeline.forceDuplicateReupload(batch.batchId);
  assert.equal(pipeline.bucket.readTargetLog().length, 4);

  const report = pipeline.audit();
  assert.equal(report.duplicateCount, 2);
  assert.deepEqual(report.duplicateRecords.map((item) => item.reason), [
    "duplicate-batch",
    "duplicate-batch",
  ]);
  assert.equal(idempotent.status, "ok");
});

test("部分上传后重试补齐，覆盖率恢复到 100% 并记录恢复范围", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 4);
  const batch = pipeline.flush();

  pipeline.bucket.injectFailure("partial");
  const partial = await pipeline.uploadBatch(batch.batchId);
  assert.equal(partial.status, "partial");
  assert.equal(partial.accepted.length, 2);
  assert.equal(partial.rejected.length, 2);

  let report = pipeline.audit();
  assert.equal(report.missingCount, 2);
  assert.deepEqual(report.missingRanges[0].ranges, [{ from: 3, to: 4 }]);

  await pipeline.retryBatch(batch.batchId);
  report = pipeline.audit();
  assert.equal(report.coverage, 1);
  assert.equal(report.missingCount, 0);
  assert.deepEqual(report.recoveredRanges, [{ from: 3, to: 4 }]);
});

test("整批上传失败后重试成功，空档先暴露后恢复", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 3);
  const batch = pipeline.flush();

  pipeline.bucket.injectFailure("fail");
  await assert.rejects(() => pipeline.uploadBatch(batch.batchId), UploadFailureError);

  let report = pipeline.audit();
  assert.equal(report.coverage, 0);
  assert.deepEqual(report.missing.map((item) => item.reason), [
    "upload-failure",
    "upload-failure",
    "upload-failure",
  ]);

  await pipeline.retryBatch(batch.batchId);
  report = pipeline.audit();
  assert.equal(report.coverage, 1);
  assert.deepEqual(report.recoveredRanges, [{ from: 1, to: 3 }]);
});

test("ACL 拒绝产生可恢复空档，权限恢复后补齐", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 3);
  const batch = pipeline.flush();

  pipeline.setAcl("deny");
  await assert.rejects(() => pipeline.uploadBatch(batch.batchId), AclDeniedError);

  let report = pipeline.audit();
  assert.deepEqual([...new Set(report.missing.map((item) => item.reason))], ["acl-denied"]);
  assert.equal(report.missing.every((item) => item.recoverable), true);
  assert.deepEqual(report.recoverableRanges, [{ from: 1, to: 3 }]);
  assert.deepEqual(report.unrecoverableRanges, []);

  pipeline.setAcl("allow");
  await pipeline.retryBatch(batch.batchId);
  report = pipeline.audit();
  assert.equal(report.coverage, 1);
  assert.deepEqual(report.recoveredRanges, [{ from: 1, to: 3 }]);
});

test("重启丢失 volatile 缓冲，durable 批次保留并可继续上传", async () => {
  const pipeline = new AuditPipeline();
  pipeline.recordAccess({ action: "GET", key: "durable-1", durable: true });
  pipeline.recordAccess({ action: "GET", key: "volatile-1", durable: false });
  pipeline.recordAccess({ action: "GET", key: "volatile-2", durable: false });
  const batch = pipeline.flush();

  const restart = pipeline.restart();
  assert.deepEqual(restart.lostRequestIds, ["req-2", "req-3"]);
  assert.deepEqual(restart.retainedBatches, []);

  const rebuilt = pipeline.flush();
  assert.equal(rebuilt.entries.length, 1);
  await pipeline.uploadBatch(rebuilt.batchId);

  const report = pipeline.audit();
  assert.equal(report.totalRequests, 3);
  assert.equal(report.visibleInTarget, 1);
  assert.deepEqual(report.missing.map((item) => item.seq), [2, 3]);
  assert.deepEqual(report.unrecoverableRanges, [{ from: 2, to: 3 }]);
  assert.equal(report.missing.every((item) => item.reason === "restart-loss"), true);
  assert.equal(batch.batchId, "batch-1");
});

test("日志轮换删除目标对象后，本地批次可重放恢复", async () => {
  const pipeline = new AuditPipeline();
  record(pipeline, 4);
  const batch = pipeline.flush();
  await pipeline.uploadBatch(batch.batchId);
  assert.equal(pipeline.audit().coverage, 1);

  const rotation = pipeline.rotateLog(batch.batchId);
  assert.equal(rotation.deleted, true);
  assert.equal(rotation.replayable.length, 4);

  let report = pipeline.audit();
  assert.equal(report.missingCount, 4);
  assert.deepEqual([...new Set(report.missing.map((item) => item.reason))], ["rotation-loss"]);
  assert.deepEqual(report.recoverableRanges, [{ from: 1, to: 4 }]);

  await pipeline.retryBatch(batch.batchId);
  report = pipeline.audit();
  assert.equal(report.coverage, 1);
  assert.deepEqual(report.recoveredRanges, [{ from: 1, to: 4 }]);
});

test("端到端：失败、重启、权限变更、轮换与重复上传同时发生", async () => {
  const pipeline = new AuditPipeline();

  const first = record(pipeline, 3);
  const batchA = pipeline.flush();
  pipeline.bucket.injectFailure("partial");
  await pipeline.uploadBatch(batchA.batchId);
  await pipeline.retryBatch(batchA.batchId);
  await pipeline.forceDuplicateReupload(batchA.batchId);

  pipeline.recordAccess({ action: "PUT", key: "volatile", durable: false });
  pipeline.flush();
  pipeline.restart();

  pipeline.recordAccess({ action: "DELETE", key: "durable", durable: true });
  pipeline.setAcl("deny");
  const batchC = pipeline.flush();
  await assert.rejects(() => pipeline.uploadBatch(batchC.batchId), AclDeniedError);
  pipeline.setAcl("allow");
  await pipeline.uploadBatch(batchC.batchId);

  pipeline.rotateLog(batchC.batchId);
  await pipeline.retryBatch(batchC.batchId);

  const report = pipeline.audit();
  assert.equal(report.totalRequests, 5);
  assert.equal(report.visibleInTarget, 4);
  assert.deepEqual(report.missing.map((item) => item.requestId), ["req-4"]);
  assert.equal(report.missing[0].reason, "restart-loss");
  assert.equal(report.missing[0].recoverable, false);
  assert.equal(report.duplicateCount, first.length);
  assert.equal(report.coverage, 0.8);
  assert.deepEqual(report.unrecoverableRanges, [{ from: 4, to: 4 }]);
});

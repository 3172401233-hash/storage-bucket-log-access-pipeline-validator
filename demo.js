import { AuditPipeline } from "./src/index.js";
import { describeRanges } from "./src/ranges.js";

const pipeline = new AuditPipeline("demo-audit-bucket");

for (let index = 0; index < 3; index += 1) {
  pipeline.recordAccess({ action: "GET", key: `object-${index}`, durable: true });
}
const batchA = pipeline.flush();
await pipeline.uploadBatch(batchA.batchId);

pipeline.recordAccess({ action: "PUT", key: "volatile-object", durable: false });
const batchB = pipeline.flush();
pipeline.restart();

pipeline.recordAccess({ action: "DELETE", key: "durable-object", durable: true });
const batchC = pipeline.flush();
pipeline.setAcl("deny");
try {
  await pipeline.uploadBatch(batchC.batchId);
} catch {
  // ACL 拒绝被审计系统记录为空档，下面恢复权限后重试
}
pipeline.setAcl("allow");
await pipeline.retryBatch(batchC.batchId);

pipeline.rotateLog(batchA.batchId);
await pipeline.retryBatch(batchA.batchId);

await pipeline.forceDuplicateReupload(batchC.batchId);

const report = pipeline.audit();

console.log("=== 模拟访问日志管道审计报告（所有对象操作均为内存模拟）===");
console.log(`访问请求总数: ${report.totalRequests}`);
console.log(`目标 bucket 可见请求: ${report.visibleInTarget}`);
console.log(`审计覆盖率: ${(report.coverage * 100).toFixed(2)}%`);
console.log(`缺失访问数: ${report.missingCount}`);
console.log(`重复记录数: ${report.duplicateCount}`);
console.log(`审计空档区间: ${describeRanges(report.observedAuditGaps).join(", ") || "无"}`);
console.log(`无访问区间（请求本身不存在）: ${describeRanges(report.noAccessRanges).join(", ") || "无"}`);
console.log(`可恢复区间: ${describeRanges(report.recoverableRanges).join(", ") || "无"}`);
console.log(`不可恢复区间: ${describeRanges(report.unrecoverableRanges).join(", ") || "无"}`);
console.log(`已恢复区间: ${describeRanges(report.recoveredRanges).join(", ") || "无"}`);
console.log("缺失明细:");
for (const item of report.missing) {
  console.log(
    `  - seq=${item.seq} ${item.requestId} reason=${item.reason} recoverable=${item.recoverable}`,
  );
}

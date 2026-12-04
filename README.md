# storage-bucket-log-access-pipeline-validator

验证对象存储访问日志管道的审计覆盖：访问请求先写入本地缓冲，再按批次上传到目标
bucket，审计系统依据目标 bucket 中的日志判断访问是否发生。本项目用纯内存模拟复现
“进程重启 / 权限变更 / 上传失败 / 日志轮换导致的审计空档”，并计算完整审计覆盖、
缺失访问、重复记录与恢复范围。

> 重要声明：**所有对象存储操作（bucket、对象写入、ACL、日志对象删除与轮换）全部是
> 进程内内存模拟，不访问任何真实云服务、不发起任何网络请求。**

## 运行环境

- Node.js `24.16.0`（`package.json` 中 `engines` 要求 `>=24.16.0`）
- 无第三方依赖，测试使用内置的 `node:test` 与 `node:assert`

## 快速开始

```bash
node --test      # 运行全部测试（11 个用例）
npm test         # 等价命令
node demo.js     # 运行端到端演示，打印审计报告
```

## 管道模型

1. `AuditPipeline.recordAccess()` 记录一次对象访问请求，日志条目先进入本地缓冲
   （`src/buffer.js`），每条带单调递增 `seq` 与 `requestId`。
2. `flush()` 把待处理缓冲条目组成批次，批次在本地登记。
3. `uploadBatch()` 调用内存模拟 bucket（`src/storage.js`）上传，返回上传回执
   （receipt），支持成功、部分上传、整批失败、超时（结果不确定）与 ACL 拒绝。
4. 审计对账由纯函数 `computeAuditCoverage()`（`src/reconcile.js`）完成，输入请求、
   本地缓冲、批次、事件与目标日志，输出覆盖率与各类区间。

### 关键场景处理

- **重复批次**：默认按 `batchId` 幂等，重复上传返回原回执不产生重复；
  `forceDuplicateReupload()` 模拟缺少幂等保护的至少一次重试，目标日志出现重复
  `requestId`，审计输出 `duplicateRecords`。
- **部分上传**：回执含 `accepted` / `rejected`，被拒收条目保留在本地并标记空档，
  `retryBatch()` 通过补齐对象完成恢复，恢复序号进入 `recoveredRanges`。
- **整批上传失败 / 超时**：抛出 `UploadFailureError` 并记录 `upload-fail` 事件，
  审计将缺失归类为 `upload-failure`，重试成功后归入恢复范围。
- **ACL 失败**：`setAcl("deny")` 后上传抛出 `AclDeniedError`，缺失归类为
  `acl-denied`；因为本地仍有持久化副本，标记为可恢复，权限恢复后可补齐。
- **进程重启**：`restart()` 模拟 volatile（非持久化）缓冲条目丢失；只含 volatile
  条目的批次标记 `lost`，durable 条目与批次保留并可重建上传。无法恢复的序号进入
  `unrecoverableRanges`，原因 `restart-loss`。
- **日志轮换**：`rotateLog()` 模拟目标日志对象被删除，审计看到真实空档
  （`rotation-loss`）；本地仍保留批次时条目变为可重放，重试后恢复。

## 审计输出说明

`audit()` 返回的报告包含：

- `coverage`：目标 bucket 可见的去重请求数 / 访问请求总数。
- `missing` / `missingRanges`：每个缺失访问的 `requestId`、`seq`、原因
  （`in-flight`、`upload-failure`、`acl-denied`、`restart-loss`、`rotation-loss`、
  `unknown`）、是否可恢复及本地状态，并按原因合并为序号区间。
- `duplicateRecords`：目标日志中重复出现的请求与所属批次。
- `recoverableRanges` / `unrecoverableRanges`：依据本地是否还有 durable 缓冲或未丢失
  批次判断。
- `recoveredRanges`：曾处于空档、随后通过重试/重放补齐的序号区间。
- `observedAuditGaps`：已上传序号上下界内部的空档（日志缺失）。
- `noAccessRanges`：请求序列自身不存在的序号区间，用于区分“审计空档”与
  “确实没有访问”，避免把空档误判为无访问。

## 目录结构

```
src/
  errors.js     AclDeniedError / UploadFailureError
  storage.js    SimulatedBucket：纯内存对象、ACL、故障注入、轮换
  buffer.js     LocalBuffer：durable/volatile 缓冲、批次与重启语义
  ranges.js     序号合并与区间格式化
  reconcile.js  computeAuditCoverage 审计对账纯函数
  pipeline.js   AuditPipeline 管道编排
  index.js      统一导出
test/
  reconcile.test.js  对账纯函数测试
  pipeline.test.js   管道集成测试（失败、重启、权限变更、轮换、重复）
demo.js         端到端演示
```

import { LocalBuffer } from "./buffer.js";
import { SimulatedBucket } from "./storage.js";
import { computeAuditCoverage } from "./reconcile.js";
import { AclDeniedError, UploadFailureError } from "./errors.js";

/**
 * 访问日志管道：recordAccess -> 本地缓冲 -> 批次 -> 模拟 bucket 上传 -> 审计对账。
 * 全程内存模拟，不发起任何真实对象存储请求。
 */
export class AuditPipeline {
  #buffer = new LocalBuffer();
  #bucket;
  #requests = [];
  #events = [];
  #seq = 0;
  #batchSeq = 0;
  #tick = 0;
  #gapSeqs = new Set();
  #recoveredSeqs = new Set();

  constructor(bucketName = "audit-logs") {
    this.#bucket = new SimulatedBucket(bucketName);
  }

  get bucket() {
    return this.#bucket;
  }

  #recordEvent(type, detail = {}) {
    this.#tick += 1;
    const event = { type, at: this.#tick, ...detail };
    this.#events.push(event);
    return event;
  }

  #markGap(seqs) {
    for (const seq of seqs) {
      this.#gapSeqs.add(seq);
    }
  }

  #newlyRecovered(seqs) {
    const recovered = seqs.filter((seq) => this.#gapSeqs.has(seq) && !this.#recoveredSeqs.has(seq));
    for (const seq of recovered) {
      this.#recoveredSeqs.add(seq);
    }
    return recovered;
  }

  /** 记录一次对象访问请求（get/put/delete 等），日志先进入本地缓冲。 */
  recordAccess({ requestId, action, key, durable = true } = {}) {
    this.#seq += 1;
    const entry = {
      requestId: requestId || `req-${this.#seq}`,
      seq: this.#seq,
      action,
      key,
      durable,
      at: this.#tick + 1,
    };
    this.#requests.push({ ...entry });
    this.#buffer.add(entry);
    return entry;
  }

  /** 把缓冲中待处理的条目组成批次；size 可限制本批大小。 */
  flush(size) {
    const pending = this.#buffer.pending();
    const picked = typeof size === "number" ? pending.slice(0, size) : pending;
    if (picked.length === 0) {
      return null;
    }
    this.#batchSeq += 1;
    const batch = {
      batchId: `batch-${this.#batchSeq}`,
      entries: picked.map((entry) => ({ ...entry })),
      createdAt: this.#tick + 1,
    };
    this.#buffer.registerBatch(batch);
    return batch;
  }

  #handleUploadError(error, batch, requestIds) {
    const seqs = batch.entries
      .filter((entry) => requestIds.includes(entry.requestId))
      .map((entry) => entry.seq);
    this.#markGap(seqs);
    if (error instanceof AclDeniedError) {
      this.#recordEvent("upload-fail", {
        batchId: batch.batchId,
        reason: "acl-denied",
        requestIds,
        seqs,
      });
    } else {
      this.#recordEvent("upload-fail", {
        batchId: batch.batchId,
        reason: error.cause || "upload-error",
        requestIds,
        seqs,
      });
    }
  }

  /** 上传一个批次，处理成功、部分上传、ACL 拒绝和整批失败。 */
  async uploadBatch(batchId, options = {}) {
    const batch = this.#buffer.getBatch(batchId);
    if (!batch || batch.lost) {
      throw new Error(`批次不存在或已在重启中丢失: ${batchId}`);
    }

    try {
      const receipt = await this.#bucket.putBatch(batch, options);
      this.#buffer.markUploaded(receipt.accepted);
      const acceptedSeqs = batch.entries
        .filter((entry) => receipt.accepted.includes(entry.requestId))
        .map((entry) => entry.seq);
      const rejectedSeqs = batch.entries
        .filter((entry) => receipt.rejected.includes(entry.requestId))
        .map((entry) => entry.seq);
      this.#markGap(rejectedSeqs);
      this.#recordEvent("upload-ok", {
        batchId,
        receiptId: receipt.receiptId,
        status: receipt.status,
        accepted: receipt.accepted,
        rejected: receipt.rejected,
        recoveredSeqs: this.#newlyRecovered(acceptedSeqs),
      });
      return receipt;
    } catch (error) {
      if (error instanceof AclDeniedError || error instanceof UploadFailureError) {
        this.#handleUploadError(error, batch, batch.entries.map((entry) => entry.requestId));
      }
      throw error;
    }
  }

  /**
   * 重试批次：对象仍在则补齐部分上传缺失的条目；
   * 对象已被轮换删除则整批重新上传。
   */
  async retryBatch(batchId) {
    const batch = this.#buffer.getBatch(batchId);
    if (!batch || batch.lost) {
      throw new Error(`批次不存在或已在重启中丢失: ${batchId}`);
    }

    const outstanding = batch.entries.filter((entry) => {
      const current = this.#buffer.get(entry.requestId);
      return current && current.state !== "uploaded";
    });
    if (outstanding.length === 0) {
      return null;
    }

    try {
      const receipt = this.#bucket.hasObject(batchId)
        ? await this.#bucket.appendEntries(batchId, outstanding)
        : await this.#bucket.putBatch({ ...batch, entries: outstanding });

      this.#buffer.markUploaded(receipt.accepted);
      const acceptedSeqs = outstanding
        .filter((entry) => receipt.accepted.includes(entry.requestId))
        .map((entry) => entry.seq);
      this.#recordEvent("upload-ok", {
        batchId,
        receiptId: receipt.receiptId,
        status: receipt.status,
        accepted: receipt.accepted,
        rejected: receipt.rejected || [],
        retry: true,
        recoveredSeqs: this.#newlyRecovered(acceptedSeqs),
      });
      return receipt;
    } catch (error) {
      if (error instanceof AclDeniedError || error instanceof UploadFailureError) {
        this.#handleUploadError(
          error,
          batch,
          outstanding.map((entry) => entry.requestId),
        );
      }
      throw error;
    }
  }

  /** 模拟进程重启：volatile 缓冲与只含 volatile 条目的批次丢失。 */
  restart() {
    const result = this.#buffer.restart();
    this.#markGap(result.lostRequestIds.map((requestId) => this.#seqOf(requestId)));
    this.#recordEvent("restart", result);
    return result;
  }

  /** 模拟权限变更；deny 时当前所有未上传条目都会被审计标记为 acl-denied。 */
  setAcl(mode) {
    this.#bucket.setAcl(mode);
    const pendingSeqs = this.#buffer
      .all()
      .filter((entry) => entry.state !== "uploaded")
      .map((entry) => entry.seq);
    if (mode === "deny") {
      this.#markGap(pendingSeqs);
    }
    this.#recordEvent("acl-change", {
      mode,
      requestIds: this.#buffer.all().map((entry) => entry.requestId),
      seqs: pendingSeqs,
    });
    return mode;
  }

  /** 模拟日志轮换：目标对象被删除，本地保留的批次可重放恢复。 */
  rotateLog(batchId) {
    const deleted = this.#bucket.rotateLogObject(batchId);
    const replayable = this.#buffer.markReplayable(batchId);
    this.#markGap(
      replayable.map((requestId) => this.#seqOf(requestId)),
    );
    this.#recordEvent("prune", {
      batchId,
      requestIds: replayable,
      seqs: replayable.map((requestId) => this.#seqOf(requestId)),
    });
    return { deleted, replayable };
  }

  /** 模拟至少一次语义下的无幂等重试，目标 bucket 出现重复条目。 */
  async forceDuplicateReupload(batchId) {
    const batch = this.#buffer.getBatch(batchId);
    if (!batch || batch.lost) {
      throw new Error(`批次不存在或已在重启中丢失: ${batchId}`);
    }
    const receipt = await this.#bucket.putBatch(batch, { allowDuplicate: true });
    this.#recordEvent("upload-ok", {
      batchId,
      receiptId: receipt.receiptId,
      forceDuplicate: true,
      accepted: receipt.accepted,
      rejected: receipt.rejected,
      recoveredSeqs: [],
    });
    return receipt;
  }

  #seqOf(requestId) {
    const request = this.#requests.find((candidate) => candidate.requestId === requestId);
    return request ? request.seq : null;
  }

  /** 执行审计对账，输出覆盖率、缺失、重复与恢复范围。 */
  audit() {
    return computeAuditCoverage({
      requests: this.#requests,
      targetLog: this.#bucket.readTargetLog(),
      bufferEntries: this.#buffer.all(),
      batches: this.#buffer.batches(),
      events: this.#events,
    });
  }

  /** 导出管道当前状态，便于检查或作为外部对账输入。 */
  snapshot() {
    return {
      requests: [...this.#requests],
      buffer: this.#buffer.all(),
      batches: this.#buffer.batches(),
      targetLog: this.#bucket.readTargetLog(),
      events: [...this.#events],
    };
  }
}

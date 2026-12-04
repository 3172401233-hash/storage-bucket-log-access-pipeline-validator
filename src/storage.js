import { AclDeniedError, UploadFailureError } from "./errors.js";

/**
 * 纯内存的对象存储模拟。
 * 所有“对象操作”（putObject、日志对象、删除、轮换）都只发生在进程内存中，
 * 不会访问任何真实的云厂商或网络。
 */
export class SimulatedBucket {
  #objects = new Map();
  #receiptSeq = 0;
  #acl = "allow";
  #nextFailure = null;

  constructor(name = "audit-logs") {
    this.name = name;
  }

  setAcl(mode) {
    if (!["allow", "deny"].includes(mode)) {
      throw new Error(`未知 ACL 模式: ${mode}`);
    }
    this.#acl = mode;
  }

  getAcl() {
    return this.#acl;
  }

  /**
   * 注入下一次上传的故障模式：
   * "fail" 整批失败、"partial" 部分条目被拒收、"timeout" 端到端不确定。
   */
  injectFailure(mode) {
    this.#nextFailure = mode;
  }

  clearFailure() {
    this.#nextFailure = null;
  }

  #newReceipt(batchId, status) {
    this.#receiptSeq += 1;
    return {
      receiptId: `rcpt-${this.#receiptSeq}`,
      batchId,
      status,
      timestamp: Date.now(),
    };
  }

  /**
   * 幂等上传：同一个 batchId 已成功上传过会返回原始回执，
   * 但为支持至少一次（at-least-once）重试模拟，可通过 allowDuplicate=true
   * 强制再次写入，目标日志因此出现重复 requestId。
   */
  async putBatch(batch, { allowDuplicate = false } = {}) {
    if (this.#acl === "deny") {
      throw new AclDeniedError(this.name);
    }

    const objectKey = `logs/${batch.batchId}.json`;
    if (this.#objects.has(objectKey) && !allowDuplicate) {
      const existing = this.#objects.get(objectKey);
      return {
        ...existing.receipt,
        accepted: existing.entries.map((entry) => entry.requestId),
        rejected: [],
      };
    }

    const failure = this.#nextFailure;
    this.#nextFailure = null;

    if (failure === "fail") {
      throw new UploadFailureError(this.name, "注入的整批上传故障");
    }

    if (failure === "timeout") {
      throw new UploadFailureError(this.name, "注入的端到端超时（结果不确定）");
    }

    let accepted = batch.entries.map((entry) => entry.requestId);
    let rejected = [];
    if (failure === "partial") {
      const pivot = Math.max(1, Math.ceil(batch.entries.length / 2));
      accepted = batch.entries.slice(0, pivot).map((entry) => entry.requestId);
      rejected = batch.entries.slice(pivot).map((entry) => entry.requestId);
    }

    const status = rejected.length > 0 ? "partial" : "ok";
    const receipt = this.#newReceipt(batch.batchId, status);
    const previous = this.#objects.get(objectKey);

    this.#objects.set(objectKey, {
      objectKey,
      batchId: batch.batchId,
      receiptId: receipt.receiptId,
      entries: [
        ...((previous && allowDuplicate && previous.entries) || []),
        ...batch.entries.filter((entry) => accepted.includes(entry.requestId)),
      ],
      receipt,
    });

    return { ...receipt, accepted, rejected };
  }

  /**
   * 把某个已存在对象中的条目补齐（部分上传后的重试）。
   */
  async appendEntries(batchId, entries) {
    if (this.#acl === "deny") {
      throw new AclDeniedError(this.name);
    }
    const objectKey = `logs/${batchId}.json`;
    const object = this.#objects.get(objectKey);
    if (!object) {
      throw new UploadFailureError(this.name, `对象不存在，无法补齐: ${batchId}`);
    }
    object.entries.push(...entries);
    object.receipt = this.#newReceipt(batchId, "ok");
    return { ...object.receipt, accepted: entries.map((entry) => entry.requestId), rejected: [] };
  }

  /** 模拟日志轮换：删除指定批次对应的日志对象，审计将看到真实空档。 */
  rotateLogObject(batchId) {
    return this.#objects.delete(`logs/${batchId}.json`);
  }

  /** 模拟外部运维直接删除日志对象（与轮换分开建模，便于测试断言）。 */
  deleteObject(batchId) {
    return this.#objects.delete(`logs/${batchId}.json`);
  }

  hasObject(batchId) {
    return this.#objects.has(`logs/${batchId}.json`);
  }

  /** 读取目标 bucket 当前可被审计系统看到的全部日志条目。 */
  readTargetLog() {
    const rows = [];
    for (const object of this.#objects.values()) {
      rows.push(...object.entries.map((entry) => ({ ...entry, batchId: object.batchId })));
    }
    return rows;
  }

  objectCount() {
    return this.#objects.size;
  }
}

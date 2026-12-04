/**
 * 本地缓冲：区分持久化（durable）与易失（volatile）条目。
 * 进程重启时 volatile 条目连同只包含 volatile 条目的批次一起丢失；
 * durable 条目及其批次可以重建并继续上传。
 */
export class LocalBuffer {
  #entries = new Map();
  #batches = new Map();

  add(entry) {
    this.#entries.set(entry.requestId, { ...entry, state: "buffered", batchId: null });
  }

  get(requestId) {
    return this.#entries.get(requestId);
  }

  all() {
    return [...this.#entries.values()].sort((a, b) => a.seq - b.seq);
  }

  pending() {
    return this.all().filter((entry) => entry.state === "buffered");
  }

  registerBatch(batch) {
    this.#batches.set(batch.batchId, { ...batch, lost: false });
    for (const entry of batch.entries) {
      const current = this.#entries.get(entry.requestId);
      if (current) {
        current.state = "batched";
        current.batchId = batch.batchId;
      }
    }
  }

  getBatch(batchId) {
    return this.#batches.get(batchId);
  }

  batches() {
    return [...this.#batches.values()];
  }

  assignBatch(requestIds, batchId) {
    for (const requestId of requestIds) {
      const entry = this.#entries.get(requestId);
      if (entry) {
        entry.state = "batched";
        entry.batchId = batchId;
      }
    }
  }

  markUploaded(requestIds) {
    for (const requestId of requestIds) {
      const entry = this.#entries.get(requestId);
      if (entry) {
        entry.state = "uploaded";
      }
    }
  }

  /**
   * 模拟进程重启：
   * - volatile 条目直接丢失；
   * - 只由 volatile 条目构成的批次丢失，durable 批次保留；
   * - 混合批次里幸存的 durable 条目退回 buffered，等待重建批次。
   */
  restart() {
    const lostRequestIds = [];
    const retainedBatches = [];

    for (const [requestId, entry] of this.#entries) {
      if (!entry.durable) {
        lostRequestIds.push(requestId);
        this.#entries.delete(requestId);
      }
    }

    for (const [batchId, batch] of this.#batches) {
      const survivors = batch.entries.filter((entry) => this.#entries.has(entry.requestId));
      if (survivors.length === 0) {
        batch.lost = true;
      } else if (survivors.length === batch.entries.length) {
        retainedBatches.push(batchId);
      } else {
        batch.lost = true;
        for (const entry of survivors) {
          const current = this.#entries.get(entry.requestId);
          current.state = "buffered";
          current.batchId = null;
        }
      }
    }

    return { lostRequestIds, retainedBatches };
  }

  /**
   * 日志轮换/对象删除后，本地仍保留的批次与条目重新变为可重放。
   */
  markReplayable(batchId) {
    const batch = this.#batches.get(batchId);
    if (!batch) {
      return [];
    }
    const replayable = [];
    for (const entry of batch.entries) {
      const current = this.#entries.get(entry.requestId);
      if (current) {
        current.state = "buffered";
        current.batchId = null;
        replayable.push(entry.requestId);
      }
    }
    return replayable;
  }
}

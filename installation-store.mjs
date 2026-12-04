/** 設置単位の単一書き手モック。容量・期限と取引の巻き戻しを再現する。 */
export class StorageCapacityError extends Error {
  constructor(reason) {
    super(reason + 'に達したため、新しい保存を停止しました。既存の保存内容は保持しています。');
    this.code = 'storage_capacity';
  }
}
export const DEFAULT_STORAGE_LIMITS = Object.freeze({ maxRecords: 100000, maxBytes: 128 * 1024 * 1024 });
const sizeOf = (key, entry) => entry ? new TextEncoder().encode(key + entry.value).byteLength : 0;
function lowerBound(items, value, compare = (a, b) => a < b ? -1 : a > b ? 1 : 0) {
  let low = 0, high = items.length;
  while (low < high) { const mid = (low + high) >>> 1; if (compare(items[mid], value) < 0) low = mid + 1; else high = mid; }
  return low;
}
const expiryCompare = (a, b) => a.at - b.at || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0);
export class InstallationStore {
  constructor(snapshot, limits = {}) {
    this.map = new Map();
    this.expirations = [];
    this.indexedExpiry = new Map();
    this.bytes = 0;
    this.limits = { ...DEFAULT_STORAGE_LIMITS, ...limits };
    for (const value of Object.values(this.limits)) if (!Number.isSafeInteger(value) || value < 1) throw new Error('保存上限は正の安全な整数で指定してください。');
    this.queue = Promise.resolve();
    for (const [key, entry] of snapshot || []) this.replace(key, entry);
    this.collectExpiredNow();
  }
  // 内部操作。索引は本文を持たず、削除対象のキーだけを持つ。
  replace(key, entry) {
    const old = this.map.get(key);
    this.bytes += sizeOf(key, entry) - sizeOf(key, old);
    const oldExpiry = this.indexedExpiry.get(key);
    if (oldExpiry) this.expirations.splice(lowerBound(this.expirations, oldExpiry, expiryCompare), 1);
    this.indexedExpiry.delete(key);
    if (entry?.expiresAt) {
      const expiry = { key, at: entry.expiresAt };
      this.expirations.splice(lowerBound(this.expirations, expiry, expiryCompare), 0, expiry);
      this.indexedExpiry.set(key, expiry);
    }
    if (entry) this.map.set(key, entry); else this.map.delete(key);
  }
  collectExpiredNow() {
    let count = 0;
    while (this.expirations.length && this.expirations[0].at <= Date.now()) {
      this.replace(this.expirations[0].key, undefined); count++;
    }
    return count;
  }
  async transaction(run) {
    if (this.inTransaction) return run(this);
    const task = this.queue.then(async () => {
      // 定期相当の回収。取引開始前に期限索引だけを辿り、実データと索引を消す。
      this.collectExpiredNow();
      const tx = Object.create(this);
      tx.inTransaction = true;
      tx.journal = new Map();
      try {
        const result = await run(tx);
        if (tx.capacityError) throw tx.capacityError; // 個別保存のcatchでも上限超過は隠さない。
        this.bytes = tx.bytes;
        return result;
      } catch (error) {
        for (const [key, entry] of tx.journal) tx.replace(key, entry);
        throw error;
      }
    });
    this.queue = task.catch(() => {});
    return task;
  }
  remember(key) { if (!this.journal.has(key)) this.journal.set(key, this.map.get(key)); }
  failCapacity(reason) { this.capacityError = new StorageCapacityError(reason); throw this.capacityError; }
  async get(key) {
    if (!this.inTransaction) return this.transaction(tx => tx.get(key));
    const entry = this.map.get(key);
    if (entry?.expiresAt && entry.expiresAt <= Date.now()) { await this.delete(key); return null; }
    return entry ? entry.value : null;
  }
  async put(key, value, options) {
    if (!this.inTransaction) return this.transaction(tx => tx.put(key, value, options));
    const ttl = options?.expirationTtl || null;
    const entry = { value: String(value), ttl, expiresAt: ttl ? Date.now() + ttl * 1000 : null };
    if (!this.map.has(key) && this.map.size >= this.limits.maxRecords) this.failCapacity('保存件数の上限（' + this.limits.maxRecords + '件）');
    if (this.bytes + sizeOf(key, entry) - sizeOf(key, this.map.get(key)) > this.limits.maxBytes) this.failCapacity('保存容量の上限（' + this.limits.maxBytes + 'バイト）');
    this.remember(key); this.replace(key, entry);
  }
  async delete(key) {
    if (!this.inTransaction) return this.transaction(tx => tx.delete(key));
    this.remember(key); this.replace(key, undefined);
  }
  async collectExpired() {
    if (!this.inTransaction) return this.transaction(() => undefined);
    throw new Error('回収は取引の外から実行してください。');
  }
  async keys(prefix) {
    if (!this.inTransaction) return this.transaction(tx => tx.keys(prefix));
    const keys = [];
    for (const key of this.map.keys()) if (key.startsWith(prefix) && await this.get(key) !== null) keys.push(key);
    return keys;
  }
  ttl(key) { return this.map.get(key)?.ttl ?? null; }
  async snapshot() { return this.transaction(tx => [...tx.map].sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0)); }
}

/** 障害注入ラッパーにも同じ取引を適用する。 */
export function faultTransaction(run) {
  return this.base.transaction(async tx => {
    const view = Object.assign(Object.create(Object.getPrototypeOf(this)), this, { base: tx });
    return run(view);
  });
}

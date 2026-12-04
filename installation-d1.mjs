/** D1上で設置単位のストア契約を実装する。取引コールバックには外部副作用を置かない。 */
import { DEFAULT_STORAGE_LIMITS, StorageCapacityError } from './installation-store.mjs';

const READ_REVISION = 'SELECT revision FROM kit_revision WHERE id = 1';
const SELECT_ENTRY = 'SELECT value, ttl, expires_at AS expiresAt, byte_size AS bytes FROM kit_store WHERE key = ?';
const UPSERT = `INSERT INTO kit_store(key, value, ttl, expires_at, byte_size) VALUES (?, ?, ?, ?, ?)
  ON CONFLICT(key) DO UPDATE SET value=excluded.value, ttl=excluded.ttl,
  expires_at=excluded.expires_at, byte_size=excluded.byte_size`;
const DELETE = 'DELETE FROM kit_store WHERE key = ?';
const MAX_ATTEMPTS = 5;
const encoder = new TextEncoder();

export function createD1Store(db, options = {}) {
  const limits = { ...DEFAULT_STORAGE_LIMITS, ...options };
  for (const value of Object.values(limits)) {
    if (!Number.isSafeInteger(value) || value < 1) throw new Error('保存上限は正の安全な整数で指定してください。');
  }
  const stmt = (sql, ...params) => params.length ? db.prepare(sql).bind(...params) : db.prepare(sql);
  let initialization;
  const initialize = () => initialization ??= db.batch([
    stmt('CREATE TABLE IF NOT EXISTS kit_store (key TEXT PRIMARY KEY, value TEXT NOT NULL, ttl REAL, expires_at REAL, byte_size INTEGER NOT NULL)'),
    stmt('CREATE INDEX IF NOT EXISTS kit_expiry ON kit_store(expires_at) WHERE expires_at IS NOT NULL'),
    stmt('CREATE TABLE IF NOT EXISTS kit_revision (id INTEGER PRIMARY KEY CHECK (id = 1), revision INTEGER NOT NULL)'),
    stmt('INSERT OR IGNORE INTO kit_revision(id, revision) VALUES (1, 0)'),
  ]).catch(error => { initialization = undefined; throw error; });
  const revision = () => stmt(READ_REVISION).first('revision');

  async function collectExpired() {
    const now = Date.now();
    if (await stmt('SELECT 1 FROM kit_store WHERE expires_at <= ? LIMIT 1', now).first()) {
      await db.batch([
        stmt('DELETE FROM kit_store WHERE expires_at <= ?', now),
        stmt('UPDATE kit_revision SET revision = revision + 1 WHERE id = 1 AND changes() > 0'),
      ]);
    }
  }

  async function transaction(run) {
    await initialize();
    await collectExpired();
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      const baseRevision = await revision();
      const reads = new Map();
      const writes = new Map();
      let capacityError;
      let totals;
      let mutation = Promise.resolve();
      const change = fn => {
        const task = mutation.then(fn);
        mutation = task.catch(() => {});
        return task;
      };
      const load = async keys => {
        const missing = [...new Set(keys.filter(key => !reads.has(key)))];
        if (!missing.length) return;
        const results = await db.batch(missing.map(key => stmt(SELECT_ENTRY, key)));
        missing.forEach((key, i) => reads.set(key, results[i].results[0] ?? null));
      };
      const entry = async key => {
        if (writes.has(key)) return writes.get(key);
        await load([key]);
        return reads.get(key);
      };
      const live = async key => {
        const item = await entry(key);
        if (item?.expiresAt != null && item.expiresAt <= Date.now()) {
          await tx.delete(key);
          return null;
        }
        return item;
      };
      const tally = async () => totals ??= await stmt(
        'SELECT COUNT(*) AS records, COALESCE(SUM(byte_size), 0) AS bytes FROM kit_store'
      ).first();
      const failCapacity = reason => {
        capacityError = new StorageCapacityError(reason);
        throw capacityError;
      };
      const tx = {
        transaction: fn => fn(tx),
        async get(key) { return (await live(key))?.value ?? null; },
        async readValues(keys) {
          await load(keys.filter(key => !writes.has(key)));
          const values = [];
          for (const key of keys) values.push(await tx.get(key));
          return values;
        },
        put: (key, value, opts) => change(async () => {
          const old = await entry(key), count = await tally();
          const ttl = opts?.expirationTtl || null;
          const next = { value: String(value), ttl, expiresAt: ttl ? Date.now() + ttl * 1000 : null };
          next.bytes = encoder.encode(key + next.value).byteLength;
          const bytes = count.bytes + next.bytes - (old?.bytes ?? 0);
          if (!old && count.records >= limits.maxRecords) failCapacity('保存件数の上限（' + limits.maxRecords + '件）');
          if (bytes > limits.maxBytes) failCapacity('保存容量の上限（' + limits.maxBytes + 'バイト）');
          count.records += Number(!old);
          count.bytes = bytes;
          writes.set(key, next);
        }),
        delete: key => change(async () => {
          const old = await entry(key);
          if (!old) return;
          const count = await tally();
          count.records--;
          count.bytes -= old.bytes;
          writes.set(key, null);
        }),
        async keys(prefix) {
          const rows = await stmt('SELECT key FROM kit_store WHERE substr(key, 1, length(?)) = ? AND (expires_at IS NULL OR expires_at > ?) ORDER BY rowid', prefix, prefix, Date.now()).all();
          const keys = new Set(rows.results.map(row => row.key));
          for (const [key, item] of writes) {
            if (!key.startsWith(prefix)) continue;
            if (item && (item.expiresAt == null || item.expiresAt > Date.now())) keys.add(key);
            else keys.delete(key);
          }
          return [...keys];
        },
        async ttl(key) { return (await live(key))?.ttl ?? null; },
        async snapshot() {
          const snapshot = [];
          const keys = (await tx.keys('')).sort();
          for (let offset = 0; offset < keys.length; offset += 16) {
            const group = keys.slice(offset, offset + 16);
            await load(group.filter(key => !writes.has(key)));
            for (const key of group) {
              const item = await live(key);
              if (item) {
                const { value, ttl, expiresAt } = item;
                snapshot.push([key, { value, ttl, expiresAt }]);
              }
            }
          }
          return snapshot;
        },
        async collectExpired() { throw new Error('回収は取引の外から実行してください。'); },
      };
      let result;
      try {
        result = await run(tx);
        if (capacityError) throw capacityError;
      } catch (error) {
        if (await revision() !== baseRevision) continue;
        throw error;
      }
      if (!writes.size) {
        if (await revision() === baseRevision) return result;
        continue;
      }
      // 競合時は NOT NULL 制約でバッチ全体を失敗させる。書込み途中の失敗もD1が巻き戻す。
      const statements = [stmt('UPDATE kit_revision SET revision = CASE WHEN revision = ? THEN revision + 1 ELSE NULL END WHERE id = 1', baseRevision)];
      for (const [key, item] of writes) {
        statements.push(item ? stmt(UPSERT, key, item.value, item.ttl, item.expiresAt, item.bytes) : stmt(DELETE, key));
      }
      try {
        await db.batch(statements);
        return result;
      } catch (error) {
        if (!String(error?.message).includes('NOT NULL constraint failed: kit_revision.revision')) throw error;
      }
    }
    throw new Error('保存先が混み合っています。再度お試しください。');
  }

  return {
    transaction,
    async get(key) {
      await initialize();
      const item = await stmt(SELECT_ENTRY, key).first();
      return item && (item.expiresAt == null || item.expiresAt > Date.now()) ? item.value : null;
    },
    put: (...args) => transaction(tx => tx.put(...args)),
    delete: key => transaction(tx => tx.delete(key)),
    keys: prefix => transaction(tx => tx.keys(prefix)),
    ttl: key => transaction(tx => tx.ttl(key)),
    snapshot: () => transaction(tx => tx.snapshot()),
    collectExpired: () => transaction(() => undefined),
  };
}

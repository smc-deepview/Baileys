export type SimpleTTLLRUCacheOptions = {
	/** Maximum number of entries retained in the cache. */
	max: number
	/** Default fixed TTL in milliseconds from `set()`. If omitted or <= 0, entries do not expire. */
	ttlMs?: number
}

interface CacheEntry<V> {
	value: V
	expiresAt: number
}

/**
 * Zero-dependency, timer-free bounded TTL + LRU cache backed by a native JS `Map`.
 *
 * - Never allocates background `setInterval` / `setTimeout` timers.
 * - Never throws `ECACHEFULL` — evicts the least-recently-used entry when full.
 * - Uses a fixed TTL from `set()` (`updateAgeOnGet` is strictly `false`): `get()`
 *   promotes LRU recency without extending `expiresAt`.
 * - Compatible with `CacheStore` and synchronous `node-cache` callers.
 */
export class SimpleTTLLRUCache<V = unknown> {
	private readonly map = new Map<string, CacheEntry<V>>()
	private readonly max: number
	private readonly ttlMs: number
	private lastFullSweepAt: number

	constructor(options: SimpleTTLLRUCacheOptions) {
		this.max = options.max
		this.ttlMs = options.ttlMs !== undefined && options.ttlMs > 0 ? options.ttlMs : 0
		this.lastFullSweepAt = Date.now()
	}

	get<T = V>(key: string): T | undefined {
		const entry = this.map.get(key)
		if (!entry) {
			return undefined
		}

		if (Date.now() >= entry.expiresAt) {
			this.map.delete(key)
			return undefined
		}

		// Promote LRU recency without mutating expiresAt (fixed TTL, updateAgeOnGet = false)
		this.map.delete(key)
		this.map.set(key, entry)
		return entry.value as unknown as T
	}

	has(key: string): boolean {
		const entry = this.map.get(key)
		if (!entry) {
			return false
		}

		if (Date.now() >= entry.expiresAt) {
			this.map.delete(key)
			return false
		}

		return true
	}

	set<T = V>(key: string, value: T, ttlMs?: number): void {
		if (this.max <= 0) {
			return
		}

		const now = Date.now()
		const effectiveTtlMs = ttlMs !== undefined ? ttlMs : this.ttlMs
		const expiresAt = effectiveTtlMs > 0 ? now + effectiveTtlMs : Infinity

		// Delete existing key first so overwrites never trigger eviction
		if (this.map.has(key)) {
			this.map.delete(key)
		}

		// Sweep expired entries from Map head
		for (const [headKey, headEntry] of this.map) {
			if (headEntry.expiresAt <= now) {
				this.map.delete(headKey)
			} else {
				break
			}
		}

		// Amortized full sweep to reclaim expired entries promoted behind newer keys
		if (this.ttlMs > 0 && now - this.lastFullSweepAt >= this.ttlMs) {
			for (const [k, entry] of this.map) {
				if (entry.expiresAt <= now) {
					this.map.delete(k)
				}
			}

			this.lastFullSweepAt = now
		}

		while (this.map.size >= this.max) {
			const oldest = this.map.keys().next().value
			if (oldest === undefined) {
				break
			}

			this.map.delete(oldest)
		}

		this.map.set(key, { value: value as unknown as V, expiresAt })
	}

	del(key: string): void {
		this.map.delete(key)
	}

	delete(key: string): boolean {
		return this.map.delete(key)
	}

	keys(): string[] {
		const now = Date.now()
		const live: string[] = []
		for (const [k, entry] of this.map) {
			if (now >= entry.expiresAt) {
				this.map.delete(k)
			} else {
				live.push(k)
			}
		}

		return live
	}

	get size(): number {
		return this.map.size
	}

	flushAll(): void {
		this.map.clear()
	}

	clear(): void {
		this.map.clear()
	}

	close(): void {
		this.map.clear()
	}
}

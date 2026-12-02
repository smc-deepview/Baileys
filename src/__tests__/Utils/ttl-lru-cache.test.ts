import { jest } from '@jest/globals'
import { SimpleTTLLRUCache } from '../../Utils/ttl-lru-cache'

describe('SimpleTTLLRUCache', () => {
	afterEach(() => {
		jest.restoreAllMocks()
	})

	it('evicts least-recently-used entries at max and never throws under 20,000 inserts', () => {
		const cache = new SimpleTTLLRUCache<number>({ max: 500, ttlMs: 60_000 })

		expect(() => {
			for (let i = 0; i < 20_000; i++) {
				cache.set(`k-${i}`, i)
			}
		}).not.toThrow()

		expect(cache.size).toBe(500)
		expect(cache.get('k-0')).toBeUndefined()
		expect(cache.get('k-19499')).toBeUndefined()
		expect(cache.get('k-19500')).toBe(19_500)
		expect(cache.get('k-19999')).toBe(19_999)
	})

	it('overwriting an existing key at size === max never evicts other keys or throws', () => {
		const cache = new SimpleTTLLRUCache<string>({ max: 3, ttlMs: 60_000 })
		cache.set('a', '1')
		cache.set('b', '2')
		cache.set('c', '3')
		expect(cache.size).toBe(3)

		// Overwrite 'a' while full — 'b' and 'c' must remain intact
		cache.set('a', '1-updated')
		expect(cache.size).toBe(3)
		expect(cache.get('a')).toBe('1-updated')
		expect(cache.get('b')).toBe('2')
		expect(cache.get('c')).toBe('3')
	})

	it('promotes LRU recency on get() WITHOUT sliding fixed TTL (updateAgeOnGet = false)', () => {
		let now = 1_000_000
		jest.spyOn(Date, 'now').mockImplementation(() => now)

		const cache = new SimpleTTLLRUCache<string>({ max: 2, ttlMs: 1_000 })
		cache.set('a', 'alpha') // expiresAt = 1_001_000
		now += 400
		cache.set('b', 'beta') // expiresAt = 1_001_400

		// Access 'a' at t=+800ms: promotes 'a' ahead of 'b' for LRU eviction,
		// but must NOT extend 'a's expiresAt beyond 1_001_000.
		now += 400 // t = 1_000_800
		expect(cache.get('a')).toBe('alpha')

		// Inserting 'c' evicts LRU ('b'), keeping promoted 'a'
		cache.set('c', 'gamma') // expiresAt = 1_001_800
		expect(cache.get('b')).toBeUndefined()
		expect(cache.get('a')).toBe('alpha')

		// Advance past 'a's original fixed deadline (t = 1_001_000) — must expire despite recent get()
		now += 200 // t = 1_001_000
		expect(cache.get('a')).toBeUndefined()
		expect(cache.get('c')).toBe('gamma')
	})

	it('has() checks expiration, deletes stale entries, and does not slide TTL', () => {
		let now = 2_000_000
		jest.spyOn(Date, 'now').mockImplementation(() => now)

		const cache = new SimpleTTLLRUCache<boolean>({ max: 10, ttlMs: 500 })
		cache.set('x', true)

		now += 400
		expect(cache.has('x')).toBe(true)

		// Advance another 100ms -> exactly at original expiresAt (500ms after set)
		now += 100
		expect(cache.has('x')).toBe(false)
		expect(cache.size).toBe(0)
	})

	it('reclaims expired entries via head sweep and amortized full sweep', () => {
		let now = 3_000_000
		jest.spyOn(Date, 'now').mockImplementation(() => now)

		const cache = new SimpleTTLLRUCache<number>({ max: 100, ttlMs: 1_000 })

		// Head sweep: oldest entries expire first and are purged on next set()
		cache.set('old-1', 1) // expiresAt = 3_001_000
		cache.set('old-2', 2) // expiresAt = 3_001_000
		now += 500
		cache.set('mid', 3) // expiresAt = 3_001_500

		now += 500 // t = 3_001_000 -> old-1 & old-2 expired, mid still live
		cache.set('fresh', 4) // triggers head sweep + amortized full sweep (elapsed 1000ms >= ttlMs)
		expect(cache.size).toBe(2)
		expect(cache.keys()).toEqual(['mid', 'fresh'])

		// Amortized full sweep catches expired entries that were LRU-promoted behind newer keys
		now += 200 // t = 3_001_200
		expect(cache.get('mid')).toBe(3) // promotes 'mid' (expiresAt = 3_001_500) behind 'fresh' (expiresAt = 3_002_000)

		now += 400 // t = 3_001_600: 'mid' is expired, 'fresh' is NOT expired (so head sweep stops at 'fresh')
		cache.set('newer', 5) // lastFullSweepAt was 3_001_000 -> elapsed 600ms < 1000ms, so 'mid' still in map
		expect(cache.size).toBe(3)

		now += 400 // t = 3_002_000: elapsed since lastFullSweepAt is 1000ms >= ttlMs
		cache.set('trigger', 6) // full sweep runs and purges both expired 'fresh' and promoted-expired 'mid'
		expect(cache.keys()).toEqual(['newer', 'trigger'])
		expect(cache.size).toBe(2)
	})

	it('supports del, delete, keys, flushAll, clear, close, custom ttlMs, and max <= 0', () => {
		let now = 4_000_000
		jest.spyOn(Date, 'now').mockImplementation(() => now)

		const cache = new SimpleTTLLRUCache<string>({ max: 5 }) // no default TTL (Infinity)
		cache.set('forever', 'v1')
		cache.set('short', 'v2', 100)
		cache.set('drop', 'v3')

		expect(cache.delete('drop')).toBe(true)
		expect(cache.delete('drop')).toBe(false)

		now += 150
		expect(cache.keys()).toEqual(['forever'])
		expect(cache.get('short')).toBeUndefined()
		expect(cache.get('forever')).toBe('v1')

		cache.del('forever')
		expect(cache.size).toBe(0)

		cache.set('a', '1')
		cache.flushAll()
		expect(cache.size).toBe(0)

		cache.set('b', '2')
		cache.clear()
		expect(cache.size).toBe(0)

		cache.set('c', '3')
		cache.close()
		expect(cache.size).toBe(0)

		const zeroCap = new SimpleTTLLRUCache<string>({ max: 0, ttlMs: 1_000 })
		zeroCap.set('ignored', 'x')
		expect(zeroCap.size).toBe(0)
		expect(zeroCap.get('ignored')).toBeUndefined()
	})
})

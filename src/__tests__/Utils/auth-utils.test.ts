import { Boom } from '@hapi/boom'
import { jest } from '@jest/globals'
import type { AuthenticationCreds, CacheStore, Contact, SignalDataSet, SignalDataTypeMap, SignalKeyStore } from '../../Types'
import { addTransactionCapability, assertMeId, initAuthCreds, makeCacheableSignalKeyStore } from '../../Utils/auth-utils'
import type { ILogger } from '../../Utils/logger'
import { SimpleTTLLRUCache } from '../../Utils/ttl-lru-cache'

const credsWithMe = (me?: Partial<Contact>): AuthenticationCreds => ({
	...initAuthCreds(),
	me: me as Contact | undefined
})

describe('assertMeId', () => {
	it('returns me.id when authenticated', () => {
		const creds = credsWithMe({ id: '5511999999999@s.whatsapp.net' })
		expect(assertMeId(creds)).toBe('5511999999999@s.whatsapp.net')
	})

	it('throws Boom 401 when creds.me is undefined', () => {
		const creds = credsWithMe(undefined)
		try {
			assertMeId(creds)
			throw new Error('expected throw')
		} catch (err) {
			expect(err).toBeInstanceOf(Boom)
			expect((err as Boom).output.statusCode).toBe(401)
			expect((err as Error).message).toMatch(/not authenticated/)
		}
	})

	it('throws Boom 401 when me has no id', () => {
		const creds = credsWithMe({})
		expect(() => assertMeId(creds)).toThrow(/not authenticated/)
	})

	it('throws Boom 401 when me.id is empty string', () => {
		const creds = credsWithMe({ id: '' })
		expect(() => assertMeId(creds)).toThrow(/not authenticated/)
	})
})

describe('addTransactionCapability error logging', () => {
	it('logs failed transactions using Pino err key', async () => {
		const logger: ILogger = {
			level: 'silent',
			child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
			trace: jest.fn(),
			debug: jest.fn(),
			info: jest.fn(),
			warn: jest.fn(),
			error: jest.fn()
		}
		const baseStore: SignalKeyStore = {
			get: jest.fn(async () => ({})),
			set: jest.fn(async () => undefined)
		}
		const txStore = addTransactionCapability(baseStore, logger, { maxCommitRetries: 1, delayBetweenTriesMs: 1 })
		const boom = new Error('boom inside tx')

		await expect(
			txStore.transaction(async () => {
				throw boom
			}, 'tx-key')
		).rejects.toThrow('boom inside tx')

		expect(logger.error).toHaveBeenCalledWith({ err: boom }, 'transaction failed, rolling back')
	})
})

describe('makeCacheableSignalKeyStore', () => {
	const createInMemoryStore = () => {
		const backing = new Map<string, any>()
		const store: SignalKeyStore = {
			get: jest.fn(async (type: keyof SignalDataTypeMap, ids: string[]) => {
				const out: Record<string, any> = {}
				for (const id of ids) {
					const val = backing.get(`${type}.${id}`)
					if (val !== undefined) {
						out[id] = val
					}
				}

				return out as any
			}) as SignalKeyStore['get'],
			set: jest.fn(async (data: SignalDataSet) => {
				for (const type in data) {
					const entries = data[type as keyof SignalDataTypeMap]
					if (!entries) continue
					for (const id in entries) {
						const val = entries[id]
						if (val === null || val === undefined) {
							backing.delete(`${type}.${id}`)
						} else {
							backing.set(`${type}.${id}`, val)
						}
					}
				}
			})
		}
		return { store, backing }
	}

	it('persists to store.set BEFORE updating RAM cache, leaving cache clean on store rejection', async () => {
		const callOrder: string[] = []
		const backingCache = new SimpleTTLLRUCache<any>({ max: 100, ttlMs: 60_000 })
		const spyCache: CacheStore = {
			get: jest.fn((k: string) => backingCache.get(k)) as CacheStore['get'],
			set: jest.fn((k: string, v: unknown) => {
				callOrder.push(`cache.set:${k}`)
				backingCache.set(k, v)
			}) as CacheStore['set'],
			del: jest.fn((k: string) => {
				callOrder.push(`cache.del:${k}`)
				backingCache.del(k)
			}),
			flushAll: jest.fn(() => backingCache.flushAll())
		}

		let shouldFail = false
		const store: SignalKeyStore = {
			get: jest.fn(async () => ({})),
			set: jest.fn(async () => {
				callOrder.push('store.set')
				if (shouldFail) {
					throw new Error('DB write failed')
				}
			})
		}

		const cached = makeCacheableSignalKeyStore(store, undefined, spyCache)

		// Happy path: store.set runs BEFORE cache.set
		await cached.set({ session: { '123.0': new Uint8Array([1, 2, 3]) } })
		expect(callOrder).toEqual(['store.set', 'cache.set:session.123.0'])
		expect(backingCache.get('session.123.0')).toEqual(new Uint8Array([1, 2, 3]))

		// Rejection path: store.set rejects -> RAM cache is NOT polluted
		callOrder.length = 0
		shouldFail = true
		await expect(cached.set({ session: { '456.0': new Uint8Array([9, 9]) } })).rejects.toThrow('DB write failed')
		expect(callOrder).toEqual(['store.set'])
		expect(backingCache.get('session.456.0')).toBeUndefined()
	})

	it('bypasses RAM cache for lid-mapping in get/set and filters null entries from store.get', async () => {
		const backingCache = new SimpleTTLLRUCache<any>({ max: 100, ttlMs: 60_000 })
		const spyCache: CacheStore = {
			get: jest.fn((k: string) => backingCache.get(k)) as CacheStore['get'],
			set: jest.fn((k: string, v: unknown) => backingCache.set(k, v)) as CacheStore['set'],
			del: jest.fn((k: string) => backingCache.del(k)),
			flushAll: jest.fn(() => backingCache.flushAll())
		}

		const store: SignalKeyStore = {
			// Simulate AuthDBStore returning explicit null for missing IDs
			get: jest.fn(async (_type: keyof SignalDataTypeMap, ids: string[]) => {
				const out: Record<string, any> = {}
				for (const id of ids) {
					out[id] = id === '111' ? '222' : null
				}

				return out as any
			}) as SignalKeyStore['get'],
			set: jest.fn(async () => undefined)
		}

		const cached = makeCacheableSignalKeyStore(store, undefined, spyCache)

		await cached.set({ 'lid-mapping': { '111': '222', '222_reverse': '111' } })
		expect(store.set).toHaveBeenCalledTimes(1)
		expect(spyCache.set).not.toHaveBeenCalled()
		expect(backingCache.size).toBe(0)

		const res = await cached.get('lid-mapping', ['111', 'missing'])
		expect(store.get).toHaveBeenCalledWith('lid-mapping', ['111', 'missing'])
		expect(spyCache.get).not.toHaveBeenCalled()
		expect(spyCache.set).not.toHaveBeenCalled()
		// Must filter out null from AuthDBStore — never return { missing: null }
		expect(res).toEqual({ '111': '222' })
		expect('missing' in res).toBe(false)
	})

	it('prevents bulk pre-key writes/reads from filling RAM cache and clears stale cached pre-keys', async () => {
		const { store } = createInMemoryStore()
		const ramCache = new SimpleTTLLRUCache<any>({ max: 100, ttlMs: 60_000 })
		const cached = makeCacheableSignalKeyStore(store, undefined, ramCache)

		// Pre-populate a single pre-key in RAM cache
		const oldKey = { private: new Uint8Array([1]), public: new Uint8Array([2]) }
		await cached.set({ 'pre-key': { '1': oldKey } })
		expect(ramCache.get('pre-key.1')).toEqual(oldKey)

		// Bulk pre-key upload (812 keys, including overwriting key '1')
		const bulkPreKeys: Record<string, { private: Uint8Array; public: Uint8Array }> = {}
		for (let i = 1; i <= 812; i++) {
			bulkPreKeys[String(i)] = {
				private: new Uint8Array([i & 0xff]),
				public: new Uint8Array([(i + 1) & 0xff])
			}
		}

		await cached.set({ 'pre-key': bulkPreKeys })

		// Bulk write must NOT populate RAM cache AND must evict stale 'pre-key.1'
		expect(ramCache.size).toBe(0)
		expect(ramCache.get('pre-key.1')).toBeUndefined()

		// Bulk get ('pre-key', ids.length > 1) returns items from store without filling RAM cache
		const bulkFetched = await cached.get('pre-key', ['1', '2', '3'])
		expect(Object.keys(bulkFetched)).toEqual(['1', '2', '3'])
		expect(bulkFetched['1']?.private).toEqual(new Uint8Array([1]))
		expect(ramCache.size).toBe(0)

		// Single get ('pre-key', [id]) still populates cache for hot lookups
		const singleFetched = await cached.get('pre-key', ['1'])
		expect(singleFetched['1']?.private).toEqual(new Uint8Array([1]))
		expect(ramCache.get('pre-key.1')).toBeDefined()

		// Single delete (value === null) calls cache.del immediately
		await cached.set({ 'pre-key': { '1': null } })
		expect(ramCache.get('pre-key.1')).toBeUndefined()
		expect(ramCache.size).toBe(0)
	})

	it('calls cache.del when value === null for non-pre-key types instead of storing null tombstones', async () => {
		const { store } = createInMemoryStore()
		const ramCache = new SimpleTTLLRUCache<any>({ max: 100, ttlMs: 60_000 })
		const delSpy = jest.spyOn(ramCache, 'del')
		const cached = makeCacheableSignalKeyStore(store, undefined, ramCache)

		await cached.set({ session: { '999.0': new Uint8Array([7, 8]) } })
		expect(ramCache.size).toBe(1)

		await cached.set({ session: { '999.0': null } })
		expect(delSpy).toHaveBeenCalledWith('session.999.0')
		expect(ramCache.size).toBe(0)
		expect(ramCache.has('session.999.0')).toBe(false)
	})

	it('survives pairing burst (812 pre-keys + 2,500 app-state lid-mappings + 392 bootstrap lid-mappings + 500 tctokens) with zero throws', async () => {
		const { store } = createInMemoryStore()
		const cached = makeCacheableSignalKeyStore(store)

		// 1. 812 pre-keys upload
		const preKeys: Record<string, { private: Uint8Array; public: Uint8Array }> = {}
		for (let i = 1; i <= 812; i++) {
			preKeys[String(i)] = { private: new Uint8Array([1]), public: new Uint8Array([2]) }
		}

		// 2. 2,500 app-state lid-mappings (5,000 keys with reverse)
		const appStateMappings: Record<string, string> = {}
		for (let i = 0; i < 2500; i++) {
			appStateMappings[`1555000${i}`] = `999000${i}`
			appStateMappings[`999000${i}_reverse`] = `1555000${i}`
		}

		// 3. 392 bootstrap lid-mappings (784 keys with reverse)
		const bootstrapMappings: Record<string, string> = {}
		for (let i = 0; i < 392; i++) {
			bootstrapMappings[`1666000${i}`] = `888000${i}`
			bootstrapMappings[`888000${i}_reverse`] = `1666000${i}`
		}

		// 4. 500 tctokens
		const tcTokens: Record<string, { token: Buffer; timestamp: string }> = {}
		for (let i = 0; i < 500; i++) {
			tcTokens[`1555000${i}@s.whatsapp.net`] = {
				token: Buffer.from([i & 0xff]),
				timestamp: String(1_700_000_000 + i)
			}
		}

		await expect(
			(async () => {
				await cached.set({ 'pre-key': preKeys })
				await cached.set({ 'lid-mapping': appStateMappings })
				await cached.set({ 'lid-mapping': bootstrapMappings })
				await cached.set({ tctoken: tcTokens })
			})()
		).resolves.toBeUndefined()

		// Verify reads across all written categories work cleanly
		const fetchedPreKey = await cached.get('pre-key', ['812'])
		expect(fetchedPreKey['812']).toBeDefined()

		const fetchedMapping = await cached.get('lid-mapping', ['15550000', '16660000'])
		expect(fetchedMapping['15550000']).toBe('9990000')
		expect(fetchedMapping['16660000']).toBe('8880000')

		const fetchedToken = await cached.get('tctoken', ['1555000499@s.whatsapp.net'])
		expect(fetchedToken['1555000499@s.whatsapp.net']).toBeDefined()
	})
})

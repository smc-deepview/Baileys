import { jest } from '@jest/globals'
import P from 'pino'
import { LIDMappingStore } from '../../Signal/lid-mapping'
import type { LIDMapping, SignalDataTypeMap, SignalKeyStoreWithTransaction } from '../../Types'

const HOSTED_DEVICE_ID = 99

const mockKeys: jest.Mocked<SignalKeyStoreWithTransaction> = {
	get: jest.fn<SignalKeyStoreWithTransaction['get']>() as any,
	set: jest.fn<SignalKeyStoreWithTransaction['set']>(),
	transaction: jest.fn<SignalKeyStoreWithTransaction['transaction']>(async (work: () => any) => await work()) as any,
	isInTransaction: jest.fn<SignalKeyStoreWithTransaction['isInTransaction']>()
}
const logger = P({ level: 'silent' })

describe('LIDMappingStore', () => {
	const mockPnToLIDFunc = jest.fn<(jids: string[]) => Promise<LIDMapping[] | undefined>>()
	let lidMappingStore: LIDMappingStore

	beforeEach(() => {
		jest.clearAllMocks()
		lidMappingStore = new LIDMappingStore(mockKeys, logger, mockPnToLIDFunc)
	})

	describe('getPNForLID', () => {
		it('should correctly map a standard LID with a hosted device ID back to a standard PN with a hosted device', async () => {
			const lidWithHostedDevice = `12345:${HOSTED_DEVICE_ID}@lid`
			const pnUser = '54321'

			// @ts-ignore
			mockKeys.get.mockResolvedValue({ [`12345_reverse`]: pnUser } as SignalDataTypeMap['lid-mapping'])

			const result = await lidMappingStore.getPNForLID(lidWithHostedDevice)
			expect(result).toBe(`${pnUser}:${HOSTED_DEVICE_ID}@s.whatsapp.net`)
		})

		it('should return null if no reverse mapping is found', async () => {
			const lid = 'nonexistent@lid'

			// @ts-ignore
			mockKeys.get.mockResolvedValue({} as SignalDataTypeMap['lid-mapping']) // Simulate not found in DB

			const result = await lidMappingStore.getPNForLID(lid)
			expect(result).toBeNull()
		})
	})

	describe('large-scale mapping bursts (>10,000 mappings)', () => {
		it('stores and resolves >10,000 mappings without throwing ECACHEFULL', async () => {
			const db = new Map<string, string>()
			const backedKeys: SignalKeyStoreWithTransaction = {
				get: jest.fn(async (_type: keyof SignalDataTypeMap, ids: string[]) => {
					const out: Record<string, string> = {}
					for (const id of ids) {
						const val = db.get(id)
						if (val) {
							out[id] = val
						}
					}

					return out as any
				}) as SignalKeyStoreWithTransaction['get'],
				set: jest.fn(async (data: { 'lid-mapping'?: Record<string, string | null> }) => {
					const entries = data['lid-mapping']
					if (entries) {
						for (const [k, v] of Object.entries(entries)) {
							if (v) {
								db.set(k, v)
							}
						}
					}
				}) as SignalKeyStoreWithTransaction['set'],
				transaction: jest.fn(async <T>(work: () => Promise<T>) => await work()) as SignalKeyStoreWithTransaction['transaction'],
				isInTransaction: jest.fn(() => false)
			}

			const store = new LIDMappingStore(backedKeys, logger, mockPnToLIDFunc)
			const totalMappings = 12_000
			const pairs: LIDMapping[] = []
			for (let i = 0; i < totalMappings; i++) {
				pairs.push({
					pn: `${10000000000 + i}@s.whatsapp.net`,
					lid: `${20000000000 + i}@lid`
				})
			}

			const added = await store.storeLIDPNMappings(pairs)
			expect(added).toHaveLength(totalMappings)

			// Recent entry served from RAM cache; evicted oldest entry seamlessly falls back to backing store
			const recentLid = await store.getLIDForPN(`${10000000000 + totalMappings - 1}@s.whatsapp.net`)
			expect(recentLid).toBe(`${20000000000 + totalMappings - 1}@lid`)

			const oldestPn = await store.getPNForLID('20000000000@lid')
			expect(oldestPn).toBe('10000000000:0@s.whatsapp.net')

			store.close()
		})
	})
})

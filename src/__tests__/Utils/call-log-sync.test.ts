import { jest } from '@jest/globals'
import { createCipheriv, createHmac, randomBytes } from 'crypto'
import { proto } from '../../../WAProto/index.js'
import type {
	AuthenticationState,
	BaileysEventEmitter,
	ChatMutation,
	Contact,
	LTHashState,
	WACallLogEvent,
	WAPatchName
} from '../../Types'
import type { ILogger } from '../../Utils/logger'
import type { BinaryNode } from '../../WABinary'

const mockQuery = jest.fn<(_node: BinaryNode) => Promise<BinaryNode>>()
const mockEvEmit = jest.fn()
const mockEvOn = jest.fn()
const mockRegisterSocketEndHandler = jest.fn()

let currentMockAuthState: {
	creds: {
		me: Contact
		accountSettings: { unarchiveChats: boolean }
	}
	keys: {
		get: (_type: string, _ids: string[]) => Promise<Record<string, unknown>>
		set: (_data: Record<string, Record<string, unknown>>) => Promise<void>
		transaction: <T>(_work: () => Promise<T>, _key?: string) => Promise<T>
	}
}

jest.unstable_mockModule('../../Socket/socket.js', () => ({
	makeSocket: jest.fn(() => ({
		ev: {
			on: mockEvOn,
			off: jest.fn(),
			removeAllListeners: jest.fn(),
			emit: mockEvEmit,
			buffer: jest.fn(),
			flush: jest.fn(),
			createBufferedFunction: <A extends unknown[], T>(work: (...args: A) => Promise<T>) => work
		},
		ws: { on: jest.fn() },
		authState: currentMockAuthState,
		generateMessageTag: jest.fn(() => 'tag-1'),
		sendNode: jest.fn(async () => undefined),
		query: mockQuery,
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => undefined),
				storeLIDPNMappings: jest.fn(async () => undefined)
			}
		},
		onUnexpectedError: jest.fn(),
		sendUnifiedSession: jest.fn(),
		registerSocketEndHandler: mockRegisterSocketEndHandler,
		getMediaHost: jest.fn(() => undefined)
	}))
}))

const { DEFAULT_CONNECTION_CONFIG } = await import('../../Defaults')
const { decodePatches, decodeSyncdSnapshot, encodeSyncdPatch, newLTHashState, processSyncAction } = await import(
	'../../Utils/chat-utils'
)
const { getMediaKeys } = await import('../../Utils/messages-media')
const { makeChatsSocket } = await import('../../Socket/chats')

const buildEncryptedSnapshotBlob = async (snapshot: proto.ISyncdSnapshot, directPath = '/v/t62.7118-24/snap') => {
	const plain = Buffer.from(proto.SyncdSnapshot.encode(snapshot).finish())
	const mediaKey = randomBytes(32)
	const { cipherKey, iv, macKey } = await getMediaKeys(mediaKey, 'md-app-state')
	const aes = createCipheriv('aes-256-cbc', cipherKey, iv)
	const enc = Buffer.concat([aes.update(plain), aes.final()])
	const mac = createHmac('sha256', macKey!).update(iv).update(enc).digest().subarray(0, 10)
	const payload = Buffer.concat([enc, mac])
	const blobRefBytes = Buffer.from(
		proto.ExternalBlobReference.encode({
			directPath,
			mediaKey
		}).finish()
	)
	return { payload, blobRefBytes }
}

const COLLECTION_NAME: WAPatchName = 'regular_low'
const TEST_KEY_ID = Buffer.from(randomBytes(16)).toString('base64')
const TEST_APP_STATE_KEY: proto.Message.IAppStateSyncKeyData = {
	keyData: randomBytes(32),
	fingerprint: { rawId: 1, currentIndex: 0, deviceIndexes: [0] },
	timestamp: Date.now()
}

const getAppStateSyncKey = async (keyId: string) => {
	if (keyId === TEST_KEY_ID) {
		return TEST_APP_STATE_KEY
	}

	return null
}

const createMockEventEmitter = () => {
	const emittedEvents: Array<{ event: string; data: unknown }> = []
	const emitMock = jest.fn((event: string, data: unknown) => {
		emittedEvents.push({ event, data })
		return true
	})
	return {
		emit: emitMock,
		emitMock,
		emittedEvents,
		on: jest.fn(),
		off: jest.fn(),
		removeAllListeners: jest.fn()
	} as unknown as BaileysEventEmitter & { emittedEvents: typeof emittedEvents; emitMock: typeof emitMock }
}

const createMockLogger = (): ILogger =>
	({
		warn: jest.fn(),
		info: jest.fn(),
		debug: jest.fn(),
		error: jest.fn(),
		trace: jest.fn(),
		child: jest.fn(function (this: ILogger) {
			return this
		}),
		level: 'silent'
	}) as unknown as ILogger

const mockMe: Contact = { id: '10000000001@s.whatsapp.net', lid: '90000000001@lid', name: 'Test Employee' }

const buildSampleCallLogRecord = (callId = '00ABCDEF1234567890ABCDEF12345678'): proto.ICallLogRecord => ({
	callId,
	callCreatorJid: '90000000001@lid',
	isIncoming: false,
	isVideo: false,
	callResult: proto.CallLogRecord.CallResult.CONNECTED,
	duration: 42,
	startTime: 1796875433,
	participants: [
		{ userJid: '90000000002@lid', callResult: proto.CallLogRecord.CallResult.CONNECTED },
		{ userJid: '90000000003@lid', callResult: proto.CallLogRecord.CallResult.CONNECTED }
	]
})

const encodeCallLogPatch = async (
	state: LTHashState,
	callId: string,
	operation: proto.SyncdMutation.SyncdOperation = proto.SyncdMutation.SyncdOperation.SET,
	record: proto.ICallLogRecord | null = buildSampleCallLogRecord(callId)
) => {
	const index = ['call_log', '90000000001@lid', callId, '0']
	const { patch, state: nextState } = await encodeSyncdPatch(
		{
			type: COLLECTION_NAME,
			index,
			syncAction: {
				callLogAction: record ? { callLogRecord: record } : {}
			},
			apiVersion: 7,
			operation
		},
		TEST_KEY_ID,
		state,
		getAppStateSyncKey
	)
	patch.version = { version: nextState.version }
	return { patch, nextState, index, record }
}

describe('call_log syncAction & snapshot provenance', () => {
	let ev: ReturnType<typeof createMockEventEmitter>
	let logger: ILogger

	beforeEach(() => {
		jest.clearAllMocks()
		ev = createMockEventEmitter()
		logger = createMockLogger()
	})

	describe('processSyncAction callLogAction handling', () => {
		it('emits call.log with isInitialSync=false and fromSnapshot=false for incremental SET patch', () => {
			const record = buildSampleCallLogRecord('CALL_INCREMENTAL_1')
			const index = ['call_log', '90000000001@lid', 'CALL_INCREMENTAL_1', '0']
			const mutation: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET,
				fromSnapshot: false
			}

			processSyncAction(mutation, ev, mockMe, undefined, logger)

			expect(ev.emit).toHaveBeenCalledTimes(1)
			expect(ev.emit).toHaveBeenCalledWith('call.log', {
				record,
				index,
				isInitialSync: false,
				fromSnapshot: false
			} satisfies WACallLogEvent)
		})

		it('defaults operation to SET and fromSnapshot to false when optional ChatMutation fields are omitted', () => {
			const record = buildSampleCallLogRecord('CALL_DEFAULT_FIELDS')
			const index = ['call_log', '90000000001@lid', 'CALL_DEFAULT_FIELDS', '0']
			const mutation: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index
			}

			processSyncAction(mutation, ev, mockMe, undefined, logger)

			expect(ev.emit).toHaveBeenCalledTimes(1)
			expect(ev.emit).toHaveBeenCalledWith('call.log', {
				record,
				index,
				isInitialSync: false,
				fromSnapshot: false
			})
		})

		it('emits call.log with isInitialSync=true during initial sync', () => {
			const record = buildSampleCallLogRecord('CALL_INITIAL_SYNC')
			const index = ['call_log', '90000000001@lid', 'CALL_INITIAL_SYNC', '0']
			const mutation: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET,
				fromSnapshot: true
			}

			processSyncAction(mutation, ev, mockMe, { accountSettings: { unarchiveChats: false } }, logger)

			expect(ev.emit).toHaveBeenCalledTimes(1)
			expect(ev.emit).toHaveBeenCalledWith('call.log', {
				record,
				index,
				isInitialSync: true,
				fromSnapshot: true
			})
		})

		it('emits call.log with isInitialSync=false and fromSnapshot=true for runtime snapshot mutations', () => {
			const record = buildSampleCallLogRecord('CALL_RUNTIME_SNAPSHOT')
			const index = ['call_log', '90000000001@lid', 'CALL_RUNTIME_SNAPSHOT', '0']
			const mutationFromMap: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET,
				fromSnapshot: true
			}

			processSyncAction(mutationFromMap, ev, mockMe, undefined, logger)

			expect(ev.emit).toHaveBeenCalledWith('call.log', {
				record,
				index,
				isInitialSync: false,
				fromSnapshot: true
			})

			ev.emitMock.mockClear()
			const plainMutation: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index
			}
			processSyncAction(plainMutation, ev, mockMe, undefined, logger, true)

			expect(ev.emit).toHaveBeenCalledWith('call.log', {
				record,
				index,
				isInitialSync: false,
				fromSnapshot: true
			})
		})

		it('does NOT emit call.log or throw on REMOVE mutations (even if callLogRecord is populated)', () => {
			const record = buildSampleCallLogRecord('CALL_REMOVE_OP')
			const index = ['call_log', '90000000001@lid', 'CALL_REMOVE_OP', '0']
			const removeWithRecord: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: record } } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.REMOVE
			}
			const removeEmptyValue: ChatMutation = {
				syncAction: { value: {} },
				index,
				operation: proto.SyncdMutation.SyncdOperation.REMOVE
			}

			expect(() => processSyncAction(removeWithRecord, ev, mockMe, undefined, logger)).not.toThrow()
			expect(() => processSyncAction(removeEmptyValue, ev, mockMe, undefined, logger)).not.toThrow()

			expect(ev.emit).not.toHaveBeenCalled()
			expect(logger.debug).toHaveBeenCalledTimes(2)
		})

		it('does NOT emit call.log or throw when callLogRecord is missing or null', () => {
			const index = ['call_log', '90000000001@lid', 'CALL_EMPTY_RECORD', '0']
			const missingRecord: ChatMutation = {
				syncAction: { value: { callLogAction: {} } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET
			}
			const nullRecord: ChatMutation = {
				syncAction: { value: { callLogAction: { callLogRecord: null } } },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET
			}
			const bareIndexOnly: ChatMutation = {
				syncAction: { value: {} },
				index,
				operation: proto.SyncdMutation.SyncdOperation.SET
			}

			expect(() => processSyncAction(missingRecord, ev, mockMe, undefined, logger)).not.toThrow()
			expect(() => processSyncAction(nullRecord, ev, mockMe, undefined, logger)).not.toThrow()
			expect(() => processSyncAction(bareIndexOnly, ev, mockMe, undefined, logger)).not.toThrow()

			expect(ev.emit).not.toHaveBeenCalled()
			expect(logger.debug).toHaveBeenCalledTimes(3)
		})
	})

	describe('decodeSyncdSnapshot vs decodePatches cryptographic round-trip', () => {
		it('tags decodePatches SET mutations with fromSnapshot=false and REMOVE mutations with operation=REMOVE', async () => {
			const s0 = newLTHashState()
			const { patch: setPatch, nextState: s1 } = await encodeCallLogPatch(
				s0,
				'CALL_PATCH_SET',
				proto.SyncdMutation.SyncdOperation.SET
			)

			const { mutationMap: setMap } = await decodePatches(
				COLLECTION_NAME,
				[setPatch],
				s0,
				getAppStateSyncKey,
				{},
				undefined,
				logger,
				true
			)

			const setMutations = Object.values(setMap)
			expect(setMutations).toHaveLength(1)
			expect(setMutations[0]!.fromSnapshot).toBe(false)
			expect(setMutations[0]!.operation).toBe(proto.SyncdMutation.SyncdOperation.SET)

			processSyncAction(setMutations[0]!, ev, mockMe, undefined, logger)
			expect(ev.emit).toHaveBeenCalledTimes(1)
			expect(ev.emit).toHaveBeenCalledWith(
				'call.log',
				expect.objectContaining({
					index: ['call_log', '90000000001@lid', 'CALL_PATCH_SET', '0'],
					isInitialSync: false,
					fromSnapshot: false,
					record: expect.objectContaining({ callId: 'CALL_PATCH_SET' })
				})
			)

			ev.emitMock.mockClear()

			const { patch: removePatch } = await encodeCallLogPatch(
				s1,
				'CALL_PATCH_SET',
				proto.SyncdMutation.SyncdOperation.REMOVE
			)
			const { mutationMap: removeMap } = await decodePatches(
				COLLECTION_NAME,
				[removePatch],
				s1,
				getAppStateSyncKey,
				{},
				undefined,
				logger,
				true
			)

			const removeMutations = Object.values(removeMap)
			expect(removeMutations).toHaveLength(1)
			expect(removeMutations[0]!.fromSnapshot).toBe(false)
			expect(removeMutations[0]!.operation).toBe(proto.SyncdMutation.SyncdOperation.REMOVE)

			processSyncAction(removeMutations[0]!, ev, mockMe, undefined, logger)
			expect(ev.emit).not.toHaveBeenCalled()
		})

		it('tags decodeSyncdSnapshot records with fromSnapshot=true and operation=SET', async () => {
			const s0 = newLTHashState()
			const { patch } = await encodeCallLogPatch(s0, 'CALL_SNAPSHOT_REC')
			const snapshot: proto.ISyncdSnapshot = {
				version: { version: 1 },
				mac: patch.snapshotMac!,
				keyId: { id: Buffer.from(TEST_KEY_ID, 'base64') },
				records: [patch.mutations![0]!.record!]
			}

			const { mutationMap } = await decodeSyncdSnapshot(
				COLLECTION_NAME,
				snapshot,
				getAppStateSyncKey,
				undefined,
				true,
				logger
			)

			const mutations = Object.values(mutationMap)
			expect(mutations).toHaveLength(1)
			expect(mutations[0]!.fromSnapshot).toBe(true)
			expect(mutations[0]!.operation).toBe(proto.SyncdMutation.SyncdOperation.SET)

			processSyncAction(mutations[0]!, ev, mockMe, undefined, logger)
			expect(ev.emit).toHaveBeenCalledTimes(1)
			expect(ev.emit).toHaveBeenCalledWith(
				'call.log',
				expect.objectContaining({
					index: ['call_log', '90000000001@lid', 'CALL_SNAPSHOT_REC', '0'],
					isInitialSync: false,
					fromSnapshot: true,
					record: expect.objectContaining({ callId: 'CALL_SNAPSHOT_REC' })
				})
			)
		})
	})

	describe('resyncAppState runtime forced snapshot vs incremental patch provenance (#3B-1)', () => {
		let storedAppStateVersions: Record<string, LTHashState | undefined>
		let fetchSpy: ReturnType<typeof jest.spyOn>

		beforeEach(() => {
			storedAppStateVersions = {}
			fetchSpy = jest.spyOn(globalThis, 'fetch')
			currentMockAuthState = {
				creds: {
					me: mockMe,
					accountSettings: { unarchiveChats: false }
				},
				keys: {
					get: jest.fn(async (type: string, ids: string[]) => {
						if (type === 'app-state-sync-key') {
							const res: Record<string, unknown> = {}
							for (const id of ids) {
								const key = await getAppStateSyncKey(id)
								if (key) {
									res[id] = key
								}
							}

							return res
						}

						if (type === 'app-state-sync-version') {
							const res: Record<string, unknown> = {}
							for (const id of ids) {
								if (storedAppStateVersions[id]) {
									res[id] = storedAppStateVersions[id]
								}
							}

							return res
						}

						return {}
					}),
					set: jest.fn(async (data: Record<string, Record<string, unknown>>) => {
						if (data['app-state-sync-version']) {
							Object.assign(storedAppStateVersions, data['app-state-sync-version'])
						}
					}),
					transaction: async work => work()
				}
			}
		})

		afterEach(() => {
			fetchSpy.mockRestore()
		})

		it('sets isInitialSync=false and fromSnapshot=true when resyncAppState(collections, false) restores from a forced snapshot after patch failure, and fromSnapshot=false on trailing incremental patches', async () => {
			// Prepare v1 snapshot + v2 incremental patch
			const s0 = newLTHashState()
			const { patch: p1, nextState: s1 } = await encodeCallLogPatch(s0, 'CALL_HIST_SNAP_V1')
			const { patch: p2 } = await encodeCallLogPatch(s1, 'CALL_LIVE_PATCH_V2')

			storedAppStateVersions[COLLECTION_NAME] = {
				version: 1,
				hash: Buffer.alloc(128, 0xaa),
				indexValueMap: {}
			}

			const corruptedFirstPatch: proto.ISyncdPatch = {
				...p1,
				version: { version: 2 },
				mutations: [
					{
						...p1.mutations![0]!,
						record: {
							...p1.mutations![0]!.record!,
							keyId: { id: randomBytes(16) }
						}
					}
				]
			}

			const snapshot: proto.ISyncdSnapshot = {
				version: { version: 2 },
				mac: p1.snapshotMac!,
				keyId: { id: Buffer.from(TEST_KEY_ID, 'base64') },
				records: [p1.mutations![0]!.record!]
			}
			p2.version = { version: 3 }
			const { payload, blobRefBytes } = await buildEncryptedSnapshotBlob(snapshot, '/v/t62.7118-24/forced-snap')
			fetchSpy.mockImplementation(async () => new Response(payload))

			const requestedReturnSnapshotFlags: string[] = []
			let iqCallCount = 0
			mockQuery.mockImplementation(async (node: BinaryNode) => {
				iqCallCount += 1
				const syncNode = (node.content as BinaryNode[])?.[0]
				const collectionNode = (syncNode?.content as BinaryNode[])?.[0]
				requestedReturnSnapshotFlags.push(String(collectionNode?.attrs?.return_snapshot))

				if (iqCallCount === 1) {
					// Attempt 1 hits missing record key -> forces snapshot retry on attempt 2
					return {
						tag: 'iq',
						attrs: {},
						content: [
							{
								tag: 'sync',
								attrs: {},
								content: [
									{
										tag: 'collection',
										attrs: { name: COLLECTION_NAME, version: '1', has_more_patches: 'false' },
										content: [
											{
												tag: 'patches',
												attrs: {},
												content: [
													{
														tag: 'patch',
														attrs: {},
														content: Buffer.from(proto.SyncdPatch.encode(corruptedFirstPatch).finish())
													}
												]
											}
										]
									}
								]
							}
						]
					}
				}

				// Attempt 2 returns forced v2 snapshot PLUS a fresh v3 incremental patch
				return {
					tag: 'iq',
					attrs: {},
					content: [
						{
							tag: 'sync',
							attrs: {},
							content: [
								{
									tag: 'collection',
									attrs: { name: COLLECTION_NAME, version: '2', has_more_patches: 'false' },
									content: [
										{
											tag: 'snapshot',
											attrs: {},
											content: blobRefBytes
										},
										{
											tag: 'patches',
											attrs: {},
											content: [
												{
													tag: 'patch',
													attrs: {},
													content: Buffer.from(proto.SyncdPatch.encode(p2).finish())
												}
											]
										}
									]
								}
							]
						}
					]
				}
			})

			const sock = makeChatsSocket({
				...DEFAULT_CONNECTION_CONFIG,
				logger,
				auth: currentMockAuthState as unknown as AuthenticationState
			})

			await sock.resyncAppState([COLLECTION_NAME], false)

			expect(iqCallCount).toBe(2)
			expect(requestedReturnSnapshotFlags).toEqual(['false', 'true'])
			const callLogEmissions = mockEvEmit.mock.calls
				.filter(([eventName]) => eventName === 'call.log')
				.map(([, payload]) => payload as WACallLogEvent)

			expect(callLogEmissions).toHaveLength(2)

			const snapEvent = callLogEmissions.find(e => e.record.callId === 'CALL_HIST_SNAP_V1')
			const patchEvent = callLogEmissions.find(e => e.record.callId === 'CALL_LIVE_PATCH_V2')

			expect(snapEvent).toBeDefined()
			expect(snapEvent!.isInitialSync).toBe(false)
			expect(snapEvent!.fromSnapshot).toBe(true)

			expect(patchEvent).toBeDefined()
			expect(patchEvent!.isInitialSync).toBe(false)
			expect(patchEvent!.fromSnapshot).toBe(false)
		})

		it('sets isInitialSync=false and fromSnapshot=true when resyncAppState(collections, false) runs with !state.version, and isInitialSync=true when isInitialSync=true', async () => {
			const s0 = newLTHashState()
			const { patch: p1 } = await encodeCallLogPatch(s0, 'CALL_NO_LOCAL_VERSION')
			const snapshot: proto.ISyncdSnapshot = {
				version: { version: 1 },
				mac: p1.snapshotMac!,
				keyId: { id: Buffer.from(TEST_KEY_ID, 'base64') },
				records: [p1.mutations![0]!.record!]
			}
			const { payload, blobRefBytes } = await buildEncryptedSnapshotBlob(snapshot, '/v/t62.7118-24/bootstrap-snap')
			fetchSpy.mockImplementation(async () => new Response(payload))
			mockQuery.mockImplementation(async () => ({
				tag: 'iq',
				attrs: {},
				content: [
					{
						tag: 'sync',
						attrs: {},
						content: [
							{
								tag: 'collection',
								attrs: { name: COLLECTION_NAME, version: '0', has_more_patches: 'false' },
								content: [{ tag: 'snapshot', attrs: {}, content: blobRefBytes }]
							}
						]
					}
				]
			}))

			const sock = makeChatsSocket({
				...DEFAULT_CONNECTION_CONFIG,
				logger,
				auth: currentMockAuthState as unknown as AuthenticationState
			})

			// Case A: runtime forced snapshot (!state.version with isInitialSync=false)
			await sock.resyncAppState([COLLECTION_NAME], false)

			const runtimeEmissions = mockEvEmit.mock.calls
				.filter(([eventName]) => eventName === 'call.log')
				.map(([, payload]) => payload as WACallLogEvent)
			expect(runtimeEmissions).toHaveLength(1)
			expect(runtimeEmissions[0]!.isInitialSync).toBe(false)
			expect(runtimeEmissions[0]!.fromSnapshot).toBe(true)

			// Case B: initial sync (!state.version with isInitialSync=true)
			mockEvEmit.mockClear()
			storedAppStateVersions = {}
			await sock.resyncAppState([COLLECTION_NAME], true)

			const initialEmissions = mockEvEmit.mock.calls
				.filter(([eventName]) => eventName === 'call.log')
				.map(([, payload]) => payload as WACallLogEvent)
			expect(initialEmissions).toHaveLength(1)
			expect(initialEmissions[0]!.isInitialSync).toBe(true)
			expect(initialEmissions[0]!.fromSnapshot).toBe(true)
		})
	})
})

import { jest } from '@jest/globals'
import { createCipheriv, createHmac, randomBytes } from 'crypto'
import { EventEmitter } from 'events'
import { proto } from '../../../WAProto/index.js'
import type { AuthenticationState, Contact, LTHashState, MessageRelayOptions, WAPatchName } from '../../Types'
import type { ILogger } from '../../Utils/logger'
import { type BinaryNode, S_WHATSAPP_NET } from '../../WABinary'

const ME_ID = '15550001111:15@s.whatsapp.net'
const ME_NORMALIZED_JID = '15550001111@s.whatsapp.net'
const VALID_KEY_ID = Buffer.from([0x01, 0x02, 0x03, 0x04, 0x05, 0x06]).toString('base64')
const MISSING_PATCH_KEY_ID = Buffer.from([0x00, 0x00, 0x00, 0xa4, 0xf5]).toString('base64')
const MISSING_SNAP_KEY_ID = Buffer.from([0x00, 0x0f, 0x00, 0x00, 0xa6, 0x5a]).toString('base64')
const UNRELATED_KEY_ID = Buffer.from([0xde, 0xad, 0xbe, 0xef, 0x01, 0x02]).toString('base64')
const NEWER_BATCH_KEY_ID = Buffer.from([0xca, 0xfe, 0xba, 0xbe, 0x03, 0x04]).toString('base64')

const VALID_KEY_DATA: proto.Message.IAppStateSyncKeyData = {
	keyData: new Uint8Array(32).fill(0x42)
}

type MockAuthState = {
	creds: {
		me: Contact
		lastAccountSyncTimestamp?: number
		myAppStateKeyId?: string
		accountSettings: { unarchiveChats: boolean }
	}
	keys: {
		get: (_type: string, _ids: string[]) => Promise<Record<string, unknown>>
		set: (_data: Record<string, Record<string, unknown>>) => Promise<void>
		transaction: <T>(_work: () => Promise<T>, _key?: string) => Promise<T>
	}
}

let currentAuthState: MockAuthState
let currentEmitter: EventEmitter
let wsHandlers: Map<string, Array<(_node: BinaryNode) => Promise<void> | void>>
let endHandlers: Array<(_err?: Error) => void | Promise<void>>

const mockQuery = jest.fn<(_node: BinaryNode) => Promise<BinaryNode>>()
const mockSendNode = jest.fn<(_node: BinaryNode) => Promise<void>>(async () => undefined)
const mockRelayMessage = jest.fn<
	(_jid: string, _message: proto.IMessage, _options: MessageRelayOptions) => Promise<string>
>(async () => 'peer-msg-1')

jest.unstable_mockModule('../../Socket/socket.js', () => ({
	makeSocket: jest.fn(() => ({
		ev: {
			on: (event: string, listener: (...args: unknown[]) => void) => {
				currentEmitter.on(event, listener)
			},
			off: (event: string, listener: (...args: unknown[]) => void) => {
				currentEmitter.off(event, listener)
			},
			removeAllListeners: (event?: string) => {
				currentEmitter.removeAllListeners(event)
			},
			emit: (event: string, payload: unknown) => currentEmitter.emit(event, payload),
			buffer: jest.fn(),
			flush: jest.fn(() => true),
			createBufferedFunction: <A extends unknown[], T>(work: (...args: A) => Promise<T>) => work
		},
		ws: {
			isOpen: true,
			on: (event: string, handler: (_node: BinaryNode) => Promise<void> | void) => {
				const list = wsHandlers.get(event) ?? []
				list.push(handler)
				wsHandlers.set(event, list)
			}
		},
		authState: currentAuthState,
		generateMessageTag: jest.fn(() => 'dirty-iq-1'),
		sendNode: mockSendNode,
		query: mockQuery,
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => null),
				getPNForLID: jest.fn(async () => null),
				storeLIDPNMappings: jest.fn(async () => undefined)
			},
			decryptMessage: jest.fn(),
			injectE2ESession: jest.fn(),
			migrateSession: jest.fn(async () => undefined)
		},
		onUnexpectedError: jest.fn(),
		sendUnifiedSession: jest.fn(),
		registerSocketEndHandler: (fn: (_err?: Error) => void | Promise<void>) => {
			endHandlers.push(fn)
		},
		getMediaHost: jest.fn(() => undefined)
	}))
}))

const chatsMod = await import('../../Socket/chats')
const { APP_STATE_KEY_REQUEST_COOLDOWN_MS, BLOCKED_COLLECTION_COOLDOWN_MS, makeChatsSocket } = chatsMod

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn((config: Parameters<typeof makeChatsSocket>[0]) => ({
		...makeChatsSocket(config),
		relayMessage: mockRelayMessage,
		sendPeerDataOperationMessage: jest.fn(async () => 'pdo-1'),
		assertSessions: jest.fn(async () => false),
		sendReceipt: jest.fn(async () => undefined),
		uploadPreKeys: jest.fn(async () => undefined),
		issuePrivacyTokens: jest.fn(async () => undefined),
		fetchAccountReachoutTimelock: jest.fn(async () => undefined),
		messageRetryManager: null
	}))
}))

const { DEFAULT_CONNECTION_CONFIG } = await import('../../Defaults')
const { encodeSyncdPatch, newLTHashState } = await import('../../Utils/chat-utils')
const { getMediaKeys } = await import('../../Utils/messages-media')
const { makeMessagesRecvSocket } = await import('../../Socket/messages-recv')

const makeLogger = (): ILogger => ({
	level: 'silent',
	child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
	trace: jest.fn(),
	debug: jest.fn(),
	info: jest.fn(),
	warn: jest.fn(),
	error: jest.fn()
})

const buildEncryptedSnapshotBlob = async (snapshot: proto.ISyncdSnapshot, directPath = '/v/t62.7118-24/snap') => {
	const plain = Buffer.from(proto.SyncdSnapshot.encode(snapshot).finish())
	const mediaKey = randomBytes(32)
	const { cipherKey, iv, macKey } = await getMediaKeys(mediaKey, 'md-app-state')
	const aes = createCipheriv('aes-256-cbc', cipherKey, iv)
	const enc = Buffer.concat([aes.update(plain), aes.final()])
	const mac = createHmac('sha256', macKey!).update(iv).update(enc).digest().subarray(0, 10)
	const payload = Buffer.concat([enc, mac])
	const blobRefBytes = Buffer.from(proto.ExternalBlobReference.encode({ directPath, mediaKey }).finish())
	return { payload, blobRefBytes }
}

const buildSamplePatch = async (
	collection: WAPatchName,
	keyId: string,
	keyData: proto.Message.IAppStateSyncKeyData
) => {
	const { patch, state } = await encodeSyncdPatch(
		{
			type: collection,
			index: ['mute', '15551234567@s.whatsapp.net'],
			syncAction: { muteAction: { muted: true, muteEndTimestamp: 1705000000 } },
			apiVersion: 2,
			operation: proto.SyncdMutation.SyncdOperation.SET
		},
		keyId,
		newLTHashState(),
		async id => (id === keyId ? keyData : undefined)
	)
	return { patch, state }
}

const makeSyncIqResponse = (
	name: WAPatchName,
	version: number,
	opts: { patch?: proto.ISyncdPatch; snapshotBlobRef?: Uint8Array }
): BinaryNode => {
	const children: BinaryNode[] = []
	if (opts.snapshotBlobRef) {
		children.push({ tag: 'snapshot', attrs: {}, content: opts.snapshotBlobRef })
	}

	if (opts.patch) {
		children.push({
			tag: 'patches',
			attrs: {},
			content: [{ tag: 'patch', attrs: {}, content: Buffer.from(proto.SyncdPatch.encode(opts.patch).finish()) }]
		})
	}

	return {
		tag: 'iq',
		attrs: {},
		content: [
			{
				tag: 'sync',
				attrs: {},
				content: [
					{ tag: 'collection', attrs: { name, version: String(version), has_more_patches: 'false' }, content: children }
				]
			}
		]
	}
}

describe('App-state blocked collections cooldown, peer key requests, and account_sync dirty bits', () => {
	let nowMs: number
	let nowSpy: ReturnType<typeof jest.spyOn>
	let fetchSpy: ReturnType<typeof jest.spyOn>
	let storedKeys: Record<string, proto.Message.IAppStateSyncKeyData>
	let storedVersions: Record<string, LTHashState>

	beforeEach(() => {
		nowMs = 1_703_150_000_000
		nowSpy = jest.spyOn(Date, 'now').mockImplementation(() => nowMs)
		fetchSpy = jest.spyOn(globalThis, 'fetch')
		storedKeys = { [VALID_KEY_ID]: VALID_KEY_DATA }
		storedVersions = {
			regular_low: { version: 102039, hash: Buffer.alloc(128, 0x11), indexValueMap: {} }
		}
		currentEmitter = new EventEmitter()
		currentEmitter.on('creds.update', (update: Record<string, unknown>) => {
			Object.assign(currentAuthState.creds, update)
		})
		wsHandlers = new Map()
		endHandlers = []
		mockQuery.mockReset()
		mockSendNode.mockClear()
		mockRelayMessage.mockClear()

		currentAuthState = {
			creds: {
				me: { id: ME_ID, name: 'Test Companion' },
				accountSettings: { unarchiveChats: false }
			},
			keys: {
				get: jest.fn(async (type: string, ids: string[]) => {
					const out: Record<string, unknown> = {}
					const source: Record<string, unknown> =
						type === 'app-state-sync-key' ? storedKeys : type === 'app-state-sync-version' ? storedVersions : {}
					for (const id of ids) {
						if (id in source) {
							out[id] = source[id]
						}
					}

					return out
				}),
				set: jest.fn(async (data: Record<string, Record<string, unknown>>) => {
					if (data['app-state-sync-key']) {
						Object.assign(storedKeys, data['app-state-sync-key'])
					}

					if (data['app-state-sync-version']) {
						Object.assign(storedVersions, data['app-state-sync-version'])
					}
				}),
				transaction: async work => work()
			}
		}
	})

	afterEach(() => {
		nowSpy.mockRestore()
		fetchSpy.mockRestore()
	})

	const createRecvSocket = () => {
		const logger = makeLogger()
		const sock = makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: currentAuthState as unknown as AuthenticationState
		})
		const emitWs = async (event: string, node: BinaryNode) => {
			for (const handler of wsHandlers.get(event) ?? []) {
				await handler(node)
			}
		}

		return { sock, logger, emitWs }
	}

	const setupMissingRegularLowMocks = async () => {
		const { patch } = await buildSamplePatch('regular_low', MISSING_PATCH_KEY_ID, VALID_KEY_DATA)
		patch.version = { version: 102040 }
		const { patch: snapBasePatch } = await buildSamplePatch('regular_low', MISSING_SNAP_KEY_ID, VALID_KEY_DATA)
		const snapshot: proto.ISyncdSnapshot = {
			version: { version: 102040 },
			mac: snapBasePatch.snapshotMac!,
			keyId: { id: Buffer.from(MISSING_SNAP_KEY_ID, 'base64') },
			records: [snapBasePatch.mutations![0]!.record!]
		}
		const { payload, blobRefBytes } = await buildEncryptedSnapshotBlob(snapshot)
		fetchSpy.mockImplementation(async () => new Response(payload))

		mockQuery.mockImplementation(async (node: BinaryNode) => {
			const syncNode = (node.content as BinaryNode[])?.[0]
			const colNode = (syncNode?.content as BinaryNode[])?.[0]
			const wantSnapshot = colNode?.attrs?.return_snapshot === 'true'
			if (wantSnapshot) {
				return makeSyncIqResponse('regular_low', 102040, { snapshotBlobRef: blobRefBytes })
			}

			return makeSyncIqResponse('regular_low', 102039, { patch })
		})

		return { snapshot, blobRefBytes }
	}

	it('(1) parks regular_low after MAX_SYNC_ATTEMPTS and skips non-initial resyncAppState & server_sync within cooldown (0 extra snapshot downloads)', async () => {
		await setupMissingRegularLowMocks()
		const { sock, emitWs } = createRecvSocket()

		await sock.resyncAppState(['regular_low'], false)

		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)
		expect(mockQuery).toHaveBeenCalledTimes(2)
		expect(fetchSpy).toHaveBeenCalledTimes(1)

		// Advance 30 minutes (still inside 1h cooldown): repeated server_sync & resyncAppState must do 0 IQs and 0 downloads
		nowMs += 30 * 60 * 1000
		await sock.resyncAppState(['regular_low'], false)
		await emitWs('CB:notification', {
			tag: 'notification',
			attrs: { from: 's.whatsapp.net', type: 'server_sync', id: 'notif-1' },
			content: [{ tag: 'collection', attrs: { name: 'regular_low', version: '102040' } }]
		})

		expect(mockQuery).toHaveBeenCalledTimes(2)
		expect(fetchSpy).toHaveBeenCalledTimes(1)
	})

	it('(2) allows a fresh retry once BLOCKED_COLLECTION_COOLDOWN_MS expires', async () => {
		const { blobRefBytes } = await setupMissingRegularLowMocks()
		const { sock } = createRecvSocket()

		await sock.resyncAppState(['regular_low'], false)
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)
		expect(fetchSpy).toHaveBeenCalledTimes(1)

		// Just before expiry: still blocked
		nowMs += BLOCKED_COLLECTION_COOLDOWN_MS - 1
		await sock.resyncAppState(['regular_low'], false)
		expect(mockQuery).toHaveBeenCalledTimes(2)
		expect(fetchSpy).toHaveBeenCalledTimes(1)

		// At cooldown expiry, key is now available and server returns snapshot -> retry runs and succeeds
		nowMs += 2
		storedKeys[MISSING_SNAP_KEY_ID] = VALID_KEY_DATA
		mockQuery.mockImplementation(async () =>
			makeSyncIqResponse('regular_low', 102040, { snapshotBlobRef: blobRefBytes })
		)

		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(false)
		await sock.resyncAppState(['regular_low'], false)
		expect(mockQuery).toHaveBeenCalledTimes(3)
		expect(storedVersions.regular_low?.version).toBe(102040)
	})

	it('(3) immediately unblocks and resyncs when the missing app-state-sync-key arrives, while ignoring unrelated key rotations', async () => {
		const { blobRefBytes } = await setupMissingRegularLowMocks()
		const { sock } = createRecvSocket()

		await sock.resyncAppState(['regular_low'], false)
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)
		expect(mockQuery).toHaveBeenCalledTimes(2)

		// Unrelated key arrives: regular_low stays blocked (0 extra IQs / snapshot downloads)
		storedKeys[UNRELATED_KEY_ID] = VALID_KEY_DATA
		sock.ev.emit('creds.update', { myAppStateKeyId: UNRELATED_KEY_ID })
		await new Promise(resolve => setImmediate(resolve))
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)
		expect(mockQuery).toHaveBeenCalledTimes(2)

		// Matching missing key arrives (even as part of a multi-key batch where myAppStateKeyId is UNRELATED_KEY_ID!)
		storedKeys[MISSING_SNAP_KEY_ID] = VALID_KEY_DATA
		mockQuery.mockImplementation(async () =>
			makeSyncIqResponse('regular_low', 102040, { snapshotBlobRef: blobRefBytes })
		)
		sock.ev.emit('creds.update', { myAppStateKeyId: MISSING_SNAP_KEY_ID })
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(false)

		await new Promise(resolve => setImmediate(resolve))
		expect(mockQuery).toHaveBeenCalledTimes(3)
		expect(storedVersions.regular_low?.version).toBe(102040)
	})

	it('(4) sends rate-limited peer APP_STATE_SYNC_KEY_REQUEST messages once per keyId per 15m', async () => {
		await setupMissingRegularLowMocks()
		const { sock } = createRecvSocket()

		await sock.resyncAppState(['regular_low'], false)
		await new Promise(resolve => setImmediate(resolve))

		expect(mockRelayMessage).toHaveBeenCalledTimes(1)
		const [targetJid, sentMessage, relayOpts] = mockRelayMessage.mock.calls[0]!
		expect(targetJid).toBe(ME_NORMALIZED_JID)
		expect(sentMessage.protocolMessage?.type).toBe(proto.Message.ProtocolMessage.Type.APP_STATE_SYNC_KEY_REQUEST)
		const requestedIds = (sentMessage.protocolMessage?.appStateSyncKeyRequest?.keyIds ?? []).map(entry =>
			Buffer.from(entry.keyId!).toString('base64')
		)
		expect(requestedIds).toEqual([MISSING_PATCH_KEY_ID, MISSING_SNAP_KEY_ID])
		expect(relayOpts.additionalAttributes).toEqual({ category: 'peer', push_priority: 'high_force' })

		// Within 15m rate-limit window: duplicate requests for the same keyIds are suppressed
		nowMs += 5 * 60 * 1000
		const dupRes = await sock.requestAppStateSyncKey([MISSING_PATCH_KEY_ID, MISSING_SNAP_KEY_ID])
		expect(dupRes).toBeUndefined()
		expect(mockRelayMessage).toHaveBeenCalledTimes(1)

		// After 15m rate-limit window expires: requesting again sends a fresh peer request
		nowMs += APP_STATE_KEY_REQUEST_COOLDOWN_MS
		const freshRes = await sock.requestAppStateSyncKey([MISSING_SNAP_KEY_ID])
		expect(freshRes).toBe('peer-msg-1')
		expect(mockRelayMessage).toHaveBeenCalledTimes(2)
	})

	it('(5) clears account_sync dirty bits immediately on CB:ib,,dirty even when lastAccountSyncTimestamp is undefined', async () => {
		const { emitWs } = createRecvSocket()
		expect(currentAuthState.creds.lastAccountSyncTimestamp).toBeUndefined()

		await emitWs('CB:ib,,dirty', {
			tag: 'ib',
			attrs: {},
			content: [{ tag: 'dirty', attrs: { type: 'account_sync', timestamp: '1703150123' } }]
		})

		expect(mockSendNode).toHaveBeenCalledTimes(1)
		expect(mockSendNode).toHaveBeenCalledWith({
			tag: 'iq',
			attrs: {
				to: S_WHATSAPP_NET,
				type: 'set',
				xmlns: 'urn:xmpp:whatsapp:dirty',
				id: 'dirty-iq-1'
			},
			content: [
				{
					tag: 'clean',
					attrs: {
						type: 'account_sync',
						timestamp: '1703150123'
					}
				}
			]
		})
		expect(currentAuthState.creds.lastAccountSyncTimestamp).toBe(1703150123)

		// Subsequent dirty stanza cleans the newly reported timestamp immediately as well
		await emitWs('CB:ib,,dirty', {
			tag: 'ib',
			attrs: {},
			content: [{ tag: 'dirty', attrs: { type: 'account_sync', timestamp: '1703200999' } }]
		})
		expect(mockSendNode).toHaveBeenCalledTimes(2)
		expect(mockSendNode).toHaveBeenNthCalledWith(
			2,
			expect.objectContaining({
				content: [{ tag: 'clean', attrs: { type: 'account_sync', timestamp: '1703200999' } }]
			})
		)
		expect(currentAuthState.creds.lastAccountSyncTimestamp).toBe(1703200999)
	})

	it('(6) unblocks multi-key share batches, allows explicit isInitialSync=true retries, and clears state on socket close', async () => {
		const { blobRefBytes } = await setupMissingRegularLowMocks()
		const { sock } = createRecvSocket()

		await sock.resyncAppState(['regular_low'], false)
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)
		expect(mockQuery).toHaveBeenCalledTimes(2)

		// Multi-key APP_STATE_SYNC_KEY_SHARE writes [MISSING_SNAP_KEY_ID, NEWER_BATCH_KEY_ID] to keys,
		// while processMessage emits creds.update with only the last key NEWER_BATCH_KEY_ID
		storedKeys[MISSING_SNAP_KEY_ID] = VALID_KEY_DATA
		storedKeys[NEWER_BATCH_KEY_ID] = VALID_KEY_DATA
		mockQuery.mockImplementation(async () =>
			makeSyncIqResponse('regular_low', 102040, { snapshotBlobRef: blobRefBytes })
		)
		sock.ev.emit('creds.update', { myAppStateKeyId: NEWER_BATCH_KEY_ID })
		await new Promise(resolve => setImmediate(resolve))

		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(false)
		expect(mockQuery).toHaveBeenCalledTimes(3)
		expect(storedVersions.regular_low?.version).toBe(102040)

		// Park again and verify isInitialSync=true bypasses cooldown and socket end clears blocked state
		delete storedKeys[MISSING_SNAP_KEY_ID]
		storedVersions.regular_low = { version: 102039, hash: Buffer.alloc(128, 0x11), indexValueMap: {} }
		await setupMissingRegularLowMocks()
		await sock.resyncAppState(['regular_low'], false)
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)

		mockQuery.mockClear()
		await sock.resyncAppState(['regular_low'], true)
		expect(mockQuery).toHaveBeenCalledTimes(2)
		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(true)

		for (const endHandler of endHandlers) {
			await endHandler()
		}

		expect(sock.isAppStateCollectionBlocked('regular_low')).toBe(false)
	})
})

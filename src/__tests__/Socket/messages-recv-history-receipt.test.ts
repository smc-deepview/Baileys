import { jest } from '@jest/globals'
import { proto } from '../../../WAProto/index.js'
import { DEFAULT_CONNECTION_CONFIG } from '../../Defaults'
import type { AuthenticationState, MessageReceiptType, MessageUpsertType, WAMessage } from '../../Types'
import type { ILogger } from '../../Utils/logger'
import { makeKeyedMutex } from '../../Utils/make-mutex'
import type { BinaryNode } from '../../WABinary'

const ME_ID = '15550001111:15@s.whatsapp.net'
const ME_PRIMARY_JID = '15550001111:0@s.whatsapp.net'
const ME_NORMALIZED_JID = '15550001111@s.whatsapp.net'
const ME_LID = '111111111111111@lid'

const sendNode = jest.fn(async (_node: BinaryNode) => undefined)
const sendReceipt = jest.fn(
	async (_jid: string, _participant: string | undefined, _ids: string[], _type: MessageReceiptType) => undefined
)
const upsertMessage = jest.fn(async (_msg: WAMessage, _type: MessageUpsertType) => undefined)
const mockWsOn = jest.fn()
const mockDecryptMessage = jest.fn<() => Promise<Uint8Array>>()

const authState = {
	creds: { me: { id: ME_ID, lid: ME_LID } },
	keys: {
		get: jest.fn(async () => ({})),
		set: jest.fn(async () => undefined),
		transaction: jest.fn(async <T>(work: () => Promise<T>) => work())
	}
}

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn(() => ({
		authState,
		sendNode,
		sendReceipt,
		upsertMessage,
		messageMutex: makeKeyedMutex(),
		notificationMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		receiptMutex: { mutex: <T>(fn: () => Promise<T>) => fn() },
		onUnexpectedError: jest.fn(),
		ws: {
			isOpen: true,
			on: mockWsOn
		},
		ev: {
			on: jest.fn(),
			emit: jest.fn(),
			buffer: jest.fn(),
			flush: jest.fn()
		},
		registerSocketEndHandler: jest.fn(),
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => null),
				getPNForLID: jest.fn(async () => null),
				storeLIDPNMappings: jest.fn(async () => undefined)
			},
			decryptMessage: mockDecryptMessage,
			injectE2ESession: jest.fn(),
			migrateSession: jest.fn(async () => undefined)
		}
	}))
}))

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

const encodePaddedMessage = (msg: proto.IMessage): Buffer => {
	const encoded = proto.Message.encode(proto.Message.create(msg)).finish()
	// unpadRandomMax16 strips the last N bytes where N = last byte (1..16)
	return Buffer.concat([Buffer.from(encoded), Buffer.from([1])])
}

const makePeerNode = (id: string): BinaryNode => ({
	tag: 'message',
	attrs: {
		id,
		from: ME_PRIMARY_JID,
		category: 'peer',
		type: 'text',
		t: '1700000000'
	},
	content: [
		{
			tag: 'enc',
			attrs: { type: 'msg' },
			content: new Uint8Array([1, 2, 3])
		}
	]
})

describe('handleMessage history sync & peer receipt ordering', () => {
	beforeEach(() => {
		sendNode.mockClear()
		sendReceipt.mockClear()
		upsertMessage.mockReset()
		upsertMessage.mockResolvedValue(undefined)
		mockWsOn.mockClear()
		mockDecryptMessage.mockReset()
	})

	const setup = () => {
		const logger = makeLogger()
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			logger,
			auth: authState as unknown as AuthenticationState
		})
		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as (
			node: BinaryNode
		) => Promise<void>
		return { onMessage, logger }
	}

	it('sends hist_sync receipt ONLY AFTER upsertMessage succeeds', async () => {
		const callOrder: string[] = []
		sendReceipt.mockImplementation(async (_jid, _participant, _ids, type) => {
			callOrder.push(`receipt:${type ?? 'delivery'}`)
		})
		upsertMessage.mockImplementation(async () => {
			callOrder.push('upsertMessage')
		})
		mockDecryptMessage.mockResolvedValue(
			encodePaddedMessage({
				protocolMessage: {
					type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
					historySyncNotification: {
						syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
						chunkOrder: 1
					}
				}
			})
		)

		const { onMessage } = setup()
		await onMessage(makePeerNode('HIST_SYNC_OK'))

		expect(callOrder).toEqual(['receipt:peer_msg', 'upsertMessage', 'receipt:hist_sync'])
		expect(sendReceipt).toHaveBeenNthCalledWith(1, ME_PRIMARY_JID, undefined, ['HIST_SYNC_OK'], 'peer_msg')
		expect(sendReceipt).toHaveBeenNthCalledWith(2, ME_NORMALIZED_JID, undefined, ['HIST_SYNC_OK'], 'hist_sync')
		expect(sendNode).not.toHaveBeenCalled()
	})

	it('does NOT send hist_sync receipt or duplicate NACK when upsertMessage throws, and logs with Pino err key', async () => {
		const upsertErr = new Error('CDN 400 downloading history blob')
		upsertMessage.mockRejectedValue(upsertErr)
		mockDecryptMessage.mockResolvedValue(
			encodePaddedMessage({
				protocolMessage: {
					type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
					historySyncNotification: {
						syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
						chunkOrder: 1
					}
				}
			})
		)

		const { onMessage, logger } = setup()
		await onMessage(makePeerNode('HIST_SYNC_FAIL'))

		// peer_msg acked the stanza, hist_sync was NOT sent because upsertMessage failed
		expect(sendReceipt).toHaveBeenCalledTimes(1)
		expect(sendReceipt).toHaveBeenCalledWith(ME_PRIMARY_JID, undefined, ['HIST_SYNC_FAIL'], 'peer_msg')
		// No duplicate NACK 500 because peer_msg already acked the stanza
		expect(sendNode).not.toHaveBeenCalled()
		// Pino error logging uses `err` key so message + stack are serialized
		expect(logger.error).toHaveBeenCalledWith(
			expect.objectContaining({ err: upsertErr, node: expect.stringContaining('HIST_SYNC_FAIL') }),
			'error in handling message'
		)
	})

	it('does not send hist_sync receipt for non-history peer messages', async () => {
		mockDecryptMessage.mockResolvedValue(
			encodePaddedMessage({
				protocolMessage: {
					type: proto.Message.ProtocolMessage.Type.APP_STATE_SYNC_KEY_SHARE,
					appStateSyncKeyShare: { keys: [] }
				}
			})
		)

		const { onMessage } = setup()
		await onMessage(makePeerNode('PEER_KEY_SHARE'))

		expect(sendReceipt).toHaveBeenCalledTimes(1)
		expect(sendReceipt).toHaveBeenCalledWith(ME_PRIMARY_JID, undefined, ['PEER_KEY_SHARE'], 'peer_msg')
		expect(upsertMessage).toHaveBeenCalledTimes(1)
	})

	it('clean-acks undecryptable category="peer" CIPHERTEXT without sending peer_msg, hist_sync, retry receipt, or calling upsertMessage', async () => {
		mockDecryptMessage.mockRejectedValue(new Error('SessionError: No matching sessions'))

		const { onMessage } = setup()
		await onMessage(makePeerNode('PEER_CIPHERTEXT'))

		// Clean ack with no error attr
		expect(sendNode).toHaveBeenCalledTimes(1)
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id: 'PEER_CIPHERTEXT',
				to: ME_PRIMARY_JID,
				class: 'message',
				type: 'text',
				from: ME_ID
			}
		})
		// Must not send peer_msg / hist_sync / retry receipt and must not upsert broken stub
		expect(sendReceipt).not.toHaveBeenCalled()
		expect(upsertMessage).not.toHaveBeenCalled()
	})
})

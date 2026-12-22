import { jest } from '@jest/globals'
import { deflateSync } from 'zlib'
import { proto } from '../../../WAProto/index.js'
import type {
	AuthenticationCreds,
	BaileysEventEmitter,
	LIDMapping,
	SignalKeyStoreWithTransaction,
	SignalRepositoryWithLIDStore,
	WAMessage
} from '../../Types'
import { WAMessageStubType } from '../../Types'
import { initAuthCreds } from '../../Utils/auth-utils'
import type { ILogger } from '../../Utils/logger'
import processMessage, {
	cleanMessage,
	getChatId,
	parseStubJoinRequestParticipant,
	parseStubParticipant,
	resolveSenderReceiptParticipant
} from '../../Utils/process-message'
import { TC_TOKEN_INDEX_KEY } from '../../Utils/tc-token-utils'

const createBaseMessage = (key: Partial<WAMessage['key']>, message?: Partial<WAMessage['message']>): WAMessage => {
	return {
		key: {
			remoteJid: 'chat@s.whatsapp.net',
			fromMe: false,
			id: 'ABC',
			...key
		},
		message: message || { conversation: 'hello' },
		messageTimestamp: 1675888000
	}
}

describe('cleanMessage', () => {
	const meId = 'me@s.whatsapp.net'
	const meLid = 'me@lid'
	const otherUserId = 'other@s.whatsapp.net'

	describe('JID Normalization', () => {
		it('should correctly normalize a standard phone number JID with a device', () => {
			const message = createBaseMessage({
				remoteJid: '1234567890:15@s.whatsapp.net',
				participant: '9876543210:5@s.whatsapp.net',
				remoteJidAlt: '1234567890:15@s.whatsapp.net',
				participantAlt: '9876543210:5@s.whatsapp.net'
			})

			cleanMessage(message, meId, meLid)

			expect(message.key.remoteJid).toBe('1234567890@s.whatsapp.net')
			expect(message.key.participant).toBe('9876543210@s.whatsapp.net')
			expect(message.key.remoteJidAlt).toBe('1234567890@s.whatsapp.net')
			expect(message.key.participantAlt).toBe('9876543210@s.whatsapp.net')
		})

		it('should not modify a group JID', () => {
			const message = createBaseMessage({
				remoteJid: '123456-7890@g.us'
			})

			cleanMessage(message, meId, meLid)

			expect(message.key.remoteJid).toBe('123456-7890@g.us')
		})

		it('should correctly normalize a LID with a device', () => {
			const message = createBaseMessage({
				participant: '1234567890:12@lid'
			})

			cleanMessage(message, meId, meLid)

			expect(message.key.participant).toBe('1234567890@lid')
		})
	})

	describe('Hosted JID Handling', () => {
		it('should correctly normalize a hosted PN JID back to PN form', () => {
			const hostedJid = '1234567890:99@hosted'
			const message = createBaseMessage({
				remoteJid: hostedJid
			})

			cleanMessage(message, meId, meLid)

			expect(message.key.remoteJid).toBe('1234567890@s.whatsapp.net')
		})

		it('should correctly normalize a hosted LID JID back to LID form', () => {
			const hostedLidJid = '9876543210:99@hosted.lid'
			const message = createBaseMessage({
				participant: hostedLidJid
			})

			cleanMessage(message, meId, meLid)

			expect(message.key.participant).toBe('9876543210@lid')
		})
	})

	describe('Reaction Message Perspective', () => {
		it("should correct the perspective of a reaction to another user's message", () => {
			const message = createBaseMessage(
				{ fromMe: false, participant: otherUserId },
				{
					reactionMessage: {
						key: {
							remoteJid: 'chat@s.whatsapp.net',
							fromMe: false,
							id: 'MSG_THEY_SENT',
							participant: otherUserId
						},
						text: '😂'
					}
				}
			)

			cleanMessage(message, meId, meLid)

			const reactionKey = message.message!.reactionMessage!.key!
			expect(reactionKey.fromMe).toBe(false)
		})

		it('should not modify a reaction on a message I sent from another device', () => {
			const message = createBaseMessage(
				{ fromMe: true },
				{
					reactionMessage: {
						key: { remoteJid: 'chat@s.whatsapp.net', fromMe: true, id: 'MSG_I_SENT' },
						text: '❤️'
					}
				}
			)

			const originalReactionKey = { ...message.message!.reactionMessage!.key! }

			cleanMessage(message, meId, meLid)

			const reactionKey = message.message!.reactionMessage!.key!
			expect(reactionKey).toEqual(originalReactionKey)
		})
	})

	describe('Edge Cases', () => {
		it('should not crash if JIDs are undefined', () => {
			const message = createBaseMessage({
				remoteJid: undefined,
				participant: undefined
			})

			expect(() => cleanMessage(message, meId, meLid)).not.toThrow()
		})

		it('should not crash on an empty message object', () => {
			const message = createBaseMessage({}, {})
			expect(() => cleanMessage(message, meId, meLid)).not.toThrow()
		})

		it('keeps participant undefined on 1:1 DM messages so MessageKey.encode omits protobuf tag 4', () => {
			const dmImplicit = createBaseMessage({
				remoteJid: '1234567890:15@s.whatsapp.net',
				fromMe: false,
				id: 'DM_IMPLICIT'
			})
			const dmExplicitUndefined = createBaseMessage({
				remoteJid: '1234567890:15@s.whatsapp.net',
				participant: undefined,
				fromMe: true,
				id: 'DM_EXPLICIT_UNDEF'
			})

			cleanMessage(dmImplicit, meId, meLid)
			cleanMessage(dmExplicitUndefined, meId, meLid)

			expect(dmImplicit.key.remoteJid).toBe('1234567890@s.whatsapp.net')
			expect(dmImplicit.key.participant).toBeUndefined()
			expect(dmExplicitUndefined.key.participant).toBeUndefined()

			const wireBytes = proto.MessageKey.encode(dmImplicit.key).finish()
			// Protobuf tag 4 (participant, wire type 2) with empty string would encode [0x22, 0x00]
			const decodedWire = proto.MessageKey.decode(wireBytes)
			expect(Object.prototype.hasOwnProperty.call(decodedWire, 'participant')).toBe(false)
		})
	})
})

describe('getChatId', () => {
	it('returns remoteJid for a regular 1:1 chat', () => {
		expect(getChatId({ remoteJid: 'peer@s.whatsapp.net', fromMe: false, id: 'X' })).toBe('peer@s.whatsapp.net')
	})

	it('returns remoteJid for a group chat (broadcast check is false)', () => {
		expect(getChatId({ remoteJid: '120363@g.us', fromMe: false, id: 'X' })).toBe('120363@g.us')
	})

	it('returns remoteJid for status broadcast (status is special-cased to remoteJid)', () => {
		expect(
			getChatId({
				remoteJid: 'status@broadcast',
				participant: 'someone@s.whatsapp.net',
				fromMe: false,
				id: 'X'
			})
		).toBe('status@broadcast')
	})

	it('returns participant for non-status broadcast received from peer', () => {
		expect(
			getChatId({
				remoteJid: '12345@broadcast',
				participant: 'sender@s.whatsapp.net',
				fromMe: false,
				id: 'X'
			})
		).toBe('sender@s.whatsapp.net')
	})

	it('returns remoteJid for non-status broadcast sent by me', () => {
		expect(
			getChatId({
				remoteJid: '12345@broadcast',
				participant: 'me@s.whatsapp.net',
				fromMe: true,
				id: 'X'
			})
		).toBe('12345@broadcast')
	})

	it('throws when remoteJid is missing', () => {
		expect(() => getChatId({ fromMe: false, id: 'X' })).toThrow(/missing remoteJid/)
	})

	it('throws when broadcast key has no participant', () => {
		expect(() => getChatId({ remoteJid: '12345@broadcast', fromMe: false, id: 'X' })).toThrow(/missing participant/)
	})
})

describe('resolveSenderReceiptParticipant', () => {
	it('maps author to companion device when author is bare LID and altJid has device', () => {
		expect(resolveSenderReceiptParticipant('218107197030640@lid', '18324556379:75@s.whatsapp.net')).toBe('218107197030640:75@lid')
	})

	it('preserves author when author already has a device', () => {
		expect(resolveSenderReceiptParticipant('218107197030640:76@lid', '18324556379:75@s.whatsapp.net')).toBe('218107197030640:76@lid')
	})

	it('preserves author when author is a PN JID', () => {
		expect(resolveSenderReceiptParticipant('18324556379@s.whatsapp.net', '18324556379:75@s.whatsapp.net')).toBe('18324556379@s.whatsapp.net')
	})

	it('preserves author when altJid has no device', () => {
		expect(resolveSenderReceiptParticipant('218107197030640@lid', '18324556379@s.whatsapp.net')).toBe('218107197030640@lid')
	})
})

describe('processMessage history sync resilience', () => {
	const ME_ID = '15550001111@s.whatsapp.net'

	const makeLogger = (): ILogger => ({
		level: 'silent',
		child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
		trace: jest.fn(),
		debug: jest.fn(),
		info: jest.fn(),
		warn: jest.fn(),
		error: jest.fn()
	})

	const makeHistorySyncMessage = (
		payload: Uint8Array,
		syncType: proto.HistorySync.HistorySyncType = proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
		id = 'HIST_MSG_1'
	): WAMessage => ({
		key: {
			remoteJid: ME_ID,
			fromMe: true,
			id
		},
		messageTimestamp: 1700000000,
		message: {
			protocolMessage: {
				type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION,
				historySyncNotification: {
					syncType,
					chunkOrder: 1,
					initialHistBootstrapInlinePayload: payload
				}
			}
		}
	})

	const encodeHistorySync = (sync: proto.IHistorySync): Buffer => {
		const encoded = proto.HistorySync.encode(proto.HistorySync.create(sync)).finish()
		return deflateSync(Buffer.from(encoded))
	}

	const makeContext = (overrides?: {
		creds?: Partial<AuthenticationCreds>
		getLIDsForPNs?: ((pns: string[]) => Promise<LIDMapping[] | null>) | null
		getLIDForPN?: (pn: string) => Promise<string | null>
		storeLIDPNMappings?: (pairs: LIDMapping[]) => Promise<LIDMapping[] | void>
		keyStore?: Partial<SignalKeyStoreWithTransaction>
		shouldProcessHistoryMsg?: boolean
	}) => {
		const emittedEvents: Array<{ event: string; data: unknown }> = []
		const ev = {
			emit: jest.fn((event: string, data: unknown) => {
				emittedEvents.push({ event, data })
				return true
			})
		} as unknown as BaileysEventEmitter

		const storedTokens: Record<string, unknown> = {}
		const keyStore = {
			get: jest.fn(async (_type: string, ids: string[]) => {
				const out: Record<string, unknown> = {}
				for (const id of ids) {
					if (id in storedTokens) out[id] = storedTokens[id]
				}

				return out
			}),
			set: jest.fn(async (data: { tctoken?: Record<string, unknown> }) => {
				if (data.tctoken) {
					Object.assign(storedTokens, data.tctoken)
				}
			}),
			isInTransaction: () => false,
			transaction: async <T>(work: () => Promise<T>) => work(),
			...overrides?.keyStore
		} as unknown as SignalKeyStoreWithTransaction

		const getLIDsForPNsMock =
			overrides?.getLIDsForPNs === null
				? undefined
				: jest.fn(overrides?.getLIDsForPNs ?? (async () => null))
		const getLIDForPNMock = jest.fn(overrides?.getLIDForPN ?? (async () => null))
		const storeLIDPNMappingsMock = jest.fn(overrides?.storeLIDPNMappings ?? (async () => []))

		const signalRepository = {
			lidMapping: {
				...(getLIDsForPNsMock ? { getLIDsForPNs: getLIDsForPNsMock } : {}),
				getLIDForPN: getLIDForPNMock,
				storeLIDPNMappings: storeLIDPNMappingsMock
			}
		} as unknown as SignalRepositoryWithLIDStore

		const creds: AuthenticationCreds = {
			...initAuthCreds(),
			me: { id: ME_ID, lid: '111111111111111@lid' },
			...overrides?.creds
		}

		const logger = makeLogger()

		return {
			emittedEvents,
			storedTokens,
			ev,
			keyStore,
			signalRepository,
			getLIDsForPNsMock,
			getLIDForPNMock,
			storeLIDPNMappingsMock,
			creds,
			logger,
			ctx: {
				shouldProcessHistoryMsg: overrides?.shouldProcessHistoryMsg ?? true,
				ev,
				creds,
				signalRepository,
				keyStore,
				logger,
				options: {},
				getMessage: async () => undefined
			}
		}
	}

	it('resolves PN tcToken chats in-memory from lidPnMappings and chat.lidJid/accountLid with 0 LID lookup calls even when storeLIDPNMappings fails', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			phoneNumberToLidMappings: [
				{
					pnJid: '15551112222@s.whatsapp.net',
					lidJid: '222000111@lid'
				}
			],
			conversations: [
				{
					id: '15551112222@s.whatsapp.net',
					tcToken: Buffer.from([1, 2, 3]),
					tcTokenTimestamp: 1700000100
				},
				{
					id: '15553334444@s.whatsapp.net',
					lidJid: '444000333@lid',
					tcToken: Buffer.from([4, 5, 6]),
					tcTokenTimestamp: 1700000200
				},
				{
					id: '15555556666@s.whatsapp.net',
					accountLid: '666000555@lid',
					tcToken: Buffer.from([7, 8, 9]),
					tcTokenTimestamp: 1700000300
				},
				{
					id: '777000888@lid',
					tcToken: Buffer.from([10, 11, 12]),
					tcTokenTimestamp: 1700000400
				}
			]
		})

		const { ctx, emittedEvents, storedTokens, getLIDsForPNsMock, getLIDForPNMock, storeLIDPNMappingsMock, logger } =
			makeContext({
				storeLIDPNMappings: async () => {
					throw new Error('ECACHEFULL: cache max keys amount exceeded')
				},
				getLIDsForPNs: async () => {
					throw new Error('should not be called when mappings are in history payload')
				},
				getLIDForPN: async () => {
					throw new Error('should not be called when mappings are in history payload')
				}
			})

		await expect(processMessage(makeHistorySyncMessage(payload), ctx)).resolves.toBeUndefined()

		// storeLIDPNMappings failed and logged warning, but did not trigger any fallback LID lookups
		expect(storeLIDPNMappingsMock).toHaveBeenCalledTimes(1)
		expect(logger.warn).toHaveBeenCalledWith(
			expect.objectContaining({ err: expect.any(Error) }),
			'failed to store LID-PN mappings from history sync'
		)
		expect(getLIDsForPNsMock).not.toHaveBeenCalled()
		expect(getLIDForPNMock).not.toHaveBeenCalled()

		// All 4 tokens were resolved in-memory to @lid and persisted
		expect(storedTokens['222000111@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([1, 2, 3]), timestamp: '1700000100' })
		)
		expect(storedTokens['444000333@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([4, 5, 6]), timestamp: '1700000200' })
		)
		expect(storedTokens['666000555@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([7, 8, 9]), timestamp: '1700000300' })
		)
		expect(storedTokens['777000888@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([10, 11, 12]), timestamp: '1700000400' })
		)
		expect(storedTokens[TC_TOKEN_INDEX_KEY]).toBeDefined()

		// messaging-history.set emitted BEFORE creds.update(processedHistoryMessages)
		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
		expect((emittedEvents[0]!.data as { chats: unknown[]; isLatest: boolean }).chats).toHaveLength(4)
		expect((emittedEvents[0]!.data as { isLatest: boolean }).isLatest).toBe(true)
	})

	it('batches unresolved PN tcToken lookups into a single getLIDsForPNs call', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			phoneNumberToLidMappings: [
				{
					pnJid: '15550000001@s.whatsapp.net',
					lidJid: '100000001@lid'
				}
			],
			conversations: [
				{
					id: '15550000001@s.whatsapp.net',
					tcToken: Buffer.from([1]),
					tcTokenTimestamp: 1700000100
				},
				{
					id: '15550000002@s.whatsapp.net',
					tcToken: Buffer.from([2]),
					tcTokenTimestamp: 1700000200
				},
				{
					id: '15550000003@s.whatsapp.net',
					tcToken: Buffer.from([3]),
					tcTokenTimestamp: 1700000300
				},
				{
					id: '400000004@lid',
					tcToken: Buffer.from([4]),
					tcTokenTimestamp: 1700000400
				}
			]
		})

		const { ctx, emittedEvents, storedTokens, getLIDsForPNsMock, getLIDForPNMock } = makeContext({
			getLIDsForPNs: async pns =>
				pns.includes('15550000002@s.whatsapp.net')
					? [{ pn: '15550000002@s.whatsapp.net', lid: '200000002@lid' }]
					: null
		})

		await expect(processMessage(makeHistorySyncMessage(payload), ctx)).resolves.toBeUndefined()

		// Single batched call containing ONLY the unresolved PNs
		expect(getLIDsForPNsMock).toHaveBeenCalledTimes(1)
		expect(getLIDsForPNsMock).toHaveBeenCalledWith(['15550000002@s.whatsapp.net', '15550000003@s.whatsapp.net'])
		expect(getLIDForPNMock).not.toHaveBeenCalled()

		expect(storedTokens['100000001@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([1]), timestamp: '1700000100' })
		)
		expect(storedTokens['200000002@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([2]), timestamp: '1700000200' })
		)
		// Clean miss (no error) falls back to storing under PN JID
		expect(storedTokens['15550000003@s.whatsapp.net']).toEqual(
			expect.objectContaining({ token: Buffer.from([3]), timestamp: '1700000300' })
		)
		expect(storedTokens['400000004@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([4]), timestamp: '1700000400' })
		)
		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
	})

	it('calls getLIDsForPNs at most once on batch failure, logs warn, skips unresolved PNs, persists resolved tokens, and emits messaging-history.set', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			phoneNumberToLidMappings: [
				{
					pnJid: '15551110000@s.whatsapp.net',
					lidJid: '111000000@lid'
				}
			],
			conversations: [
				{
					id: '15551110000@s.whatsapp.net',
					tcToken: Buffer.from([1, 1]),
					tcTokenTimestamp: 1700000100
				},
				{
					id: '15551112222@s.whatsapp.net',
					tcToken: Buffer.from([2, 2]),
					tcTokenTimestamp: 1700000200
				},
				{
					id: '15553334444@s.whatsapp.net',
					tcToken: Buffer.from([3, 3]),
					tcTokenTimestamp: 1700000300
				},
				{
					id: '15555556666@s.whatsapp.net',
					tcToken: Buffer.from([4, 4]),
					tcTokenTimestamp: 1700000400
				},
				{
					id: '222222222222222@lid',
					tcToken: Buffer.from([5, 5]),
					tcTokenTimestamp: 1700000500
				}
			]
		})

		const { ctx, emittedEvents, storedTokens, getLIDsForPNsMock, getLIDForPNMock, logger } = makeContext({
			getLIDsForPNs: async () => {
				throw new Error('ECACHEFULL: cache max keys amount exceeded')
			}
		})

		await expect(processMessage(makeHistorySyncMessage(payload), ctx)).resolves.toBeUndefined()

		// At most ONE batched call even with 3 unresolved PN chats; never falls back to per-chat getLIDForPN
		expect(getLIDsForPNsMock).toHaveBeenCalledTimes(1)
		expect(getLIDsForPNsMock).toHaveBeenCalledWith([
			'15551112222@s.whatsapp.net',
			'15553334444@s.whatsapp.net',
			'15555556666@s.whatsapp.net'
		])
		expect(getLIDForPNMock).not.toHaveBeenCalled()

		expect(logger.warn).toHaveBeenCalledWith(
			expect.objectContaining({
				err: expect.any(Error),
				count: 3
			}),
			'failed to resolve tctoken jids from history sync'
		)

		// Unresolved PNs are skipped on batch throw
		expect(storedTokens['15551112222@s.whatsapp.net']).toBeUndefined()
		expect(storedTokens['15553334444@s.whatsapp.net']).toBeUndefined()
		expect(storedTokens['15555556666@s.whatsapp.net']).toBeUndefined()

		// Already-resolved tokens (via lidPnMappings and native @lid) are still persisted
		expect(storedTokens['111000000@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([1, 1]), timestamp: '1700000100' })
		)
		expect(storedTokens['222222222222222@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([5, 5]), timestamp: '1700000500' })
		)
		expect(storedTokens[TC_TOKEN_INDEX_KEY]).toBeDefined()

		// messaging-history.set emitted immediately BEFORE creds.update(processedHistoryMessages)
		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
		expect((emittedEvents[0]!.data as { chats: unknown[]; isLatest: boolean }).chats).toHaveLength(5)
		expect((emittedEvents[0]!.data as { isLatest: boolean }).isLatest).toBe(true)
	})

	it('circuit-breaks fallback getLIDForPN lookup after first error when getLIDsForPNs is absent on lightweight mocks', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			conversations: [
				{
					id: '15551112222@s.whatsapp.net',
					tcToken: Buffer.from([1, 2, 3]),
					tcTokenTimestamp: 1700000100
				},
				{
					id: '15553334444@s.whatsapp.net',
					tcToken: Buffer.from([4, 5, 6]),
					tcTokenTimestamp: 1700000200
				},
				{
					id: '222222222222222@lid',
					tcToken: Buffer.from([7, 8, 9]),
					tcTokenTimestamp: 1700000300
				}
			]
		})

		const { ctx, emittedEvents, storedTokens, getLIDForPNMock, logger } = makeContext({
			getLIDsForPNs: null,
			getLIDForPN: async () => {
				throw new Error('ECACHEFULL: cache max keys amount exceeded')
			}
		})

		await expect(processMessage(makeHistorySyncMessage(payload), ctx)).resolves.toBeUndefined()

		// Aborted after the first failure rather than looping over every remaining unresolved PN
		expect(getLIDForPNMock).toHaveBeenCalledTimes(1)
		expect(logger.warn).toHaveBeenCalledWith(
			expect.objectContaining({
				err: expect.any(Error),
				chatId: '15551112222@s.whatsapp.net',
				skippedRemaining: 2
			}),
			'failed to resolve tctoken jid from history sync'
		)

		expect(storedTokens['15551112222@s.whatsapp.net']).toBeUndefined()
		expect(storedTokens['15553334444@s.whatsapp.net']).toBeUndefined()
		expect(storedTokens['222222222222222@lid']).toEqual(
			expect.objectContaining({ token: Buffer.from([7, 8, 9]), timestamp: '1700000300' })
		)
		expect(storedTokens[TC_TOKEN_INDEX_KEY]).toBeDefined()
		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
	})

	it('isolates keyStore.get failure in storeTcTokensFromHistorySync without aborting messaging-history.set', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			conversations: [
				{
					id: '222222222222222@lid',
					tcToken: Buffer.from([7, 8, 9]),
					tcTokenTimestamp: 1700000300
				}
			]
		})

		const { ctx, emittedEvents, logger } = makeContext({
			keyStore: {
				get: jest.fn(async () => {
					throw new Error('storage read error')
				})
			}
		})

		await expect(processMessage(makeHistorySyncMessage(payload), ctx)).resolves.toBeUndefined()
		expect(logger.warn).toHaveBeenCalledWith(
			expect.objectContaining({ err: expect.any(Error) }),
			'failed to store tctokens from history sync'
		)
		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
	})

	it('does NOT emit creds.update (processedHistoryMessages) when downloadAndProcessHistorySyncNotification throws', async () => {
		// Corrupt zlib bytes cause inflate to throw inside downloadAndProcessHistorySyncNotification
		const corruptPayload = Buffer.from([0xde, 0xad, 0xbe, 0xef])
		const { ctx, emittedEvents } = makeContext()

		await expect(processMessage(makeHistorySyncMessage(corruptPayload), ctx)).rejects.toThrow()
		expect(emittedEvents).toEqual([])
	})

	it('emits messaging-history.set before creds.update (processedHistoryMessages) on success', async () => {
		const payload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP,
			conversations: [{ id: '15559990000@s.whatsapp.net' }]
		})
		const msg = makeHistorySyncMessage(payload, proto.HistorySync.HistorySyncType.INITIAL_BOOTSTRAP, 'HIST_OK')
		const { ctx, emittedEvents } = makeContext()

		await processMessage(msg, ctx)

		expect(emittedEvents.map(e => e.event)).toEqual(['messaging-history.set', 'creds.update'])
		expect(emittedEvents[1]!.data).toEqual({
			processedHistoryMessages: [{ key: msg.key, messageTimestamp: msg.messageTimestamp }]
		})
	})

	it('does not emit processedHistoryMessages for ON_DEMAND sync or when shouldProcessHistoryMsg is false', async () => {
		const onDemandPayload = encodeHistorySync({
			syncType: proto.HistorySync.HistorySyncType.ON_DEMAND,
			conversations: [{ id: '15559990000@s.whatsapp.net' }]
		})
		const { ctx: onDemandCtx, emittedEvents: onDemandEvents } = makeContext()
		await processMessage(
			makeHistorySyncMessage(onDemandPayload, proto.HistorySync.HistorySyncType.ON_DEMAND, 'HIST_OD'),
			onDemandCtx
		)
		expect(onDemandEvents.map(e => e.event)).toEqual(['messaging-history.set'])
		expect((onDemandEvents[0]!.data as { isLatest?: boolean }).isLatest).toBeUndefined()

		const { ctx: skipCtx, emittedEvents: skipEvents } = makeContext({ shouldProcessHistoryMsg: false })
		await processMessage(makeHistorySyncMessage(onDemandPayload), skipCtx)
		expect(skipEvents).toEqual([])
	})
})

describe('parseStubParticipant & GROUP_PARTICIPANT_* stub resilience', () => {
	const makeStubContext = () => {
		const emittedEvents: Array<{ event: string; data: unknown }> = []
		const ev = {
			emit: jest.fn((event: string, data: unknown) => {
				emittedEvents.push({ event, data })
				return true
			})
		} as unknown as BaileysEventEmitter

		const creds: AuthenticationCreds = {
			...initAuthCreds(),
			me: { id: '447700900001@s.whatsapp.net', lid: '111111111111111@lid' }
		}

		const keyStore = {
			get: jest.fn(async () => ({})),
			set: jest.fn(async () => undefined),
			isInTransaction: () => false,
			transaction: async <T>(work: () => Promise<T>) => work()
		} as unknown as SignalKeyStoreWithTransaction

		const signalRepository = {
			lidMapping: {
				getLIDForPN: jest.fn(async () => null),
				getPNForLID: jest.fn(async () => null),
				storeLIDPNMappings: jest.fn(async () => [])
			}
		} as unknown as SignalRepositoryWithLIDStore

		return {
			emittedEvents,
			ctx: {
				shouldProcessHistoryMsg: false,
				ev,
				creds,
				signalRepository,
				keyStore,
				options: {},
				getMessage: async () => undefined
			}
		}
	}

	it('parses JSON-serialized GroupParticipant objects and raw LID/PN JID strings while ignoring malformed/empty entries', () => {
		expect(
			parseStubParticipant(
				JSON.stringify({
					id: '123456789012345@lid',
					phoneNumber: '447700900123@s.whatsapp.net',
					admin: 'admin'
				})
			)
		).toEqual({
			id: '123456789012345@lid',
			phoneNumber: '447700900123@s.whatsapp.net',
			admin: 'admin'
		})

		// Exact 15-digit @lid string that previously triggered JSON.parse SyntaxError at position 15
		expect(parseStubParticipant('123456789012345@lid')).toEqual({ id: '123456789012345@lid' })
		expect(parseStubParticipant('447700900123@s.whatsapp.net')).toEqual({ id: '447700900123@s.whatsapp.net' })
		expect(parseStubParticipant(JSON.stringify('447700900123@s.whatsapp.net'))).toEqual({
			id: '447700900123@s.whatsapp.net'
		})

		// Malformed & empty inputs return undefined safely without throwing
		for (const invalid of [
			'',
			'   ',
			'{malformed-json',
			'{}',
			'[1, 2, 3]',
			'not-a-jid',
			'@lid',
			'12345@',
			'12345@lid@extra',
			'has space@lid',
			null as unknown as string,
			undefined as unknown as string
		]) {
			expect(parseStubParticipant(invalid)).toBeUndefined()
		}
	})

	it('processes GROUP_PARTICIPANT_CHANGE_NUMBER with JSON GroupParticipant objects without throwing', async () => {
		const { ctx, emittedEvents } = makeStubContext()
		const msg: WAMessage = {
			key: {
				remoteJid: '120363012345678901@g.us',
				fromMe: false,
				id: 'STUB_MODIFY_JSON',
				participant: '999888777666555@lid',
				participantAlt: '447700900999@s.whatsapp.net'
			},
			messageTimestamp: 1700000100,
			messageStubType: WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER,
			messageStubParameters: [
				JSON.stringify({
					id: '123456789012345@lid',
					phoneNumber: '447700900123@s.whatsapp.net',
					admin: null
				})
			]
		}

		await expect(processMessage(msg, ctx)).resolves.toBeUndefined()

		const participantEvent = emittedEvents.find(e => e.event === 'group-participants.update')
		expect(participantEvent).toBeDefined()
		expect(participantEvent?.data).toEqual(
			expect.objectContaining({
				id: '120363012345678901@g.us',
				action: 'modify',
				participants: [
					{
						id: '123456789012345@lid',
						phoneNumber: '447700900123@s.whatsapp.net',
						admin: null
					}
				]
			})
		)
	})

	it('processes GROUP_PARTICIPANT_CHANGE_NUMBER with raw 15-digit @lid JID strings without SyntaxError at position 15', async () => {
		const { ctx, emittedEvents } = makeStubContext()
		const msg: WAMessage = {
			key: {
				remoteJid: '120363012345678901@g.us',
				fromMe: false,
				id: 'STUB_MODIFY_RAW_LID',
				participant: '999888777666555@lid'
			},
			messageTimestamp: 1700000101,
			messageStubType: WAMessageStubType.GROUP_PARTICIPANT_CHANGE_NUMBER,
			messageStubParameters: ['123456789012345@lid', '447700900123@s.whatsapp.net', '', '{bad-json']
		}

		await expect(processMessage(msg, ctx)).resolves.toBeUndefined()

		const participantEvent = emittedEvents.find(e => e.event === 'group-participants.update')
		expect(participantEvent).toBeDefined()
		expect(participantEvent?.data).toEqual(
			expect.objectContaining({
				id: '120363012345678901@g.us',
				action: 'modify',
				participants: [{ id: '123456789012345@lid' }, { id: '447700900123@s.whatsapp.net' }]
			})
		)
	})

	it.each([
		[WAMessageStubType.GROUP_PARTICIPANT_ADD, 'add'],
		[WAMessageStubType.GROUP_PARTICIPANT_INVITE, 'add'],
		[WAMessageStubType.GROUP_PARTICIPANT_ADD_REQUEST_JOIN, 'add'],
		[WAMessageStubType.GROUP_PARTICIPANT_REMOVE, 'remove'],
		[WAMessageStubType.GROUP_PARTICIPANT_LEAVE, 'remove'],
		[WAMessageStubType.GROUP_PARTICIPANT_PROMOTE, 'promote'],
		[WAMessageStubType.GROUP_PARTICIPANT_DEMOTE, 'demote']
	] as const)('handles history-sync raw JIDs and mixed JSON across stubType %s -> action %s', async (stubType, expectedAction) => {
		const { ctx, emittedEvents } = makeStubContext()
		const msg: WAMessage = {
			key: {
				remoteJid: '120363012345678901@g.us',
				fromMe: false,
				id: `STUB_${stubType}`,
				participant: '999888777666555@lid'
			},
			messageTimestamp: 1700000102,
			messageStubType: stubType,
			messageStubParameters: [
				'123456789012345@lid',
				JSON.stringify({ id: '447700900123@s.whatsapp.net', admin: 'admin' }),
				'',
				'not_a_jid'
			]
		}

		await expect(processMessage(msg, ctx)).resolves.toBeUndefined()

		const participantEvent = emittedEvents.find(e => e.event === 'group-participants.update')
		expect(participantEvent?.data).toEqual(
			expect.objectContaining({
				action: expectedAction,
				participants: [
					{ id: '123456789012345@lid' },
					{ id: '447700900123@s.whatsapp.net', admin: 'admin' }
				]
			})
		)
	})

	it('parses GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD JSON, raw LID/PN JIDs, and safely ignores malformed/empty parameters', async () => {
		expect(
			parseStubJoinRequestParticipant(
				JSON.stringify({ lid: '123456789012345@lid', pn: '447700900123@s.whatsapp.net' })
			)
		).toEqual({
			lid: '123456789012345@lid',
			pn: '447700900123@s.whatsapp.net'
		})
		expect(parseStubJoinRequestParticipant('123456789012345@lid')).toEqual({
			lid: '123456789012345@lid'
		})
		expect(parseStubJoinRequestParticipant('447700900123@s.whatsapp.net')).toEqual({
			lid: '447700900123@s.whatsapp.net',
			pn: '447700900123@s.whatsapp.net'
		})
		for (const invalid of [null, undefined, '', '   ', '{malformed', '{}', 'not-a-jid', '120363012@g.us']) {
			expect(parseStubJoinRequestParticipant(invalid)).toBeUndefined()
		}

		// 1) JSON { lid, pn }
		const jsonRun = makeStubContext()
		await expect(
			processMessage(
				{
					key: {
						remoteJid: '120363012345678901@g.us',
						fromMe: false,
						id: 'JOIN_REQ_JSON',
						participant: '999888777666555@lid',
						participantAlt: '447700900999@s.whatsapp.net'
					},
					messageTimestamp: 1700000200,
					messageStubType: WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD,
					messageStubParameters: [
						JSON.stringify({ lid: '123456789012345@lid', pn: '447700900123@s.whatsapp.net' }),
						'created',
						'non_admin_add'
					]
				},
				jsonRun.ctx
			)
		).resolves.toBeUndefined()

		expect(jsonRun.emittedEvents.find(e => e.event === 'group.join-request')?.data).toEqual(
			expect.objectContaining({
				id: '120363012345678901@g.us',
				participant: '123456789012345@lid',
				participantPn: '447700900123@s.whatsapp.net',
				action: 'created',
				method: 'non_admin_add'
			})
		)

		// 2) Raw 15-digit @lid JID string
		const rawLidRun = makeStubContext()
		await expect(
			processMessage(
				{
					key: {
						remoteJid: '120363012345678901@g.us',
						fromMe: false,
						id: 'JOIN_REQ_RAW_LID',
						participant: '999888777666555@lid'
					},
					messageTimestamp: 1700000201,
					messageStubType: WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD,
					messageStubParameters: ['123456789012345@lid', 'created', 'invite_link']
				},
				rawLidRun.ctx
			)
		).resolves.toBeUndefined()

		expect(rawLidRun.emittedEvents.find(e => e.event === 'group.join-request')?.data).toEqual(
			expect.objectContaining({
				id: '120363012345678901@g.us',
				participant: '123456789012345@lid',
				participantPn: undefined,
				action: 'created',
				method: 'invite_link'
			})
		)

		// 3) Malformed / empty / missing stub parameters do not throw or emit undefined participant
		for (const badParams of [undefined, [], [''], ['{bad-json', 'created']]) {
			const badRun = makeStubContext()
			await expect(
				processMessage(
					{
						key: {
							remoteJid: '120363012345678901@g.us',
							fromMe: false,
							id: 'JOIN_REQ_BAD',
							participant: '999888777666555@lid'
						},
						messageTimestamp: 1700000202,
						messageStubType: WAMessageStubType.GROUP_MEMBERSHIP_JOIN_APPROVAL_REQUEST_NON_ADMIN_ADD,
						messageStubParameters: badParams as string[] | undefined
					},
					badRun.ctx
				)
			).resolves.toBeUndefined()
			expect(badRun.emittedEvents.find(e => e.event === 'group.join-request')).toBeUndefined()
		}
	})
})

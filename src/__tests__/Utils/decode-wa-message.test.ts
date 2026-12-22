import { Boom } from '@hapi/boom'
import { jest } from '@jest/globals'
import { randomBytes } from 'crypto'
import { proto } from '../../../WAProto/index.js'
import type { SignalRepositoryWithLIDStore } from '../../Types/Signal'
import { decodeMessageNode, decryptMessageNode, extractAddressingContext } from '../../Utils/decode-wa-message'
import type { ILogger } from '../../Utils/logger'
import type { BinaryNode } from '../../WABinary'

const ME_ID = '5511999999999@s.whatsapp.net'
const ME_LID = '111111111111111@lid'
const PEER_ID = '5511888888888@s.whatsapp.net'
const GROUP_ID = '120363000000000000@g.us'

const message = (attrs: Record<string, string>): BinaryNode => ({
	tag: 'message',
	attrs: { t: '1700000000', ...attrs },
	content: []
})

const captureThrow = (fn: () => unknown): unknown => {
	try {
		fn()
	} catch (err) {
		return err
	}

	throw new Error('expected function to throw')
}

describe('decodeMessageNode', () => {
	describe('validation', () => {
		it('throws Boom when stanza has no id attribute', () => {
			const stanza = message({ from: PEER_ID })
			const err = captureThrow(() => decodeMessageNode(stanza, ME_ID, ME_LID))
			expect(err).toBeInstanceOf(Boom)
			expect((err as Error).message).toMatch(/missing id/)
		})

		it('throws Boom when stanza has no from attribute', () => {
			const stanza = message({ id: 'MSG_1' })
			const err = captureThrow(() => decodeMessageNode(stanza, ME_ID, ME_LID))
			expect(err).toBeInstanceOf(Boom)
			expect((err as Error).message).toMatch(/missing from/)
		})

		it('throws Boom for an unknown jid type', () => {
			const stanza = message({ id: 'MSG_1', from: 'unknown@server' })
			expect(() => decodeMessageNode(stanza, ME_ID, ME_LID)).toThrow(/Unknown message type/)
		})

		it('throws Boom for group message without participant', () => {
			const stanza = message({ id: 'MSG_1', from: GROUP_ID })
			expect(() => decodeMessageNode(stanza, ME_ID, ME_LID)).toThrow(/No participant/)
		})
	})

	describe('happy paths', () => {
		it('decodes a 1:1 incoming chat message', () => {
			const stanza = message({ id: 'MSG_1', from: PEER_ID })
			const result = decodeMessageNode(stanza, ME_ID, ME_LID)

			expect(result.fullMessage.key.id).toBe('MSG_1')
			expect(result.fullMessage.key.remoteJid).toBe(PEER_ID)
			expect(result.fullMessage.key.fromMe).toBeFalsy()
			expect(result.author).toBe(PEER_ID)
		})

		it('decodes an outgoing chat message (recipient set, from = me)', () => {
			const stanza = message({ id: 'MSG_2', from: ME_ID, recipient: PEER_ID })
			const result = decodeMessageNode(stanza, ME_ID, ME_LID)

			expect(result.fullMessage.key.fromMe).toBe(true)
			expect(result.fullMessage.key.remoteJid).toBe(PEER_ID)
		})

		it('rejects a recipient-tagged message that is not from me', () => {
			const stanza = message({ id: 'MSG_3', from: PEER_ID, recipient: ME_ID })
			expect(() => decodeMessageNode(stanza, ME_ID, ME_LID)).toThrow(/not from me/)
		})

		it('decodes a group message', () => {
			const stanza = message({ id: 'MSG_G', from: GROUP_ID, participant: PEER_ID })
			const result = decodeMessageNode(stanza, ME_ID, ME_LID)

			expect(result.fullMessage.key.remoteJid).toBe(GROUP_ID)
			expect(result.fullMessage.key.participant).toBe(PEER_ID)
			expect(result.author).toBe(PEER_ID)
		})
	})

	describe('remoteJidAlt on outgoing 1:1 DMs (Caveat #3)', () => {
		const PEER_LID = '222222222222222@lid'

		it('resolves recipient_pn and peer_recipient_pn on LID-addressed outgoing 1:1 DMs without leaking sender_pn', () => {
			const withRecipientPn = message({
				id: 'OUT_LID_1',
				from: '111111111111111:1@lid',
				sender_pn: '5511999999999:1@s.whatsapp.net',
				recipient: PEER_LID,
				recipient_pn: PEER_ID
			})
			expect(extractAddressingContext(withRecipientPn).recipientAlt).toBe(PEER_ID)
			const res1 = decodeMessageNode(withRecipientPn, ME_ID, ME_LID)
			expect(res1.fullMessage.key.fromMe).toBe(true)
			expect(res1.fullMessage.key.remoteJid).toBe(PEER_LID)
			expect(res1.fullMessage.key.remoteJidAlt).toBe(PEER_ID)

			const withPeerRecipientPn = message({
				id: 'OUT_LID_2',
				from: '111111111111111:1@lid',
				sender_pn: '5511999999999:1@s.whatsapp.net',
				recipient: PEER_LID,
				peer_recipient_pn: PEER_ID
			})
			expect(decodeMessageNode(withPeerRecipientPn, ME_ID, ME_LID).fullMessage.key.remoteJidAlt).toBe(PEER_ID)

			const withoutRecipientAlt = message({
				id: 'OUT_LID_3',
				from: '111111111111111:1@lid',
				sender_pn: '5511999999999:1@s.whatsapp.net',
				recipient: PEER_LID
			})
			expect(decodeMessageNode(withoutRecipientAlt, ME_ID, ME_LID).fullMessage.key.remoteJidAlt).toBeUndefined()
		})

		it('resolves recipient_lid and peer_recipient_lid on PN-addressed outgoing 1:1 DMs and keeps senderAlt for incoming/MetaAI', () => {
			const outPn = message({
				id: 'OUT_PN_1',
				from: ME_ID,
				sender_lid: ME_LID,
				recipient: PEER_ID,
				peer_recipient_lid: PEER_LID
			})
			const outRes = decodeMessageNode(outPn, ME_ID, ME_LID)
			expect(outRes.fullMessage.key.remoteJid).toBe(PEER_ID)
			expect(outRes.fullMessage.key.remoteJidAlt).toBe(PEER_LID)

			const inLid = message({ id: 'IN_LID_1', from: PEER_LID, sender_pn: PEER_ID })
			expect(decodeMessageNode(inLid, ME_ID, ME_LID).fullMessage.key.remoteJidAlt).toBe(PEER_ID)

			const metaAi = message({
				id: 'META_AI_1',
				from: ME_ID,
				sender_lid: ME_LID,
				recipient: '867051314767696@bot',
				recipient_lid: '999999999999999@lid'
			})
			const metaRes = decodeMessageNode(metaAi, ME_ID, ME_LID)
			expect(metaRes.fullMessage.key.remoteJid).toBe(ME_ID)
			expect(metaRes.fullMessage.key.remoteJidAlt).toBe(ME_LID)
		})
	})
})

describe('decryptMessageNode deviceSentMessage messageContextInfo merge (Caveat #4)', () => {
	const makeStubRepoAndLogger = () => {
		const repository = {
			lidMapping: {
				getLIDForPN: jest.fn(async () => null),
				storeLIDPNMappings: jest.fn(async () => [])
			},
			migrateSession: jest.fn(async () => undefined)
		} as unknown as SignalRepositoryWithLIDStore
		const logger: ILogger = {
			level: 'silent',
			child: jest.fn().mockReturnThis() as unknown as ILogger['child'],
			trace: jest.fn(),
			debug: jest.fn(),
			info: jest.fn(),
			warn: jest.fn(),
			error: jest.fn()
		}
		return { repository, logger }
	}

	const makePlaintextDeviceSentStanza = (payload: proto.IMessage): BinaryNode => ({
		tag: 'message',
		attrs: { id: 'DSM_1', from: ME_LID, recipient: '222222222222222@lid', t: '1700000000' },
		content: [{ tag: 'plaintext', attrs: {}, content: proto.Message.encode(payload).finish() }]
	})

	it('promotes outer messageContextInfo.messageSecret when inner deviceSentMessage lacks or has empty messageSecret', async () => {
		const outerSecret = randomBytes(32)
		const { repository, logger } = makeStubRepoAndLogger()

		const noInnerCtx = decryptMessageNode(
			makePlaintextDeviceSentStanza({
				messageContextInfo: { messageSecret: outerSecret },
				deviceSentMessage: { destinationJid: PEER_ID, message: { conversation: 'self dm 1' } }
			}),
			ME_ID,
			ME_LID,
			repository,
			logger
		)
		await noInnerCtx.decrypt()
		expect(noInnerCtx.fullMessage.message?.conversation).toBe('self dm 1')
		expect(Buffer.from(noInnerCtx.fullMessage.message?.messageContextInfo?.messageSecret || [])).toEqual(outerSecret)

		const emptyInnerSecret = decryptMessageNode(
			makePlaintextDeviceSentStanza({
				messageContextInfo: { messageSecret: outerSecret },
				deviceSentMessage: {
					destinationJid: PEER_ID,
					message: {
						conversation: 'self dm 2',
						messageContextInfo: { deviceListMetadataVersion: 2, messageSecret: new Uint8Array(0) }
					}
				}
			}),
			ME_ID,
			ME_LID,
			repository,
			logger
		)
		await emptyInnerSecret.decrypt()
		expect(emptyInnerSecret.fullMessage.message?.conversation).toBe('self dm 2')
		expect(emptyInnerSecret.fullMessage.message?.messageContextInfo?.deviceListMetadataVersion).toBe(2)
		expect(Buffer.from(emptyInnerSecret.fullMessage.message?.messageContextInfo?.messageSecret || [])).toEqual(
			outerSecret
		)
	})

	it('never overwrites a valid non-empty inner messageSecret with outer empty or different messageSecret', async () => {
		const innerSecret = randomBytes(32)
		const outerSecret = randomBytes(32)
		const { repository, logger } = makeStubRepoAndLogger()

		for (const outerCtx of [{ messageSecret: new Uint8Array(0) }, { messageSecret: outerSecret }, undefined]) {
			const node = decryptMessageNode(
				makePlaintextDeviceSentStanza({
					...(outerCtx ? { messageContextInfo: outerCtx } : {}),
					deviceSentMessage: {
						destinationJid: PEER_ID,
						message: {
							conversation: 'preserve inner',
							messageContextInfo: { deviceListMetadataVersion: 2, messageSecret: innerSecret }
						}
					}
				}),
				ME_ID,
				ME_LID,
				repository,
				logger
			)
			await node.decrypt()
			expect(node.fullMessage.message?.messageContextInfo?.deviceListMetadataVersion).toBe(2)
			expect(Buffer.from(node.fullMessage.message?.messageContextInfo?.messageSecret || [])).toEqual(innerSecret)
		}
	})
})

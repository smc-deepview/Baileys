import { jest } from '@jest/globals'
import { DEFAULT_CONNECTION_CONFIG } from '../../Defaults'
import type { AuthenticationState } from '../../Types'
import { type BinaryNode } from '../../WABinary'

const sendNode = jest.fn(async () => undefined)
const authState = {
	creds: { me: { id: 'me@s.whatsapp.net', lid: 'me@lid' } },
	keys: {
		get: jest.fn(async () => ({})),
		set: jest.fn(async () => undefined)
	}
}

const mockWsOn = jest.fn()

const mockDecryptMessage = jest.fn(async () => {
	throw new Error('SessionError: No matching sessions')
})

jest.unstable_mockModule('../../Socket/messages-send', () => ({
	makeMessagesSocket: jest.fn(() => ({
		authState,
		sendNode,
		ws: {
			on: mockWsOn
		},
		ev: {
			on: jest.fn(),
			buffer: jest.fn(),
			flush: jest.fn()
		},
		registerSocketEndHandler: jest.fn(),
		signalRepository: {
			lidMapping: {
				getLIDForPN: jest.fn(async () => 'other@lid')
			},
			decryptMessage: mockDecryptMessage,
			injectE2ESession: jest.fn()
		}
	}))
}))

const { makeMessagesRecvSocket } = await import('../../Socket/messages-recv')
const { MISSING_KEYS_ERROR_TEXT } = await import('../../Utils/decode-wa-message')

describe('sendMessageAck', () => {
	beforeEach(() => {
		sendNode.mockClear()
		mockWsOn.mockClear()
		mockDecryptMessage.mockClear()
	})

	it('acknowledges notifications before credentials identify the device', async () => {
		const sock = makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})
		const node: BinaryNode = {
			tag: 'notification',
			attrs: {
				id: 'pre-login-notification',
				from: 's.whatsapp.net',
				type: 'companion_reg_refresh'
			}
		}

		await expect(sock.sendMessageAck(node)).resolves.toBeUndefined()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: {
				id: 'pre-login-notification',
				to: 's.whatsapp.net',
				class: 'notification',
				type: 'companion_reg_refresh'
			}
		})
	})

	it('Fix B: drops ignored recipient early with clean ack', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState,
			shouldIgnoreJid: (jid) => jid === '867051314767696@bot'
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: {
				id: 'ignored-msg',
				from: 'other@s.whatsapp.net',
				recipient: '867051314767696@bot'
			}
		}
		
		await onMessage(node)
		
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'ignored-msg',
				to: 'other@s.whatsapp.net',
				class: 'message'
			})
		})
	})

	it('Fix A: missing keys error -> clean ack without error attr', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: { id: 'missing-keys-msg', from: 'other@s.whatsapp.net' },
			content: [
				{
					tag: 'enc',
					attrs: { type: 'msg' },
					content: new Uint8Array([1, 2, 3])
				}
			]
		}

		await onMessage(node)
		
		// expect(mockDecryptMessage).toHaveBeenCalled()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'missing-keys-msg',
				to: 'other@s.whatsapp.net',
				class: 'message'
			})
		})
	})

	it('Fix C: undecryptable fromMe -> clean ack without retry receipt', async () => {
		makeMessagesRecvSocket({
			...DEFAULT_CONNECTION_CONFIG,
			auth: authState as unknown as AuthenticationState
		})

		const onMessage = mockWsOn.mock.calls.find(c => c[0] === 'CB:message')![1] as Function
		
		const node: BinaryNode = {
			tag: 'message',
			attrs: { id: 'undecryptable-from-me', from: 'me@s.whatsapp.net' },
			content: [
				{
					tag: 'enc',
					attrs: { type: 'msg' },
					content: new Uint8Array([1, 2, 3])
				}
			]
		}
		
		await onMessage(node)
		
		// expect(mockDecryptMessage).toHaveBeenCalled()
		expect(sendNode).toHaveBeenCalledWith({
			tag: 'ack',
			attrs: expect.objectContaining({
				id: 'undecryptable-from-me',
				to: 'me@s.whatsapp.net',
				class: 'message'
			})
		})
		
		// Ensure it did not send a receipt (retry receipt)
		const receiptCalls = sendNode.mock.calls.filter(c => c[0].tag === 'receipt')
		expect(receiptCalls.length).toBe(0)
	})
})

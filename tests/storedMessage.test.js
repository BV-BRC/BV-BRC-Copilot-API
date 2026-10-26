/**
 * What an answer stores in MongoDB (services/storedMessage.js and the save in
 * orchestratorClient.executeOrchestratorLoop).
 *
 * 2026-10-26: a workspace answer was lost.  The agent's UI data (11,215
 * listed items, 7.9 MB) was stored three times on the message, the push hit
 * MongoDB's 16 MB document limit, and the turn ended as if it had been saved.
 */
const { PassThrough } = require('stream');

jest.mock('../services/logger', () => ({ createLogger: () => mockLogger }));
jest.mock('../services/database', () => ({ connectToDatabase: jest.fn().mockResolvedValue({}) }));
jest.mock('../services/workflowMonitorService', () => ({ registerWorkflowWatch: jest.fn() }));
jest.mock('../services/memory/conversationContextService', () => ({ buildConversationContext: jest.fn(), buildWorkflowAwareHistory: jest.fn() }));
jest.mock('../services/sseUtils', () => ({ emitSSE: (...a) => mockEmit(...a), writeSseEvent: jest.fn() }));
jest.mock('../services/internalKey', () => ({ internalKeyHeaders: () => ({}) }));

const mockLogger = { info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() };
const mockEmit = jest.fn();
const mockAddMessages = jest.fn();
const mockGetChatSession = jest.fn();
jest.mock('../services/dbUtils', () => {
    const actual = jest.requireActual('../services/dbUtils');
    return {
        ...actual,
        getChatSession: mockGetChatSession,
        registerChatSession: jest.fn().mockResolvedValue({ created: false }),
        addMessagesToSession: mockAddMessages,
        addWorkflowIdToSession: jest.fn(),
        getModelData: jest.fn().mockRejectedValue(new Error('no model')),
    };
});
const mockPost = jest.fn();
jest.mock('axios', () => ({ post: (...args) => mockPost(...args) }));

const { executeOrchestratorLoop } = require('../services/orchestratorClient');
const { fitForStorage, minimalMessage, jsonBytes, MAX_STORED_MESSAGE_BYTES } = require('../services/storedMessage');

const DROPPED = ['result_for_ui', 'tool_call', 'ui_tool_call', 'source_tool', 'ui_source_tool', 'workflowData'];

function frame(type, data) {
    return `event: ${type}\ndata: ${JSON.stringify({ id: 'e', type, data, agent_name: 'workspace' })}\n\n`;
}

// A workspace turn whose UI data is as big as the lost one.
function bigWorkspaceTurn(answer) {
    const items = Array.from({ length: 11215 }, (_, i) => ({ name: `file_${i}.tsv`, path: `/u/home/f/file_${i}.tsv`, size: i, type: 'tsv', note: 'x'.repeat(200) }));
    const resultForUi = { agent: 'workspace', answer, items, ui_grids: [{ items }], tool_trace: [{ tool: 'workspace_browse', arguments: { path: '/u/home' } }] };
    return [
        frame('agent_result', { agent: 'workspace', result_for_llm: answer, result_for_ui: resultForUi }),
        frame('synthesis_chunk', { chunk: answer }),
        frame('synthesis_done', { response_text: answer }),
        frame('orchestrator_done', { response_text: answer, agents_used: ['workspace'], tool_calls: [{ tool: 'workspace_browse' }], result_for_ui: resultForUi, decision: 'agent', elapsed_ms: 1000 }),
    ];
}

async function runTurn(frames) {
    const body = new PassThrough();
    mockPost.mockResolvedValue({ data: body });
    const res = { write: jest.fn(), flush: jest.fn(), on: jest.fn() };
    const turn = executeOrchestratorLoop({
        query: 'what files are in my home folder?', session_id: 's1', user_id: 'u', model: 'm',
        stream: true, responseStream: res, shouldCancel: () => false,
    });
    for (const f of frames) body.write(f);
    body.end();
    await turn;
    return mockAddMessages.mock.calls.map((c) => c[1]);
}

beforeEach(() => {
    jest.clearAllMocks();
    mockAddMessages.mockResolvedValue({ matchedCount: 1 });
    mockGetChatSession.mockResolvedValue({ session_id: 's1', user_id: 'u', execution_mode: 'plan', messages: [] });
});

describe('the stored answer', () => {
    test('carries the answer and metadata, not the dead UI fields, however big the result', async () => {
        const answer = "Here's what's in your home workspace folder.";
        const saves = await runTurn(bigWorkspaceTurn(answer));
        const assistant = saves.flat().filter((m) => m.role === 'assistant').pop();
        expect(assistant.content).toBe(answer);
        for (const field of DROPPED) expect(assistant).not.toHaveProperty(field);
        expect(assistant.agent_metadata).toMatchObject({ agents_used: ['workspace'], decision: 'agent' });
        expect(jsonBytes(assistant)).toBeLessThan(10 * 1000);
    });

    test('the browser no longer receives the UI data either', async () => {
        await runTurn(bigWorkspaceTurn('answer'));
        const sent = mockEmit.mock.calls.filter((c) => c[1] === 'final_response').map((c) => c[2]);
        expect(sent.length).toBeGreaterThan(0);
        for (const payload of sent) expect(payload).not.toHaveProperty('call');
    });

    test('a failed save is retried with the answer only, and MongoDB\'s error is logged', async () => {
        const tooLarge = Object.assign(new Error('Failed to add messages to session'), {
            originalError: Object.assign(new Error('BSONObjectTooLarge: object to insert too large'), { code: 10334 }),
        });
        mockAddMessages
            .mockResolvedValueOnce({ matchedCount: 1 })   // the early user-message save
            .mockRejectedValueOnce(tooLarge)              // the turn's save
            .mockResolvedValue({ matchedCount: 1 });      // the answer-only save
        const saves = await runTurn(bigWorkspaceTurn('the answer'));
        expect(saves).toHaveLength(3);
        const retried = saves[2].find((m) => m.role === 'assistant');
        expect(retried.content).toBe('the answer');
        expect(retried).not.toHaveProperty('agent_metadata');
        const logged = mockLogger.error.mock.calls.find((c) => /retrying with the answer only/.test(c[0]));
        expect(logged[1]).toMatchObject({ cause: 'BSONObjectTooLarge: object to insert too large', code: 10334 });
    });
});

describe('fitForStorage', () => {
    const base = { message_id: 'm', role: 'assistant', content: 'answer', timestamp: 't', card: { card_type: 'execution_blocked' } };

    test('a normal message is untouched', () => {
        const msg = { ...base, agent_metadata: { steps: [1], tool_calls: [{ tool: 'x' }] }, usage: { calls: [{}] } };
        const { message, trimmed } = fitForStorage(msg);
        expect(message).toBe(msg);
        expect(trimmed).toEqual([]);
    });

    test('diagnostics go first, the answer and card stay', () => {
        const big = 'y'.repeat(2000);
        const msg = { ...base, usage: { llm_calls: 3, calls: [big] }, agent_metadata: { decision: 'agent', tool_calls: [big], steps: [{ s: 1 }] } };
        const { message, trimmed } = fitForStorage(msg, 1500);
        expect(trimmed).toEqual(['usage.calls', 'agent_metadata.tool_calls']);
        expect(message.usage).toEqual({ llm_calls: 3 });
        expect(message.agent_metadata).toEqual({ decision: 'agent', steps: [{ s: 1 }] });
        expect(message.content).toBe('answer');
        expect(message.card).toEqual(base.card);
        expect(msg.usage.calls).toHaveLength(1);   // the input is not mutated
    });

    test('anything else oversized: only the render fields are kept', () => {
        const msg = { ...base, something_new: 'z'.repeat(5000) };
        const { message, trimmed } = fitForStorage(msg, 1000);
        expect(trimmed).toEqual(['all but render fields']);
        expect(message).toEqual(base);
    });

    test('an answer longer than the limit is cut, by bytes, with a note', () => {
        const msg = minimalMessage({ ...base, content: 'é'.repeat(MAX_STORED_MESSAGE_BYTES) });
        expect(jsonBytes(msg)).toBeLessThanOrEqual(MAX_STORED_MESSAGE_BYTES);
        expect(msg.content.endsWith('_(This answer was too long to save in full.)_')).toBe(true);
    });
});

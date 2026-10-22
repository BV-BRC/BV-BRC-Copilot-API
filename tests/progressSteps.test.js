/**
 * Structured progress steps (testing session 2026-10-16, #5).
 *
 *  - mapOrchestratorEvent('agent_progress') forwards the step fields on the
 *    `progress` SSE event and keeps non-transient steps on state, merged by
 *    step_id, for agent_metadata.steps.
 *  - a legacy string-only progress event still maps.
 */

const mockEmitSSE = jest.fn();
jest.mock('../services/sseUtils', () => ({
    emitSSE: mockEmitSSE,
    createSSEStream: jest.fn(),
}));
jest.mock('../services/logger', () => ({
    createLogger: () => ({ info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() }),
}));
jest.mock('../services/database', () => ({ connectToDatabase: jest.fn().mockResolvedValue({}) }));
jest.mock('../services/chatService', () => ({}));
jest.mock('../services/mcp/mcpExecutor', () => ({ executeMcpTool: jest.fn(), isReplayableTool: jest.fn() }));
jest.mock('../services/dbUtils', () => ({
    getModelData: jest.fn(), addMessagesToSession: jest.fn(), addWorkflowIdToSession: jest.fn(),
    getChatSession: jest.fn(), registerChatSession: jest.fn(), getSessionMessages: jest.fn(),
}));
jest.mock('../prompts', () => ({}));
jest.mock('../services/sessionStreamRegistry', () => ({ register: jest.fn(), unregister: jest.fn(), pushToSession: jest.fn() }));
jest.mock('../services/workflowMonitorService', () => ({
    registerWorkflowWatch: jest.fn(), getQueueRedisConfig: jest.fn(() => ({})),
}));

const { mapOrchestratorEvent, _progressStep, _recordProgressStep } = require('../services/orchestratorClient');

beforeEach(() => mockEmitSSE.mockClear());

const running = {
    agent: 'data', message: 'Searching genome', progress: 1200, total: null,
    step_id: 't2', phase: 'tool', status: 'running', label: 'Searching genome',
    detail: 'genus: Vibrio', agent_label: 'Searching BV-BRC data', ts_ms: 1200, tool: 'search_data',
};
const done = { ...running, status: 'done', result: '4,321 found', took_ms: 900, ts_ms: 2100 };

describe("mapOrchestratorEvent('agent_progress')", () => {
    test('forwards the step fields on the progress SSE event', () => {
        const state = { progressSteps: [] };
        mapOrchestratorEvent('agent_progress', running, {}, state);
        const [, name, payload] = mockEmitSSE.mock.calls[0];
        expect(name).toBe('progress');
        expect(payload).toMatchObject({
            agent: 'data', message: 'Searching genome', step_id: 't2', phase: 'tool',
            status: 'running', label: 'Searching genome', detail: 'genus: Vibrio',
            agent_label: 'Searching BV-BRC data', ts_ms: 1200, tool: 'search_data',
        });
        expect(payload.timestamp).toBeTruthy();
    });

    test('keeps steps on state merged by step_id, for agent_metadata.steps', () => {
        const state = { progressSteps: [] };
        mapOrchestratorEvent('agent_progress', running, {}, state);
        mapOrchestratorEvent('agent_progress', done, {}, state);
        mapOrchestratorEvent('agent_progress', { ...running, step_id: 'm3', phase: 'thinking', label: 'Reading the results' }, {}, state);
        expect(state.progressSteps.map(s => s.step_id)).toEqual(['t2', 'm3']);
        expect(state.progressSteps[0]).toMatchObject({ status: 'done', result: '4,321 found', took_ms: 900, detail: 'genus: Vibrio' });
        expect(state.progressSteps[0].agent).toBeUndefined();     // only step fields are stored
        expect(state.progressSteps[0].message).toBeUndefined();
    });

    test('transient notes are shown live but not stored', () => {
        const state = { progressSteps: [] };
        mapOrchestratorEvent('agent_progress', { ...running, step_id: 'n1', phase: 'note', status: 'done', label: 'Done.', transient: true }, {}, state);
        expect(mockEmitSSE.mock.calls[0][2]).toMatchObject({ label: 'Done.', transient: true });
        expect(state.progressSteps).toEqual([]);
    });

    test('a legacy string-only event still maps and stores nothing', () => {
        const state = { progressSteps: [] };
        mapOrchestratorEvent('agent_progress', { agent: 'data', message: 'Planning next step...', progress: 1, total: 10 }, {}, state);
        const [, name, payload] = mockEmitSSE.mock.calls[0];
        expect(name).toBe('progress');
        expect(payload).toMatchObject({ message: 'Planning next step...', progress: 1, total: 10 });
        expect(payload.step_id).toBeUndefined();
        expect(state.progressSteps).toEqual([]);
    });

    test('a state without progressSteps (older callers) is tolerated', () => {
        const state = {};
        expect(() => mapOrchestratorEvent('agent_progress', running, {}, state)).not.toThrow();
        expect(mockEmitSSE).toHaveBeenCalledTimes(1);
    });
});

describe('_progressStep / _recordProgressStep', () => {
    test('needs step_id and label', () => {
        expect(_progressStep({ message: 'x' })).toBeNull();
        expect(_progressStep({ step_id: 'a', label: 'b', junk: 1 })).toEqual({ step_id: 'a', label: 'b' });
    });

    test('caps the stored list', () => {
        const state = { progressSteps: [] };
        for (let i = 0; i < 100; i++) {
            _recordProgressStep(state, { step_id: 't' + i, label: 'x', status: 'done' });
        }
        expect(state.progressSteps.length).toBe(80);
        _recordProgressStep(state, { step_id: 't0', label: 'x', status: 'done', result: 'r' });
        expect(state.progressSteps[0].result).toBe('r');          // updates still land
    });
});

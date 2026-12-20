/**
 * A job the service agent submits directly (not from a plan step) gets a
 * workflow watch, so the Bull poller writes its completion message.
 *
 * The block in orchestratorClient.js that does this used to also build a
 * Service2 workflow card (manifest, workflow_plan, steps); that part was
 * removed in the dead code cleanup (G9) and the watch registration kept.
 */
const { PassThrough } = require('stream');

jest.mock('../services/logger', () => ({ createLogger: () => ({ info: jest.fn(), warn: jest.fn(), error: jest.fn(), debug: jest.fn() }) }));
jest.mock('../services/database', () => ({ connectToDatabase: jest.fn().mockResolvedValue({}) }));
const mockRegisterWatch = jest.fn().mockResolvedValue(true);
jest.mock('../services/workflowMonitorService', () => ({ registerWorkflowWatch: (...a) => mockRegisterWatch(...a) }));
jest.mock('../services/memory/conversationContextService', () => ({ buildConversationContext: jest.fn() }));
jest.mock('../services/sseUtils', () => ({ emitSSE: jest.fn(), writeSseEvent: jest.fn() }));
jest.mock('../services/internalKey', () => ({ internalKeyHeaders: () => ({}) }));

const mockAddMessages = jest.fn();
const mockAddWorkflowId = jest.fn().mockResolvedValue(true);
jest.mock('../services/dbUtils', () => {
    const actual = jest.requireActual('../services/dbUtils');
    return {
        ...actual,
        getChatSession: jest.fn().mockResolvedValue({ session_id: 's1', user_id: 'u', execution_mode: 'execute', messages: [] }),
        addMessagesToSession: (...a) => mockAddMessages(...a),
        addWorkflowIdToSession: (...a) => mockAddWorkflowId(...a),
        getModelData: jest.fn().mockRejectedValue(new Error('no model')),
    };
});

const mockPost = jest.fn();
jest.mock('axios', () => ({ post: (...args) => mockPost(...args) }));

const { executeOrchestratorLoop } = require('../services/orchestratorClient');

function sseFrame(type, data) {
    return `event: ${type}\ndata: ${JSON.stringify({ id: 'e', type, data, agent_name: 'service' })}\n\n`;
}

async function runTurn(resultForUi) {
    const body = new PassThrough();
    mockPost.mockResolvedValue({ data: body });
    const res = { write: jest.fn(), flush: jest.fn(), on: jest.fn() };
    const turn = executeOrchestratorLoop({
        query: 'assemble SRR123456', session_id: 's1', user_id: 'u', model: 'm',
        auth_token: 'tok', stream: true, responseStream: res,
    });
    body.write(sseFrame('agent_result', { agent: 'service', status: 'completed', result_for_ui: resultForUi }));
    body.write(sseFrame('orchestrator_done', { response_text: 'Submitted.', result_for_ui: resultForUi }));
    body.end();
    await turn;
    const saved = mockAddMessages.mock.calls.flatMap((c) => c[1]);
    return saved.filter((m) => m.role === 'assistant').pop();
}

beforeEach(() => {
    mockAddMessages.mockReset();
    mockAddMessages.mockResolvedValue({ matchedCount: 1 });
    mockRegisterWatch.mockClear();
    mockAddWorkflowId.mockClear();
});

test('a direct submission registers one watch per job and records the ids', async () => {
    const msg = await runTurn({
        workflow_id: 'wf_assembly', persisted: true, auto_submitted: true,
        submission_ids: ['sub_1', 'sub_2'],
    });
    expect(mockRegisterWatch.mock.calls.map((c) => c[0].submission_id)).toEqual(['sub_1', 'sub_2']);
    expect(mockRegisterWatch.mock.calls[0][0]).toMatchObject({ workflow_id: 'wf_assembly', session_id: 's1', auth_token: 'tok' });
    expect(mockAddWorkflowId.mock.calls.map((c) => c[1])).toEqual(['wf_assembly', 'sub_1', 'sub_2']);
    expect(msg.workflow).toEqual({
        workflow_id: 'wf_assembly', status: 'pending', persisted: true,
        auto_submitted: true, submission_ids: ['sub_1', 'sub_2'],
    });
});

test('no workflow_id: no watch, no workflow field', async () => {
    const msg = await runTurn({});
    expect(mockRegisterWatch).not.toHaveBeenCalled();
    expect(msg.workflow).toBeUndefined();
});

test('not persisted: no watch', async () => {
    await runTurn({ workflow_id: 'wf_assembly', persisted: false, auto_submitted: true, submission_ids: ['sub_1'] });
    expect(mockRegisterWatch).not.toHaveBeenCalled();
});

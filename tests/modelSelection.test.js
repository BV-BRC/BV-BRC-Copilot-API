/**
 * Per-deployment model lists (services/modelSelection.js): rows carry
 * optional `deployments` / `default_for`; each gateway names its deployment in
 * config.json. Older readers of the same collection only know `active` and
 * `is_default`, so the layout below must look unchanged to them.
 */

const mockDeployment = { name: null };
const mockRows = [];

jest.mock('../services/database', () => ({
  connectToDatabase: jest.fn().mockResolvedValue({
    collection: () => ({
      find: (q) => ({
        toArray: async () => mockRows.filter((r) => Object.keys(q).every((k) => r[k] === q[k])),
      }),
    }),
  }),
}));
jest.mock('../services/modelSelection', () => {
  const actual = jest.requireActual('../services/modelSelection');
  return { ...actual, deploymentName: () => mockDeployment.name };
});

const { listModels, defaultModel } = jest.requireActual('../services/modelSelection');
const { getActiveModels, getModelData } = require('../services/dbUtils');

// The shared alpha / production collection after the change.
const SHARED = [
  { _id: 'a', model: 'Scout-FP8', model_type: 'chat', active: true, priority: 1, is_default: true, deployments: ['production'] },
  { _id: 'b', model: 'Scout', model_type: 'chat', active: true, priority: 2, is_default: false, deployments: ['production'] },
  { _id: 'c', model: 'Qwen3.8-27B', model_type: 'chat', active: false, priority: 0, is_default: false, deployments: ['alpha'], default_for: ['alpha'] },
];

function names(list) { return list.map((r) => r.model); }

beforeEach(() => {
  mockRows.length = 0;
  mockDeployment.name = null;
  jest.spyOn(console, 'warn').mockImplementation(() => {});
});
afterEach(() => jest.restoreAllMocks());

describe('listModels', () => {
  test('alpha lists only its own row and starts on it', () => {
    const list = listModels(SHARED, 'alpha');
    expect(names(list)).toEqual(['Qwen3.8-27B']);
    expect(list[0].is_default).toBe(true);
    expect(list[0].active).toBe(true); // the website hides rows sent with active: false
  });

  test('a reader that only knows active / is_default sees production unchanged', () => {
    const list = listModels(SHARED, null);
    expect(names(list)).toEqual(['Scout-FP8', 'Scout']);
    expect(defaultModel(list).model).toBe('Scout-FP8');
  });

  test('production gateway naming itself lists the Scout rows, Scout-FP8 default', () => {
    const list = listModels(SHARED, 'production');
    expect(names(list)).toEqual(['Scout-FP8', 'Scout']);
    expect(list.map((r) => r.is_default)).toEqual([true, false]);
  });

  test('rows without the fields behave as before on any deployment', () => {
    const rows = [
      { _id: '1', model: 'm1', active: true, priority: 2, is_default: false },
      { _id: '2', model: 'm2', active: true, priority: 1, is_default: true },
      { _id: '3', model: 'm3', active: false, priority: 0, is_default: false },
    ];
    for (const dep of [null, 'alpha']) {
      const list = listModels(rows, dep);
      expect(names(list)).toEqual(['m2', 'm1']);
      expect(defaultModel(list).model).toBe('m2');
    }
  });

  test('no default_for naming this deployment: rows keep their own is_default', () => {
    const rows = [
      { _id: '1', model: 'x', active: true, priority: 1, is_default: true },
      { _id: '2', model: 'y', deployments: ['alpha'], priority: 2, default_for: ['production'] },
    ];
    const list = listModels(rows, 'alpha');
    expect(names(list)).toEqual(['x', 'y']);
    expect(list.map((r) => r.is_default)).toEqual([true, false]);
  });

  test('duplicate names: lowest priority first, then a stable order', () => {
    const rows = [
      { _id: 'z', model: 'q', active: true, priority: 2 },
      { _id: 'y', model: 'q', active: true, priority: 2 },
      { _id: 'x', model: 'q', active: true, priority: 3 },
    ];
    expect(listModels(rows, null).map((r) => r._id)).toEqual(['y', 'z', 'x']);
  });
});

describe('dbUtils', () => {
  test('getActiveModels on alpha', async () => {
    mockRows.push(...SHARED);
    mockDeployment.name = 'alpha';
    expect(names(await getActiveModels('chat'))).toEqual(['Qwen3.8-27B']);
  });

  test('getModelData returns a listed row', async () => {
    mockRows.push(...SHARED);
    mockDeployment.name = 'alpha';
    const row = await getModelData('Qwen3.8-27B');
    expect(row.model).toBe('Qwen3.8-27B');
  });

  test('a row hidden for this deployment falls back to its default', async () => {
    mockRows.push(...SHARED);
    mockDeployment.name = 'alpha';
    const row = await getModelData('Scout-FP8');
    expect(row.model).toBe('Qwen3.8-27B');
    expect(console.warn).toHaveBeenCalled();
  });

  test('an inactive row is not used by name (no deployment set)', async () => {
    mockRows.push(
      { _id: '1', model: 'old', model_type: 'chat', active: false, priority: 0 },
      { _id: '2', model: 'live', model_type: 'chat', active: true, priority: 1, is_default: true },
    );
    expect((await getModelData('old')).model).toBe('live');
  });

  test('nothing listed at all is an error', async () => {
    await expect(getModelData('nope')).rejects.toThrow('Invalid model: nope');
  });
});

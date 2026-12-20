/**
 * replayActions: the tools a "Yes" on an execution_blocked card may replay.
 * edit_group (2026-10-20) asks even in Execute mode, so the replay is the
 * only way it runs; it must be accepted here.
 */
const { validateReplayActions, REPLAYABLE_TOOLS } = require('../services/replayActions');

describe('validateReplayActions', () => {
    test('accepts the three gated tools and strips extra fields', () => {
        expect([...REPLAYABLE_TOOLS].sort()).toEqual(['create_group', 'edit_group', 'submit_gowe_job']);
        const out = validateReplayActions([
            { tool: 'edit_group', arguments: { group: 'g', group_type: 'genome_group', remove_ids: ['1.1'] },
              summary: "genome_group 'g': remove 1 (50 \u2192 49): 1.1", origin: 'x' },
        ]);
        expect(out.actions).toEqual([{ tool: 'edit_group',
            arguments: { group: 'g', group_type: 'genome_group', remove_ids: ['1.1'] },
            summary: "genome_group 'g': remove 1 (50 \u2192 49): 1.1" }]);
    });

    test('refuses other tools', () => {
        expect(validateReplayActions([{ tool: 'search_data', arguments: {} }]).error).toMatch(/edit_group/);
    });
});

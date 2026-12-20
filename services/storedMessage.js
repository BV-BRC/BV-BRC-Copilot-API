/**
 * What a chat message may carry into MongoDB.
 *
 * A chat session is one MongoDB document, and a document cannot exceed
 * 16 MB.  On 2026-10-26 a workspace answer was lost: the agent's UI data
 * (11,215 listed workspace items, 7.9 MB) was stored three times on the
 * message (result_for_ui, tool_call, ui_tool_call), the push failed, and the
 * turn ended as if it had been saved.  Those fields are no longer stored
 * (nothing read them back); this module is the guard for whatever grows next:
 *
 *   fitForStorage(message)   drops bulky diagnostics, largest first, until the
 *                            message fits MAX_STORED_MESSAGE_BYTES;
 *   minimalMessage(message)  what is saved when a save fails anyway: the
 *                            answer and the fields the chat needs to render.
 */

// Per message.  Typical assistant messages are a few KB; the largest seen in
// 30 days of chats was ~80 KB.  1 MB leaves room for long answers while a
// session holds many messages under the 16 MB document limit.
const MAX_STORED_MESSAGE_BYTES = 1000 * 1000;

// Kept by minimalMessage: everything the chat needs to show the message again.
const RENDER_FIELDS = [
  'message_id', 'role', 'content', 'timestamp', 'model',
  'card', 'plan', 'isPlan', 'plan_context', 'submission_ids', 'workflow',
  'attachments', 'clarificationAnswers', 'isPlanClarification'
];

function jsonBytes(value) {
  try {
    return Buffer.byteLength(JSON.stringify(value) || '');
  } catch (e) {
    return Infinity;
  }
}

/**
 * Return a copy of *message* that fits *maxBytes*, and which fields were cut.
 * Diagnostics go first (per-call LLM records, tool call list, progress steps),
 * then everything but the render fields; the answer text is cut last.
 */
function fitForStorage(message, maxBytes = MAX_STORED_MESSAGE_BYTES) {
  const trimmed = [];
  if (!message || jsonBytes(message) <= maxBytes) {
    return { message, trimmed };
  }
  const out = { ...message };
  const steps = [
    ['usage.calls', () => { if (out.usage && out.usage.calls) { out.usage = { ...out.usage }; delete out.usage.calls; return true; } return false; }],
    ['agent_metadata.tool_calls', () => { if (out.agent_metadata && out.agent_metadata.tool_calls) { out.agent_metadata = { ...out.agent_metadata }; delete out.agent_metadata.tool_calls; return true; } return false; }],
    ['agent_metadata.steps', () => { if (out.agent_metadata && out.agent_metadata.steps) { out.agent_metadata = { ...out.agent_metadata }; delete out.agent_metadata.steps; return true; } return false; }],
  ];
  for (const [name, cut] of steps) {
    if (cut()) trimmed.push(name);
    if (jsonBytes(out) <= maxBytes) return { message: out, trimmed };
  }
  const minimal = minimalMessage(out, maxBytes);
  trimmed.push('all but render fields');
  return { message: minimal, trimmed };
}

/** The render fields only, with the answer text cut to fit if it must be. */
function minimalMessage(message, maxBytes = MAX_STORED_MESSAGE_BYTES) {
  const out = {};
  for (const key of RENDER_FIELDS) {
    if (message && message[key] !== undefined) out[key] = message[key];
  }
  if (jsonBytes(out) > maxBytes) {
    for (const key of ['plan', 'card', 'workflow', 'attachments']) delete out[key];
  }
  if (jsonBytes(out) > maxBytes && typeof out.content === 'string') {
    const note = '\n\n_(This answer was too long to save in full.)_';
    // Cut by bytes, not characters: the limit is on the stored size.
    out.content = Buffer.from(out.content).subarray(0, Math.max(0, maxBytes - 4096)).toString() + note;
  }
  return out;
}

module.exports = {
  MAX_STORED_MESSAGE_BYTES,
  RENDER_FIELDS,
  fitForStorage,
  jsonBytes,
  minimalMessage,
};

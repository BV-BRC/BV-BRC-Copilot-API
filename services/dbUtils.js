const { connectToDatabase } = require('./database');
const { LLMServiceError } = require('./llmServices');
const { formatSize } = require('./fileUtils');
const { deploymentName, listModels, defaultModel } = require('./modelSelection');

/**
 * Get model data from the database
 *
 * Only a row this deployment lists (services/modelSelection.js) is used, the
 * lowest priority first when several share the name. A name it does not list
 * (a page opened before the list changed, an inactive or another
 * deployment's row) falls back to this deployment's default model.
 * @param {string} model - The model name to look up
 * @returns {Object} Model data object
 * @throws {LLMServiceError} If neither the model nor a default is found
 */
async function getModelData(model) {
  try {
    const db = await connectToDatabase();
    const deployment = deploymentName();
    const rows = await db.collection('modelList').find({ model }).toArray();
    const listed = listModels(rows, deployment);
    if (listed.length) {
      return listed[0];
    }
    const fallback = defaultModel(await getActiveModels('chat'));
    if (!fallback) {
      throw new LLMServiceError(`Invalid model: ${model}`);
    }
    console.warn(`[models] "${model}" is not listed for deployment ${deployment || '(none)'}; using the default "${fallback.model}"`);
    return fallback;
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to get model data', error);
  }
}

/**
 * The models of one type this deployment lists, by priority, with
 * is_default set for this deployment (services/modelSelection.js).
 * @param {string} modelType - The model type to filter by (e.g., 'chat')
 * @returns {Array} Array of model objects
 */
async function getActiveModels(modelType = 'chat') {
  try {
    const db = await connectToDatabase();
    const rows = await db.collection('modelList').find({ model_type: modelType }).toArray();
    return listModels(rows, deploymentName());
  } catch (error) {
    throw new LLMServiceError('Failed to get active models', error);
  }
}

/**
 * Get all active RAG databases
 * @returns {Array} Array of active RAG database objects
 */
async function getActiveRagDatabases() {
  try {
    const db = await connectToDatabase();
    const ragCollection = db.collection('ragList');
    return await ragCollection.find({ active: true }).sort({ priority: 1 }).toArray();
  } catch (error) {
    throw new LLMServiceError('Failed to get active RAG databases', error);
  }
}

/**
 * Get chat session from database
 * @param {string} sessionId - The session ID to look up
 * @returns {Object|null} Chat session object or null if not found
 */
async function getChatSession(sessionId) {
  try {
    if (!sessionId) {
      return null;
    }
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    const session = await chatCollection.findOne({ session_id: sessionId });

    return session;
  } catch (error) {
    throw new LLMServiceError('Failed to get chat session', error);
  }
}

/**
 * Get session messages
 * @param {string} sessionId - The session ID to look up
 * @returns {Array} Array of messages for the session
 */
async function getSessionMessages(sessionId) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    const query = { session_id: sessionId };
    const result = await chatCollection
      .find(query)
      .project({
        'messages.embedding': 0
      })
      .sort({ timestamp: -1 })
      .toArray();
    
    // Extract messages array from the first session document
    if (result && result.length > 0 && result[0].messages) {
      const messages = result[0].messages;
      return messages;
    }
    return [];
  } catch (error) {
    throw new LLMServiceError('Failed to get session messages', error);
  }
}

/**
 * Get session title
 * @param {string} sessionId - The session ID to look up
 * @returns {Array} Array containing the title
 */
async function getSessionTitle(sessionId) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.find({ session_id: sessionId }).project({ title: 1 }).toArray();
  } catch (error) {
    throw new LLMServiceError('Failed to get session title', error);
  }
}

/**
 * Get all sessions for a user
 * @param {string} userId - The user ID to look up
 * @returns {Array} Array of chat sessions for the user
 */
async function getUserSessions(userId, limit = 20, offset = 0) {
  try {
    // Ensure numeric values and enforce bounds
    limit = Number.isFinite(limit) ? Math.min(Math.max(limit, 1), 100) : 20;
    offset = Number.isFinite(offset) && offset >= 0 ? offset : 0;

    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    const query = { user_id: userId, archived: { $ne: true } };

    // Total number of sessions for the user (without pagination)
    const total = await chatCollection.countDocuments(query);

    // Fetch paginated sessions ordered by newest first
    const sessions = await chatCollection
      .find(query)
      // Sort by last_modified if it exists; otherwise fall back to created_at
      .sort({ last_modified: -1, created_at: -1 })
      .skip(offset)
      .limit(limit)
      .toArray();

    const normalizedSessions = sessions.map((session) => ({
      ...session,
      workflow_ids: Array.isArray(session.workflow_ids) ? session.workflow_ids : []
    }));

    return { sessions: normalizedSessions, total };
  } catch (error) {
    throw new LLMServiceError('Failed to get user sessions', error);
  }
}

/**
 * Update session title
 * @param {string} sessionId - The session ID
 * @param {string} userId - The user ID
 * @param {string} title - The new title
 * @returns {Object} Update result
 */
/**
 * Execution mode of a chat session.
 *
 * 'plan' (default): agents may prepare jobs and groups but the Python tool
 * layer refuses submit_gowe_job / create_group.  'execute': those tools are
 * enabled.  Stored on chat_sessions.execution_mode; a missing field is
 * plan.  The gateway reads this on every turn and forwards it to the
 * orchestrator — the client's value is only ever a write-through.
 */
const EXECUTION_MODES = ['plan', 'execute'];
const DEFAULT_EXECUTION_MODE = 'plan';

function isValidExecutionMode(mode) {
  return EXECUTION_MODES.includes(mode);
}

function normalizeExecutionMode(mode) {
  return mode === 'execute' ? 'execute' : DEFAULT_EXECUTION_MODE;
}

/**
 * Persist the execution mode on a chat session (scoped by owner).
 * @param {string} sessionId
 * @param {string} userId
 * @param {'plan'|'execute'} mode
 * @returns {Object} Mongo update result
 */
async function setSessionExecutionMode(sessionId, userId, mode) {
  if (!isValidExecutionMode(mode)) {
    throw new LLMServiceError(`Invalid execution mode: ${mode}`);
  }
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId, user_id: userId },
      { $set: { execution_mode: mode, last_modified: new Date() } }
    );
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to update session execution mode', error);
  }
}

async function updateSessionTitle(sessionId, userId, title) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId, user_id: userId },
      { $set: { title } }
    );
  } catch (error) {
    throw new LLMServiceError('Failed to update session title', error);
  }
}

/**
 * Delete a chat session
 * @param {string} sessionId - The session ID
 * @param {string} userId - The user ID
 * @returns {Object} Delete result
 */
async function deleteSession(sessionId, userId) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    // Delete archives (2026-10-15): the chat disappears for the user (list,
    // direct access -> 404 via requireSessionOwner) but is kept for the team.
    // Same return shape as deleteOne, so callers keep checking deletedCount.
    const result = await chatCollection.updateMany(
      { session_id: sessionId, user_id: userId, archived: { $ne: true } },
      { $set: { archived: true, archived_at: new Date() }, $unset: { active_job_id: '', active_job_started_at: '' } }
    );
    return { deletedCount: result.modifiedCount || 0 };
  } catch (error) {
    throw new LLMServiceError('Failed to delete session', error);
  }
}

/**
 * Create a new chat session
 * @param {string} sessionId - The session ID
 * @param {string} userId - The user ID
 * @param {string} title - The session title (default: 'Untitled')
 * @returns {Object} Insert result
 */
async function createChatSession(sessionId, userId, title = 'Untitled') {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    const result = await chatCollection.insertOne({
      session_id: sessionId,
      user_id: userId,
      title,
      created_at: new Date(),
      messages: [],
      workflow_ids: [],
      execution_mode: DEFAULT_EXECUTION_MODE,
      last_modified: new Date()
    });

    return result;
  } catch (error) {
    throw new LLMServiceError('Failed to create chat session', error);
  }
}

/**
 * Register a chat session idempotently.
 * Creates a new session when missing, otherwise only refreshes last_modified.
 * @param {string} sessionId - The session ID
 * @param {string} userId - The user ID
 * @param {string} title - Optional title for newly created sessions
 * @returns {Object} Registration result with created flag
 */
async function registerChatSession(sessionId, userId, title = 'New Chat') {
  try {
    if (!sessionId || !userId) {
      throw new LLMServiceError('Session ID and user ID are required');
    }

    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    const now = new Date();
    const normalizedTitle = (typeof title === 'string' && title.trim()) ? title.trim() : 'New Chat';

    // Match on session_id alone. Callers sit behind requireSessionOwner,
    // so any existing row belongs to this user, possibly under a legacy
    // bare user_id ("alice" vs "alice@patricbrc.org"). Filtering on
    // user_id as well would insert a duplicate row for those sessions.
    const result = await chatCollection.updateOne(
      { session_id: sessionId },
      {
        $setOnInsert: {
          session_id: sessionId,
          user_id: userId,
          title: normalizedTitle,
          created_at: now,
          messages: [],
          workflow_ids: [],
          execution_mode: DEFAULT_EXECUTION_MODE
        },
        $set: { last_modified: now }
      },
      { upsert: true }
    );

    return {
      created: !!result.upsertedCount,
      matched: result.matchedCount,
      modified: result.modifiedCount,
      upsertedId: result.upsertedId || null
    };
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to register chat session', error);
  }
}

/**
 * Add a workflow ID to a chat session.
 * Uses $addToSet so duplicates are ignored.
 * @param {string} sessionId - The session ID
 * @param {string} workflowId - Workflow ID to add
 * @returns {Object} Update result
 */
async function addWorkflowIdToSession(sessionId, workflowId) {
  try {
    if (!sessionId || !workflowId) {
      return null;
    }
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId },
      {
        $addToSet: { workflow_ids: workflowId },
        $set: { last_modified: new Date() }
      }
    );
  } catch (error) {
    throw new LLMServiceError('Failed to add workflow ID to session', error);
  }
}

/**
 * Add messages to a chat session
 * @param {string} sessionId - The session ID
 * @param {Array} messages - Array of message objects to add
 * @returns {Object} Update result
 */
async function addMessagesToSession(sessionId, messages) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    return await chatCollection.updateOne(
      { session_id: sessionId },
      {
        $push: { messages: { $each: messages } },
        $set: { last_modified: new Date() }
      }
    );
  } catch (error) {
    throw new LLMServiceError('Failed to add messages to session', error);
  }
}

/**
 * Get summary document for a session
 * @param {string} sessionId - The session ID
 * @returns {Object|null} Summary document or null
 */
async function getSummaryBySessionId(sessionId) {
  try {
    if (!sessionId) return null;
    const db = await connectToDatabase();
    const summaryCollection = db.collection('chatSummaries');
    return await summaryCollection.findOne({ session_id: sessionId });
  } catch (error) {
    throw new LLMServiceError('Failed to get summary', error);
  }
}

/**
 * Rate a conversation session
 * @param {string} sessionId - The session ID to rate
 * @param {string} userId - The user ID (for security/validation)
 * @param {number} rating - The rating value (typically 1-5)
 * @returns {Object} Update result
 */
async function rateConversation(sessionId, userId, rating) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    const result = await chatCollection.updateOne(
      { session_id: sessionId, user_id: userId },
      { $set: { rating, rated_at: new Date() } }
    );

    if (result.matchedCount === 0) {
      throw new LLMServiceError(`Session not found or user not authorized: ${sessionId}`);
    }

    return result;
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to rate conversation', error);
  }
}

/**
 * Rate a message
 * @param {string} userId - The user ID
 * @param {string} messageId - The message ID
 * @param {number} rating - The rating value (-1, 0, 1)
 * @returns {Object} Update result
 */
async function rateMessage(userId, messageId, rating) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    const result = await chatCollection.updateOne(
      { user_id: userId, 'messages.message_id': messageId },
      { $set: { 'messages.$.rating': rating } }
    );

    if (result.matchedCount === 0) {
      throw new LLMServiceError(`Message not found or user not authorized: ${messageId}`);
    }

    return result;
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to rate message', error);
  }
}

/**
 * Convert stored file metadata into a client-safe DTO.
 * Intentionally excludes internal fields like local filesystem paths.
 * @param {object} fileMetadata - Stored file metadata document
 * @returns {object} Client-safe file metadata
 */
function mapSessionFileToClient(fileMetadata) {
  const createdAt = fileMetadata.created_at || fileMetadata.created || null;
  const sizeBytes = Number.isFinite(fileMetadata.size) ? fileMetadata.size : 0;

  return {
    file_id: fileMetadata.fileId,
    file_name: fileMetadata.fileName || null,
    tool_id: fileMetadata.toolId || null,
    created_at: createdAt,
    last_accessed: fileMetadata.lastAccessed || null,
    data_type: fileMetadata.dataType || null,
    size_bytes: sizeBytes,
    size_formatted: formatSize(sizeBytes),
    record_count: Number.isFinite(fileMetadata.recordCount) ? fileMetadata.recordCount : 0,
    fields: Array.isArray(fileMetadata.fields) ? fileMetadata.fields : [],
    is_error: fileMetadata.isError === true,
    workspace_path: fileMetadata.workspacePath || null,
    workspace_url: fileMetadata.workspaceUrl || null,
    query_parameters: fileMetadata.queryParameters || null
  };
}

/**
 * Get paginated, client-safe file metadata for a session
 * @param {string} sessionId - The session ID
 * @param {number} limit - Page size
 * @param {number} offset - Page offset
 * @returns {object} Paginated file metadata
 */
async function getSessionFilesPaginated(sessionId, limit = 20, offset = 0) {
  try {
    limit = Number.isFinite(limit) ? Math.min(Math.max(limit, 1), 100) : 20;
    offset = Number.isFinite(offset) && offset >= 0 ? offset : 0;

    const db = await connectToDatabase();
    const filesCollection = db.collection('session_files');
    const query = { session_id: sessionId };

    const total = await filesCollection.countDocuments(query);
    const files = await filesCollection
      .find(query)
      .sort({ created_at: -1 })
      .skip(offset)
      .limit(limit)
      .toArray();

    return {
      files: files.map(mapSessionFileToClient),
      total,
      limit,
      offset,
      has_more: offset + files.length < total
    };
  } catch (error) {
    throw new LLMServiceError('Failed to get paginated session files', error);
  }
}

/**
 * Get total storage used by a session
 * @param {string} sessionId - The session ID
 * @returns {number} Total size in bytes
 */
async function getSessionStorageSize(sessionId) {
  try {
    const db = await connectToDatabase();
    const filesCollection = db.collection('session_files');

    const result = await filesCollection.aggregate([
      { $match: { session_id: sessionId } },
      { $group: { _id: null, totalSize: { $sum: '$size' } } }
    ]).toArray();

    return result.length > 0 ? result[0].totalSize : 0;
  } catch (error) {
    throw new LLMServiceError('Failed to get session storage size', error);
  }
}

/**
 * Get unique workflow IDs referenced by any chat session for a user.
 * @param {string} userId - The user ID
 * @returns {Array<string>} Unique workflow IDs
 */
async function getUserWorkflowIds(userId) {
  try {
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    const sessions = await chatCollection
      .find({ user_id: userId })
      .project({ workflow_ids: 1 })
      .toArray();

    const uniqueIds = new Set();
    sessions.forEach((session) => {
      const ids = Array.isArray(session.workflow_ids) ? session.workflow_ids : [];
      ids.forEach((id) => {
        if (typeof id === 'string' && id.trim().length > 0) {
          uniqueIds.add(id.trim());
        }
      });
    });

    return Array.from(uniqueIds);
  } catch (error) {
    throw new LLMServiceError('Failed to get user workflow IDs', error);
  }
}

/**
 * Update a plan stored inside a session message.
 * Finds the most recent message whose plan.plan_id matches and replaces
 * the plan object while preserving the rest of the message.
 * @param {string} sessionId - The session ID
 * @param {string} planId - The plan_id to match
 * @param {object} updatedPlan - The new plan object
 * @returns {Object} Update result
 */
async function updatePlanInSession(sessionId, planId, updatedPlan) {
  try {
    if (!sessionId || !planId || !updatedPlan) {
      throw new LLMServiceError('sessionId, planId, and updatedPlan are required');
    }
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');

    const result = await chatCollection.updateOne(
      {
        session_id: sessionId,
        'messages.plan.plan_id': planId
      },
      {
        $set: {
          'messages.$[elem].plan': updatedPlan,
          last_modified: new Date()
        }
      },
      {
        arrayFilters: [{ 'elem.plan.plan_id': planId }]
      }
    );

    return result;
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to update plan in session', error);
  }
}

/**
 * Record the answer to an execution_blocked card's question (D4: one answer
 * per question).  Written on the assistant message that carries the card,
 * so a reload renders it as answered and a second "Yes" is refused.
 * @param {string} sessionId
 * @param {string} messageId - message_id of the assistant message with the card
 * @param {{answer: 'yes'|'no'|'other', at?: string, text?: string, count?: number}} answered
 */
async function markExecutionCardAnswered(sessionId, messageId, answered) {
  try {
    if (!sessionId || !messageId || !answered || !answered.answer) {
      throw new LLMServiceError('sessionId, messageId and answered.answer are required');
    }
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId, 'messages.message_id': messageId },
      {
        $set: {
          'messages.$[elem].card.card_payload.answered': { at: new Date().toISOString(), ...answered },
          last_modified: new Date()
        }
      },
      { arrayFilters: [{ 'elem.message_id': messageId, 'elem.card.card_type': 'execution_blocked' }] }
    );
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to record the card answer', error);
  }
}

/**
 * Set the active_job_id on a chat session (turn started).
 * @param {string} sessionId
 * @param {string} jobId - UUID of the in-request turn
 */
async function setSessionActiveJob(sessionId, jobId) {
  try {
    if (!sessionId || !jobId) return null;
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId },
      // active_job_started_at lets startupMaintenance clear a flag a crashed
      // gateway left behind.
      { $set: { active_job_id: jobId, active_job_started_at: new Date(), last_modified: new Date() } }
    );
  } catch (error) {
    // Best-effort — don't crash the turn if Mongo is slow
    console.warn('Failed to set active_job_id', { sessionId, jobId, error: error.message });
    return null;
  }
}

/**
 * Clear the active_job_id on a chat session (turn ended).
 * Only clears if the stored value matches — prevents a late-finishing
 * turn from clearing a newer turn's job_id.
 * @param {string} sessionId
 * @param {string} jobId - The job_id to match
 */
async function clearSessionActiveJob(sessionId, jobId) {
  try {
    if (!sessionId || !jobId) return null;
    const db = await connectToDatabase();
    const chatCollection = db.collection('chat_sessions');
    return await chatCollection.updateOne(
      { session_id: sessionId, active_job_id: jobId },
      { $unset: { active_job_id: '', active_job_started_at: '' }, $set: { last_modified: new Date() } }
    );
  } catch (error) {
    console.warn('Failed to clear active_job_id', { sessionId, jobId, error: error.message });
    return null;
  }
}

/**
 * Every user_id recorded on documents with this session_id.
 * Plural on purpose: nothing enforces a unique session_id, so ownership
 * checks must look at all copies, not whichever findOne returns.
 * @param {string} sessionId
 * @returns {Array<string>} distinct user_ids (empty when the session does not exist)
 */
async function getSessionOwnerIds(sessionId) {
  try {
    if (!sessionId) return [];
    const db = await connectToDatabase();
    return await db.collection('chat_sessions').distinct('user_id', { session_id: sessionId });
  } catch (error) {
    throw new LLMServiceError('Failed to look up session owner', error);
  }
}

/**
 * True when the user deleted (archived) this chat.
 * @param {string} sessionId
 * @returns {boolean}
 */
async function isSessionArchived(sessionId) {
  try {
    if (!sessionId) return false;
    const db = await connectToDatabase();
    return (await db.collection('chat_sessions').countDocuments({ session_id: sessionId, archived: true }, { limit: 1 })) > 0;
  } catch (error) {
    throw new LLMServiceError('Failed to check whether session is archived', error);
  }
}

/**
 * Session whose in-flight turn is this job (active_job_id), if any.
 * @param {string} jobId
 * @returns {string|null} session_id
 */
async function getSessionIdForActiveJob(jobId) {
  try {
    if (!jobId) return null;
    const db = await connectToDatabase();
    const doc = await db.collection('chat_sessions').findOne(
      { active_job_id: jobId },
      { projection: { session_id: 1 } }
    );
    return doc ? doc.session_id : null;
  } catch (error) {
    throw new LLMServiceError('Failed to look up session for job', error);
  }
}

module.exports = {
  getModelData,
  getActiveModels,
  getActiveRagDatabases,
  getChatSession,
  getSessionMessages,
  getSessionTitle,
  getUserSessions,
  isSessionArchived,
  updateSessionTitle,
  setSessionExecutionMode,
  isValidExecutionMode,
  normalizeExecutionMode,
  EXECUTION_MODES,
  DEFAULT_EXECUTION_MODE,
  deleteSession,
  createChatSession,
  registerChatSession,
  addWorkflowIdToSession,
  addMessagesToSession,
  getSummaryBySessionId,
  rateConversation,
  rateMessage,
  getSessionFilesPaginated,
  getSessionStorageSize,
  getUserWorkflowIds,
  updatePlanInSession,
  markExecutionCardAnswered,
  setSessionActiveJob,
  clearSessionActiveJob,
  getSessionOwnerIds,
  getSessionIdForActiveJob
};

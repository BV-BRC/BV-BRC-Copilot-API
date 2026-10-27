// services/chatService.js
//
// Direct model calls the gateway still makes itself (session title
// generation in routes/chatRoutes.js). Chat turns go to the Python
// orchestrator (services/orchestratorClient.js); the old in-gateway chat,
// RAG, image and Lambda handlers were removed on 2026-10-27
// (current_plans/dead_code_cleanup.md, G2).

const {
  setupOpenaiClient,
  queryClient,
  queryRequestChat,
  LLMServiceError
} = require('./llmServices');

function getOpenaiClient(modelData) {
  try {
    return setupOpenaiClient(modelData.apiKey, modelData.endpoint);
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to setup OpenAI client', error);
  }
}

async function queryModel(client, model, messages) {
  try {
    return await queryClient(client, model, messages);
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to query model', error);
  }
}

async function queryRequest(endpoint, model, systemPrompt, query) {
  try {
    return await queryRequestChat(endpoint, model, systemPrompt, query);
  } catch (error) {
    if (error instanceof LLMServiceError) {
      throw error;
    }
    throw new LLMServiceError('Failed to query request', error);
  }
}

module.exports = {
  getOpenaiClient,
  queryModel,
  queryRequest
};

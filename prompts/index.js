// Prompts the gateway uses itself. Agent prompts live in the orchestrator
// (bvbrc-agents); the old system / RAG / enhancement / agent-loop templates
// were removed on 2026-10-27 (current_plans/dead_code_cleanup.md, G2).

const chatPrompts = require('./templates/chat');

class PromptManager {
  /**
   * Get a chat prompt by type
   * @param {string} type - The type of chat prompt ('titleGeneration')
   * @returns {string} The chat prompt
   */
  getChatPrompt(type = 'titleGeneration') {
    return chatPrompts[type] || chatPrompts.titleGeneration;
  }
}

// Export singleton instance
module.exports = new PromptManager();

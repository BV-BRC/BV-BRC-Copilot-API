// services/llmServices.js

const { OpenAI } = require('openai');
const fetch = require('node-fetch');

// ========================================
// Error Handling
// ========================================

class LLMServiceError extends Error {
    constructor(message, originalError = null) {
        super(message);
        this.name = 'LLMServiceError';
        this.originalError = originalError;
    }
}

// ========================================
// Utility Functions
// ========================================

async function postJson(url, data, apiKey = null) {
    try {
        if (!url || !data) {
            throw new LLMServiceError('Missing required parameters for postJson');
        }
        const headers = { 'Content-Type': 'application/json' };
        if (apiKey) headers['Authorization'] = `Bearer ${apiKey}`;

        const res = await fetch(url, {
            method: 'POST',
            headers,
            body: JSON.stringify(data)
        });
        if (!res.ok) {
            let responseText = '';
            try {
                responseText = await res.text();
            } catch (_error) {
                responseText = '';
            }
            const snippet = responseText ? responseText.slice(0, 500) : '';
            throw new LLMServiceError(`HTTP error: ${res.status} ${res.statusText}${snippet ? ` | body: ${snippet}` : ''}`);
        }
        const responseText = await res.text();
        try {
            return JSON.parse(responseText);
        } catch (parseError) {
            const snippet = responseText ? responseText.slice(0, 500) : '';
            throw new LLMServiceError(`Failed to parse JSON response${snippet ? ` | body: ${snippet}` : ''}`, parseError);
        }
    } catch (error) {
        if (error instanceof LLMServiceError) {
            throw error;
        }
        throw new LLMServiceError('Failed to make POST request', error);
    }
}

// ========================================
// OpenAI Client Functions
// ========================================

function setupOpenaiClient(apiKey, baseURL) {
    try {
        if (!apiKey) {
            throw new LLMServiceError('API key is required for OpenAI client setup');
        }
        return new OpenAI({ apiKey, baseURL });
    } catch (error) {
        throw new LLMServiceError('Failed to setup OpenAI client', error);
    }
}

async function queryClient(client, model, messages) {
    try {
        if (!client || !model || !messages) {
            throw new LLMServiceError('Missing required parameters for queryClient');
        }
        const res = await client.chat.completions.create({ model, messages });
        if (!res?.choices?.[0]?.message?.content) {
            throw new LLMServiceError('Invalid response format from OpenAI API');
        }
        return res.choices[0].message.content;
    } catch (error) {
        throw new LLMServiceError('Failed to query OpenAI client', error);
    }
}

// ========================================
// Chat API Functions
// ========================================

async function queryRequestChat(url, model, system_prompt, query) {
    try {
        if (!url || !model || !query) {
            throw new LLMServiceError('Missing required parameters for queryRequestChat');
        }
        // Ensure the URL ends with /chat/completions
        let chatUrl = url.replace(/\/+$/, '');
        if (!chatUrl.endsWith('/chat/completions')) {
            chatUrl += '/chat/completions';
        }
        var payload = {
            model, temperature: 1.0,
            messages: [{ role: 'system', content: system_prompt }, { role: 'user', content: query }]
        }
        const res = await postJson(chatUrl, payload);
        if (!res?.choices?.[0]?.message?.content) {
            throw new LLMServiceError('Invalid response format from chat API');
        }
        return res.choices[0].message.content;
    } catch (error) {
        throw new LLMServiceError('Failed to query chat API', error);
    }
}

// ========================================
// Embedding Functions
// ========================================

// ========================================
// Specialized Service Functions
// ========================================

// ========================================
// Streaming Utility (SSE-style)
// ========================================

// ========================================
// Module Exports
// ========================================

module.exports = {
    // Error handling
    LLMServiceError,

    // HTTP helper
    postJson,

    // OpenAI client functions
    setupOpenaiClient,
    queryClient,

    // Chat API functions
    queryRequestChat
};

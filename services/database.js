// database.js

const { MongoClient } = require('mongodb');
const config = require('../utilities/mongodb_config.json'); // Updated path to point to utilities directory

// MongoDB setup with connection pooling
const mongoUri = config['mongoDBUrl'];
const connectionOptions = config['connectionOptions'];

const mongoClient = new MongoClient(mongoUri, connectionOptions);

// Track connection state
let isConnecting = false;
let isConnected = false;
let connectionError = null;

/**
 * Connect to MongoDB with proper connection pooling
 * @returns {Object} MongoDB database instance
 */
async function connectToDatabase() {
    // Return existing connection if already connected
    if (isConnected) {
        return mongoClient.db(config.database);
    }

    // Wait if connection is in progress
    if (isConnecting) {
        // Wait for connection to complete (max 10 seconds)
        for (let i = 0; i < 100; i++) {
            await new Promise(resolve => setTimeout(resolve, 100));
            if (isConnected) {
                return mongoClient.db(config.database);
            }
            if (connectionError) {
                throw connectionError;
            }
        }
        throw new Error('MongoDB connection timeout');
    }

    // Establish new connection
    isConnecting = true;
    try {
        await mongoClient.connect();
        isConnected = true;
        connectionError = null;
        
        console.log('[MongoDB] Connected successfully');
        console.log(`[MongoDB] Pool config: maxPoolSize=${connectionOptions.maxPoolSize}, minPoolSize=${connectionOptions.minPoolSize}`);

        // Set up event listeners for connection monitoring
        mongoClient.on('serverDescriptionChanged', (event) => {
            console.log('[MongoDB] Server description changed:', event.address);
        });

        mongoClient.on('topologyOpening', () => {
            console.log('[MongoDB] Topology opening');
        });

        mongoClient.on('topologyClosed', () => {
            console.log('[MongoDB] Topology closed');
            isConnected = false;
        });

        return mongoClient.db(config.database);
    } catch (error) {
        connectionError = error;
        console.error('[MongoDB] Connection failed:', error.message);
        throw error;
    } finally {
        isConnecting = false;
    }
}

/**
 * Check MongoDB connection health
 * @returns {Object} Health status and connection info
 */
async function checkConnectionHealth() {
    try {
        if (!isConnected) {
            return {
                healthy: false,
                connected: false,
                message: 'Not connected to MongoDB'
            };
        }

        // Ping the database
        const db = mongoClient.db(config.database);
        await db.admin().ping();

        return {
            healthy: true,
            connected: true,
            poolSize: connectionOptions.maxPoolSize,
            message: 'MongoDB connection healthy'
        };
    } catch (error) {
        return {
            healthy: false,
            connected: isConnected,
            error: error.message,
            message: 'MongoDB health check failed'
        };
    }
}

/**
 * Get connection pool statistics
 * @returns {Object} Connection pool stats
 */
function getPoolStats() {
    return {
        isConnected,
        isConnecting,
        hasError: !!connectionError,
        errorMessage: connectionError?.message || null,
        poolConfig: {
            maxPoolSize: connectionOptions.maxPoolSize,
            minPoolSize: connectionOptions.minPoolSize,
            maxIdleTimeMS: connectionOptions.maxIdleTimeMS,
            socketTimeoutMS: connectionOptions.socketTimeoutMS
        }
    };
}

/**
 * Graceful shutdown - close MongoDB connection
 */
async function closeConnection() {
    if (isConnected) {
        console.log('[MongoDB] Closing connection...');
        await mongoClient.close();
        isConnected = false;
        console.log('[MongoDB] Connection closed');
    }
}

// Graceful shutdown on process termination
process.on('SIGINT', async () => {
    await closeConnection();
    process.exit(0);
});

process.on('SIGTERM', async () => {
    await closeConnection();
    process.exit(0);
});

module.exports = { 
    connectToDatabase, 
    checkConnectionHealth,
    getPoolStats,
    closeConnection,
};

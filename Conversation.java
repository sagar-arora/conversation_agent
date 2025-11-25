import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

// Initialize the pool once at service startup
private static final JedisPool jedisPool = new JedisPool(new JedisPoolConfig(), "your-redis-endpoint", 6379);

// Example configuration for an active conversation (e.g., 60 minutes)
private static final int CONVERSATION_TTL_SECONDS = 60 * 60;

public void saveNewTurn(String conversationId, String newTurnJson) {
    // 1. **WRITE to DynamoDB (Durability First)**
    // The DynamoDB operation here must atomically append the new turn (turn_id) 
    // to the full conversation record.
    try {
        // Assume this method handles the atomic update/append in DynamoDB 
        dynamoDbClient.appendTurn(conversationId, newTurnJson); 
        
    } catch (DynamoDbException e) {
        // Critical Failure: The durable record must be preserved. Alert/Retry.
        throw new RuntimeException("CRITICAL: DynamoDB write failed for ID: " + conversationId, e);
    }

    // 2. **WRITE to Redis (Cache Update/Append)**
    try (Jedis jedis = jedisPool.getResource()) {
        // RPUSH: Adds the new turn to the right (end) of the conversation list.
        jedis.rpush(conversationId, newTurnJson);
        
        // Atomically update the TTL (Time-To-Live) to keep the conversation active.
        jedis.expire(conversationId, CONVERSATION_TTL_SECONDS); 

    } catch (Exception e) {
        // Tolerated Failure: We logged the warning. The data is safe in DynamoDB.
        System.err.println("Warning: Failed to update Redis list/TTL for ID: " + conversationId);
    }
}


public List<String> getConversationHistory(String conversationId) {
    List<String> historyList = null;

    // 1. **READ from Redis (Cache Hit Attempt)**
    try (Jedis jedis = jedisPool.getResource()) {
        // LRANGE 0 -1: Retrieves all elements from the list, from start (0) to end (-1).
        historyList = jedis.lrange(conversationId, 0, -1); 
        
        if (historyList != null && !historyList.isEmpty()) {
            // Cache Hit: Return the ordered list of turns immediately.
            return historyList; 
        }
    } catch (Exception e) {
        System.err.println("Warning: Redis read failed. Proceeding to DynamoDB.");
        // If Redis is down, we fall through to the database.
    }

    // 2. **CACHE MISS - READ from DynamoDB (Slow Path)**
    try {
        // Assume this method fetches the full list of turns from the durable store
        List<String> fullHistory = dynamoDbClient.getFullHistory(conversationId);
        
        if (fullHistory != null && !fullHistory.isEmpty()) {
            // 3. **WRITE to Redis (Cache Population)**
            try (Jedis jedis = jedisPool.getResource()) {
                // RPUSH *all* elements to fully populate the cache list.
                // The toArray() conversion is necessary for the Jedis variadic argument.
                jedis.rpush(conversationId, fullHistory.toArray(new String[0]));
                jedis.expire(conversationId, CONVERSATION_TTL_SECONDS);
            }
        }
        
        return fullHistory;
        
    } catch (DynamoDbException e) {
        System.err.println("Error: Failed to fetch from DynamoDB for ID: " + conversationId);
        return Collections.emptyList(); 
    }
}

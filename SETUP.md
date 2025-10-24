# Setup Instructions

## Quick Start

1. **Copy the sample configuration**:
   ```bash
   copy appsettings.sample.json appsettings.json
   ```

2. **Update your Cosmos DB settings in appsettings.json**:
   - Replace `YOUR_COSMOS_DB_ENDPOINT_HERE` with your actual Cosmos DB endpoint
   - Replace `YOUR_COSMOS_DB_KEY_HERE` with your actual Cosmos DB key

3. **Run the application**:
   ```bash
   dotnet run
   ```

## Optional: Environment Variables

### AZURE_COSMOS_BYPASS_QUERY_PARSING

To enable query parsing bypass (for debugging/testing only):

```powershell
# Set the environment variable
$env:AZURE_COSMOS_BYPASS_QUERY_PARSING="true"

# Run the application
dotnet run
```

This will be logged during application startup if detected.

## Configuration Notes

- The application will create the database and containers automatically if they don't exist
- The Change Feed Processor will start monitoring changes from 10 minutes ago
- Press any key to stop the application gracefully

## Expected Output

The application will:
1. Initialize Cosmos DB connection
2. Create 10 initial sample documents
3. Start the Change Feed Processor
4. Begin continuous document insertion (every 2-8 seconds)
5. Begin periodic Change Feed Processor restarts (every 30 seconds to 2 minutes)
6. Display real-time processing logs with prefixed categories:
   - `[INSERT]` - Document creation logs
   - `[CHANGE FEED]` - Change feed processing logs  
   - `[RESTART]` - Processor restart logs
   - `[PROCESSOR]` - Document processing details
7. Wait for 'Q' key to stop gracefully

## Log Categories

- **[INSERT]**: Shows when new documents are created
- **[CHANGE FEED]**: Shows when the processor picks up and processes changes
- **[RESTART]**: Shows when the processor is being stopped and restarted
- **[PROCESSOR]**: Shows detailed processing of individual documents

## Security

- Never commit `appsettings.json` to version control
- Use Azure Key Vault or environment variables for production deployments
- The `.gitignore` file is already configured to exclude sensitive configuration files
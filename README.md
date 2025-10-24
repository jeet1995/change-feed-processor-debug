# Cosmos DB Change Feed Processor Debug Application

This application demonstrates how to use Azure Cosmos DB .NET SDK v3.44.1 to write documents and process them using a Change Feed Processor.

## Features

- Writes sample documents to Azure Cosmos DB
- **Continuously inserts new documents** with random intervals (2-8 seconds)
- Implements a Change Feed Processor to monitor and process document changes
- **Periodically stops and restarts the Change Feed Processor** (30 seconds to 2 minutes intervals)
- **Supports AZURE_COSMOS_BYPASS_QUERY_PARSING environment variable** for debugging
- Targets x64 architecture
- Uses structured logging with Microsoft.Extensions.Logging
- Externalizes configuration to prevent accidental credential exposure
- **Real-time monitoring** of document insertion and change feed processing

## Prerequisites

- .NET 8.0 SDK
- Azure Cosmos DB account

## Setup

1. **Clone the repository** and navigate to the project directory.

2. **Configure Cosmos DB connection**:
   - Copy `appsettings.sample.json` to `appsettings.json`
   - Update the following values in `appsettings.json`:
     - `AccountEndpoint`: Your Cosmos DB account endpoint
     - `AccountKey`: Your Cosmos DB account key
     - `DatabaseName`: Database name (will be created if it doesn't exist)
     - `ContainerName`: Container name for documents (will be created if it doesn't exist)
     - `LeaseContainerName`: Container name for change feed leases (will be created if it doesn't exist)

3. **Install dependencies**:
   ```bash
   dotnet restore
   ```

4. **Build the application**:
   ```bash
   dotnet build
   ```

5. **Run the application**:
   ```bash
   dotnet run
   ```

## Environment Variables

### AZURE_COSMOS_BYPASS_QUERY_PARSING

Set this environment variable to enable query parsing bypass in the Cosmos DB SDK:

```bash
# PowerShell
$env:AZURE_COSMOS_BYPASS_QUERY_PARSING="true"
dotnet run

# Command Prompt
set AZURE_COSMOS_BYPASS_QUERY_PARSING=true
dotnet run

# Linux/macOS
export AZURE_COSMOS_BYPASS_QUERY_PARSING=true
dotnet run
```

**Note**: This should only be used for debugging and testing purposes, not in production environments.

## How it works

1. **Initialization**: The application connects to Cosmos DB and creates the necessary database and containers if they don't exist.

2. **Initial Document Writing**: The application writes 10 initial sample documents to the Cosmos DB container.

3. **Change Feed Processing**: A Change Feed Processor is started to monitor changes to the container. It processes documents using the `HandleChangesAsync` method which follows the structure provided in your requirements.

4. **Continuous Document Insertion**: The application continuously creates new documents with random intervals (2-8 seconds) across multiple partitions.

5. **Periodic Processor Restarts**: The Change Feed Processor is periodically stopped and restarted (every 30 seconds to 2 minutes) to test resilience and behavior during restarts.

6. **Real-time Processing**: Each document change is processed with activity tracing and logging, simulating business logic operations with variable processing times based on document properties.

7. **Graceful Shutdown**: Press 'Q' to stop all operations gracefully.

## Architecture

- **Target Platform**: x64
- **Framework**: .NET 8.0
- **Cosmos DB SDK**: v3.44.1
- **Configuration**: Externalized using `appsettings.json`
- **Logging**: Structured logging with console output

## Security

- Configuration files containing sensitive data (`appsettings.json`) are excluded from version control via `.gitignore`
- Use `appsettings.sample.json` as a template for setting up your configuration

## Key Components

- `Program.cs`: Main application logic with Cosmos DB initialization and Change Feed Processor setup
- `Models/SampleDocument.cs`: Document model for Cosmos DB items
- `HandleChangesAsync`: Change feed processing method following the provided structure
- `StartContinuousDocumentInsertion`: Continuously creates new documents with random properties
- `StartPeriodicChangeFeedProcessorRestart`: Periodically restarts the change feed processor
- Activity tracing for monitoring and debugging
- Comprehensive logging with prefixed categories ([INSERT], [CHANGE FEED], [RESTART], [PROCESSOR])

## Expected Behavior

You'll see three concurrent operations:

1. **Document Insertion Logs**: `[INSERT] Created document #X: ...`
2. **Change Feed Processing Logs**: `[CHANGE FEED] Processing batch of X changes...`
3. **Processor Restart Logs**: `[RESTART] Initiating change feed processor restart #X`

The application demonstrates how the Change Feed Processor handles:
- Continuous document creation
- Batch processing of changes
- Processor restarts and recovery
- Lease management across restarts

## Stopping the Application

Press 'Q' (not case-sensitive) in the console to gracefully stop all operations:
- Stops continuous document insertion
- Stops periodic processor restarts  
- Stops the current Change Feed Processor instance
- Closes all connections and exits

The application will wait for all operations to complete before exiting.
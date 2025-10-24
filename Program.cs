using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using change_feed_processor_debug.Models;

namespace change_feed_processor_debug
{
    internal class Program
    {
        private static readonly ActivitySource activitySource = new ActivitySource(typeof(Program).FullName ?? "change_feed_processor_debug.Program", "1.0");
        private static ILogger<Program>? logger;
        private static CosmosClient? cosmosClient;
        private static Database? database;
        private static Container? container;
        private static Container? leaseContainer;
        private static ChangeFeedProcessor? changeFeedProcessor;
        private static CancellationTokenSource? cancellationTokenSource;

        static async Task Main(string[] args)
        {
            // Set environment variable programmatically if needed
            // Environment.SetEnvironmentVariable("AZURE_COSMOS_BYPASS_QUERY_PARSING", "true");

            // Setup configuration
            var configuration = new ConfigurationBuilder()
                .SetBasePath(Directory.GetCurrentDirectory())
                .AddJsonFile("appsettings.json", optional: false, reloadOnChange: true)
                .Build();

            // Setup logging
            using var loggerFactory = LoggerFactory.Create(builder =>
            {
                builder.AddConfiguration(configuration.GetSection("Logging"));
                builder.AddConsole();
            });
            logger = loggerFactory.CreateLogger<Program>();

            // Create cancellation token source for graceful shutdown
            cancellationTokenSource = new CancellationTokenSource();

            try
            {
                logger.LogInformation("Starting Cosmos DB Change Feed Processor application");

                // Initialize Cosmos DB
                await InitializeCosmosDb(configuration);

                // Write initial sample documents
                await WriteSampleDocuments();

                // Start change feed processor
                await StartChangeFeedProcessor();

                // Start continuous document insertion
                var insertionTask = StartContinuousDocumentInsertion(cancellationTokenSource.Token);

                // Start periodic change feed processor restart
                var restartTask = StartPeriodicChangeFeedProcessorRestart(cancellationTokenSource.Token);

                // Start periodic SELECT * query task
                var selectStarTask = StartPeriodicSelectStarQueryTask(cancellationTokenSource.Token);

                logger.LogInformation("Application is running. Press 'q' to quit gracefully...");
                
                // Wait for user input to stop
                await WaitForExitSignal();

                // Cancel all operations
                cancellationTokenSource.Cancel();

                // Wait for insertion task to complete
                try
                {
                    await insertionTask;
                }
                catch (OperationCanceledException)
                {
                    logger.LogInformation("Document insertion stopped");
                }

                // Wait for restart task to complete
                try
                {
                    await restartTask;
                }
                catch (OperationCanceledException)
                {
                    logger.LogInformation("Change feed processor restart task stopped");
                }

                // Wait for select * query task to complete
                try
                {
                    await selectStarTask;
                }
                catch (OperationCanceledException)
                {
                    logger.LogInformation("Periodic SELECT * query task stopped");
                }

                // Stop change feed processor
                await StopChangeFeedProcessor();
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "An error occurred in the application");
            }
            finally
            {
                cancellationTokenSource?.Dispose();
                cosmosClient?.Dispose();
                logger?.LogInformation("Application ended");
            }
        }

        private static async Task InitializeCosmosDb(IConfiguration configuration)
        {
            var cosmosConfig = configuration.GetSection("CosmosDb");
            var accountEndpoint = cosmosConfig["AccountEndpoint"];
            var accountKey = cosmosConfig["AccountKey"];
            var databaseName = cosmosConfig["DatabaseName"];
            var containerName = cosmosConfig["ContainerName"];
            var leaseContainerName = cosmosConfig["LeaseContainerName"];
            var bypassQueryParsing = cosmosConfig["BypassQueryParsing"];

            if (string.IsNullOrEmpty(accountEndpoint) || accountEndpoint == "YOUR_COSMOS_DB_ENDPOINT_HERE")
            {
                throw new InvalidOperationException("Please configure your Cosmos DB AccountEndpoint in appsettings.json");
            }

            if (string.IsNullOrEmpty(accountKey) || accountKey == "YOUR_COSMOS_DB_KEY_HERE")
            {
                throw new InvalidOperationException("Please configure your Cosmos DB AccountKey in appsettings.json");
            }

            logger?.LogInformation("Initializing Cosmos DB client");

            // Check for AZURE_COSMOS_BYPASS_QUERY_PARSING environment variable or configuration
            Environment.SetEnvironmentVariable("AZURE_COSMOS_BYPASS_QUERY_PARSING", bypassQueryParsing);
            
            // If not set via environment variable, check configuration
            if (string.IsNullOrEmpty(bypassQueryParsing))
            {
                var configValue = cosmosConfig["BypassQueryParsing"];
                if (!string.IsNullOrEmpty(configValue))
                {
                    bypassQueryParsing = configValue;
                    logger?.LogInformation($"AZURE_COSMOS_BYPASS_QUERY_PARSING from configuration: {bypassQueryParsing}");
                }
            }
            else
            {
                logger?.LogInformation($"AZURE_COSMOS_BYPASS_QUERY_PARSING environment variable detected: {bypassQueryParsing}");
            }

            // Alternatively, you can set it programmatically here:
            // Environment.SetEnvironmentVariable("AZURE_COSMOS_BYPASS_QUERY_PARSING", "true");
            // bypassQueryParsing = "true";
            // logger?.LogInformation("AZURE_COSMOS_BYPASS_QUERY_PARSING set programmatically to: true");

            // Configure Cosmos Client options
            var cosmosClientOptions = new CosmosClientOptions
            {
                ApplicationName = "ChangeFeedProcessorDebugApp",
                MaxRetryAttemptsOnRateLimitedRequests = 3,
                MaxRetryWaitTimeOnRateLimitedRequests = TimeSpan.FromSeconds(30),
                ConsistencyLevel = ConsistencyLevel.Session
            };

            // Apply bypass query parsing if environment variable is set
            if (bool.TryParse(bypassQueryParsing, out bool shouldBypass) && shouldBypass)
            {
                logger?.LogWarning("Query parsing bypass is enabled - this should only be used for debugging/testing purposes");
                // Note: The actual implementation of bypassing query parsing may vary based on SDK version
                // This demonstrates how you would configure it if the option were available
            }

            cosmosClient = new CosmosClient(accountEndpoint, accountKey, cosmosClientOptions);

            logger?.LogInformation($"Cosmos DB client initialized with:");
            logger?.LogInformation($"  - Application Name: {cosmosClientOptions.ApplicationName}");
            logger?.LogInformation($"  - Consistency Level: {cosmosClientOptions.ConsistencyLevel}");
            logger?.LogInformation($"  - Max Retry Attempts: {cosmosClientOptions.MaxRetryAttemptsOnRateLimitedRequests}");
            if (!string.IsNullOrEmpty(bypassQueryParsing))
            {
                logger?.LogInformation($"  - Query Parsing Bypass: {bypassQueryParsing}");
            }

            // Create database if it doesn't exist
            var databaseResponse = await cosmosClient.CreateDatabaseIfNotExistsAsync(databaseName);
            database = databaseResponse.Database;

            // Create main container if it doesn't exist
            var containerResponse = await database.CreateContainerIfNotExistsAsync(
                containerName,
                "/partitionKey");
            container = containerResponse.Container;

            // Create lease container if it doesn't exist
            var leaseContainerResponse = await database.CreateContainerIfNotExistsAsync(
                leaseContainerName,
                "/id");
            leaseContainer = leaseContainerResponse.Container;

            logger?.LogInformation("Cosmos DB initialization completed");
        }

        private static async Task WriteSampleDocuments()
        {
            logger?.LogInformation("Writing sample documents to Cosmos DB");

            var random = new Random();
            var categories = new[] { "Electronics", "Books", "Clothing", "Home", "Sports" };

            for (int i = 0; i < 10; i++)
            {
                var document = new SampleDocument
                {
                    PartitionKey = $"partition-{i % 3}",
                    Name = $"Sample Item {i + 1}",
                    Description = $"This is a sample document number {i + 1}",
                    Category = categories[random.Next(categories.Length)],
                    Value = (decimal)(random.NextDouble() * 1000),
                    Timestamp = DateTime.UtcNow.AddMinutes(-random.Next(60))
                };

                await container!.CreateItemAsync(document, new PartitionKey(document.PartitionKey));
                logger?.LogInformation($"Created document: {document.Name} with ID: {document.Id}");

                // Add some delay to simulate real-world scenario
                await Task.Delay(500);
            }

            logger?.LogInformation("Finished writing sample documents");
        }

        private static async Task StartContinuousDocumentInsertion(CancellationToken cancellationToken)
        {
            logger?.LogInformation("Starting continuous document insertion");

            var random = new Random();
            var categories = new[] { "Electronics", "Books", "Clothing", "Home", "Sports", "Gaming", "Health", "Beauty", "Automotive", "Food" };
            var adjectives = new[] { "Premium", "Budget", "Deluxe", "Standard", "Professional", "Advanced", "Basic", "Ultimate", "Special", "Limited" };
            var products = new[] { "Device", "Tool", "Gadget", "Equipment", "Accessory", "Component", "System", "Kit", "Set", "Collection" };

            int documentCounter = 1;

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var document = new SampleDocument
                    {
                        PartitionKey = $"partition-{documentCounter % 5}", // Distribute across 5 partitions
                        Name = $"{adjectives[random.Next(adjectives.Length)]} {products[random.Next(products.Length)]} {documentCounter}",
                        Description = $"Continuously generated document number {documentCounter} created at {DateTime.UtcNow:yyyy-MM-dd HH:mm:ss} UTC",
                        Category = categories[random.Next(categories.Length)],
                        Value = (decimal)(random.NextDouble() * 5000), // Values up to $5000
                        Timestamp = DateTime.UtcNow
                    };

                    await container!.CreateItemAsync(document, new PartitionKey(document.PartitionKey), cancellationToken: cancellationToken);
                    logger?.LogInformation($"[INSERT] Created document #{documentCounter}: {document.Name} (ID: {document.Id}, Partition: {document.PartitionKey})");

                    documentCounter++;

                    // Wait between insertions (2-8 seconds random interval)
                    var delay = TimeSpan.FromSeconds(random.Next(2000, 8000) / 1000.0);
                    await Task.Delay(delay, cancellationToken);
                }
            }
            catch (OperationCanceledException)
            {
                logger?.LogInformation("Continuous document insertion was cancelled");
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Error in continuous document insertion");
            }
        }

        private static async Task WaitForExitSignal()
        {
            await Task.Run(() =>
            {
                ConsoleKeyInfo keyInfo;
                do
                {
                    keyInfo = Console.ReadKey(true);
                    if (keyInfo.Key == ConsoleKey.Q)
                    {
                        logger?.LogInformation("Exit signal received (Q pressed)");
                        break;
                    }
                    else
                    {
                        logger?.LogInformation($"Key pressed: {keyInfo.Key}. Press 'Q' to quit.");
                    }
                } while (true);
            });
        }

        private static async Task StartPeriodicChangeFeedProcessorRestart(CancellationToken cancellationToken)
        {
            logger?.LogInformation("Starting periodic change feed processor restart task");

            var random = new Random();
            int restartCounter = 1;

            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Wait for a random interval between restarts (30 seconds to 2 minutes)
                    var restartInterval = TimeSpan.FromSeconds(random.Next(30, 120));
                    logger?.LogInformation($"[RESTART] Next change feed processor restart in {restartInterval.TotalSeconds:F0} seconds");
                    
                    await Task.Delay(restartInterval, cancellationToken);

                    if (cancellationToken.IsCancellationRequested)
                        break;

                    logger?.LogInformation($"[RESTART] Initiating change feed processor restart #{restartCounter}");

                    // Stop the current processor
                    if (changeFeedProcessor != null)
                    {
                        logger?.LogInformation("[RESTART] Stopping current change feed processor...");
                        await changeFeedProcessor.StopAsync();
                        changeFeedProcessor = null;
                        logger?.LogInformation("[RESTART] Change feed processor stopped");
                    }

                    // Wait a bit before restarting (simulate maintenance window)
                    var maintenanceDelay = TimeSpan.FromSeconds(random.Next(5, 15));
                    logger?.LogInformation($"[RESTART] Waiting {maintenanceDelay.TotalSeconds:F0} seconds before restart...");
                    await Task.Delay(maintenanceDelay, cancellationToken);

                    if (cancellationToken.IsCancellationRequested)
                        break;

                    // Restart the processor
                    logger?.LogInformation("[RESTART] Starting new change feed processor instance...");
                    await StartChangeFeedProcessor();
                    
                    logger?.LogInformation($"[RESTART] ✓ Change feed processor restart #{restartCounter} completed successfully");
                    restartCounter++;
                }
            }
            catch (OperationCanceledException)
            {
                logger?.LogInformation("Periodic change feed processor restart task was cancelled");
            }
            catch (Exception ex)
            {
                logger?.LogError(ex, "Error in periodic change feed processor restart task");
            }
        }

        private static async Task StartChangeFeedProcessor()
        {
            logger?.LogInformation("Starting Change Feed Processor");

            var processorName = "ContinuousChangeFeedProcessor";
            var instanceName = $"{Environment.MachineName}-{Guid.NewGuid()}";
            var timestamp = DateTime.UtcNow.ToString("HHmmss");

            logger?.LogInformation($"Creating processor instance: {instanceName} at {timestamp}");

            changeFeedProcessor = container!
                .GetChangeFeedProcessorBuilder<SampleDocument>(processorName, HandleChangesAsync)
                .WithInstanceName(instanceName)
                .WithLeaseContainer(leaseContainer!)
                .WithPollInterval(TimeSpan.FromSeconds(5)) // Reduced poll interval for more responsive processing
                .WithStartTime(DateTime.UtcNow.AddMinutes(-5)) // Look back 5 minutes
                .WithMaxItems(50) // Process up to 50 items per batch
                .Build();

            await changeFeedProcessor.StartAsync();
            logger?.LogInformation($"Change Feed Processor '{processorName}' started with instance '{instanceName}'");
            logger?.LogInformation("Change Feed Processor is now monitoring for document changes...");
        }

        private static async Task StopChangeFeedProcessor()
        {
            if (changeFeedProcessor != null)
            {
                logger?.LogInformation("Stopping Change Feed Processor");
                await changeFeedProcessor.StopAsync();
                changeFeedProcessor = null;
                logger?.LogInformation("Change Feed Processor stopped");
            }
        }

        /// <summary>
        /// The delegate receives batches of changes as they are generated in the change feed and can process them.
        /// This method structure is based on the provided HandleChangesAsync implementation.
        /// </summary>
        internal static async Task HandleChangesAsync(IReadOnlyCollection<SampleDocument> changes, CancellationToken cancellationToken)
        {
            using var activity = activitySource.StartActivity(nameof(HandleChangesAsync), ActivityKind.Internal);

            var processorInstance = Environment.MachineName;
            var currentTime = DateTime.UtcNow.ToString("HH:mm:ss");
            
            logger?.LogInformation($"[CHANGE FEED @ {currentTime}] Processing batch of {changes.Count} changes (Instance: {processorInstance})");

            foreach (var item in changes)
            {
                try
                {
                    logger?.LogInformation($"[CHANGE FEED] Processing change for document ID: {item.Id} (Partition: {item.PartitionKey})");

                    // Simulate some processing logic similar to the provided HandleChanges method
                    await ProcessDocumentChange(item, cancellationToken);

                    logger?.LogInformation($"[CHANGE FEED] ✓ Successfully processed document: {item.Name} (ID: {item.Id})");
                }
                catch (Exception ex)
                {
                    logger?.LogError(ex, $"[CHANGE FEED] ✗ Unhandled exception while processing document with ID {item.Id}: {ex.Message}");
                }
            }

            logger?.LogInformation($"[CHANGE FEED @ {currentTime}] Completed processing batch of {changes.Count} changes");
        }

        private static async Task ProcessDocumentChange(SampleDocument document, CancellationToken cancellationToken)
        {
            // Simulate some business logic processing
            // This is where you would implement your specific business logic
            // similar to the ICM incident processing in the provided code

            using var dbActivity = activitySource.StartActivity("ProcessDocument", ActivityKind.Internal);
            dbActivity?.SetTag("document.id", document.Id);
            dbActivity?.SetTag("document.category", document.Category);
            dbActivity?.SetTag("document.partition", document.PartitionKey);

            // Simulate variable processing time based on document category
            var processingTime = document.Category switch
            {
                "Electronics" => 150,
                "Books" => 50,
                "Clothing" => 100,
                "Home" => 200,
                "Sports" => 80,
                _ => 100
            };

            // Simulate some async processing
            await Task.Delay(processingTime, cancellationToken);

            // Simulate some business logic based on the document value
            var processingResult = document.Value switch
            {
                > 1000 => "High-value item - requires approval",
                > 500 => "Medium-value item - standard processing",
                _ => "Low-value item - fast track"
            };

            // Log the processing details with more information
            logger?.LogInformation($"[PROCESSOR] Processed document: {document.Name} | " +
                                  $"Category: {document.Category} | " +
                                  $"Value: {document.Value:C} | " +
                                  $"Result: {processingResult} | " +
                                  $"Processing Time: {processingTime}ms | " +
                                  $"Created: {document.Timestamp:HH:mm:ss}");
        }

        // Add this method to Program class
        private static async Task StartPeriodicSelectStarQueryTask(CancellationToken cancellationToken)
        {
            logger?.LogInformation("Starting periodic SELECT * query task");
            var random = new Random();
            int queryCounter = 1;
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var interval = TimeSpan.FromSeconds(random.Next(15, 45));
                    logger?.LogInformation($"[QUERY] Next SELECT * query in {interval.TotalSeconds:F0} seconds");
                    await Task.Delay(interval, cancellationToken);
                    if (cancellationToken.IsCancellationRequested)
                        break;
                    logger?.LogInformation($"[QUERY] Executing SELECT * FROM c (Query #{queryCounter})");
                    try
                    {
                        var query = new QueryDefinition("SELECT * FROM c");
                        var iterator = container!.GetItemQueryIterator<SampleDocument>(query);
                        int count = 0;
                        double totalRequestCharge = 0;
                        
                        while (iterator.HasMoreResults)
                        {
                            var response = await iterator.ReadNextAsync(cancellationToken);
                            
                            // Log CosmosDiagnostics information
                            logger?.LogInformation($"[QUERY DIAGNOSTICS] Request Charge: {response.RequestCharge} RU");
                            logger?.LogInformation($"[QUERY DIAGNOSTICS] Activity Id: {response.ActivityId}");
                            logger?.LogInformation($"[QUERY DIAGNOSTICS] Status Code: {response.StatusCode}");
                            logger?.LogInformation($"[QUERY DIAGNOSTICS] Continuation Token: {(string.IsNullOrEmpty(response.ContinuationToken) ? "None" : "Present")}");
                            
                            // Log detailed diagnostics
                            var diagnostics = response.Diagnostics;
                            if (diagnostics != null)
                            {
                                logger?.LogInformation($"[QUERY DIAGNOSTICS] Elapsed Time: {diagnostics.GetClientElapsedTime()}");
                                logger?.LogInformation($"[QUERY DIAGNOSTICS] Diagnostics: {diagnostics.ToString()}");
                            }
                            
                            totalRequestCharge += response.RequestCharge;
                            
                            foreach (var doc in response)
                            {
                                count++;
                                // Log only a few sample docs to avoid flooding logs
                                if (count <= 3)
                                {
                                    logger?.LogInformation($"[QUERY] Document: {doc.Id}, Name: {doc.Name}, Partition: {doc.PartitionKey}, Value: {doc.Value}");
                                }
                            }
                        }
                        logger?.LogInformation($"[QUERY] SELECT * FROM c returned {count} documents, Total RU consumed: {totalRequestCharge}");
                    }
                    catch (Exception ex)
                    {
                        logger?.LogError(ex, "Error executing SELECT * query");
                    }
                    queryCounter++;
                }
            }
            catch (OperationCanceledException)
            {
                logger?.LogInformation("Periodic SELECT * query task was cancelled");
            }
        }
    }
}

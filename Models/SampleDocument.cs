using Newtonsoft.Json;

namespace change_feed_processor_debug.Models
{
    public class SampleDocument
    {
        [JsonProperty("id")]
        public string Id { get; set; } = Guid.NewGuid().ToString();

        [JsonProperty("partitionKey")]
        public string PartitionKey { get; set; } = string.Empty;

        [JsonProperty("name")]
        public string Name { get; set; } = string.Empty;

        [JsonProperty("description")]
        public string Description { get; set; } = string.Empty;

        [JsonProperty("timestamp")]
        public DateTime Timestamp { get; set; } = DateTime.UtcNow;

        [JsonProperty("category")]
        public string Category { get; set; } = string.Empty;

        [JsonProperty("value")]
        public decimal Value { get; set; }

        [JsonProperty("_ts")]
        public long TimeStamp { get; set; }
    }
}
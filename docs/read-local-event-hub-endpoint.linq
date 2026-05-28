<Query Kind="Program">
  <NuGetReference>Azure.Messaging.EventHubs</NuGetReference>
  <NuGetReference Version="8.0.5">Npgsql</NuGetReference>
  <Namespace>Azure.Messaging</Namespace>
  <Namespace>System.Threading.Tasks</Namespace>
</Query>

// POC event miner — Postgres outbox + local Event Hubs emulator
// LINQPad: C# Program. Add NuGet: Azure.Messaging.EventHubs, Npgsql
// README walkthrough: ../README.md#verify-jobs-outbox-rows-and-event-hub-events


using System.Text;
using System.Text.Json;
using Azure.Messaging.EventHubs;
using Azure.Messaging.EventHubs.Consumer;
using Npgsql;

// ─── Config (match .env / docker-compose) ───────────────────────────────────
const string Mode = "Both"; // "Outbox" | "EventHub" | "Both"

const string PostgresConnection =
	"Host=localhost;Port=5432;Database=app;Username=airflow;Password=airflow";

// Well-known emulator key (see docker/docker-compose.yml)
const string EventHubConnectionString =
	"Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;" +
	"SharedAccessKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OteiomfmkbI=;" +
	"UseDevelopmentEmulator=true;EntityPath=poc-events";

const string EventHubName = "poc-events";
const string ConsumerGroup = "$Default";

// Optional: filter by harness job id (null = all)
string? ImportJobIdFilter = null; // e.g. "7fd4f7ae-0db2-4d64-b3e9-5e7eb0bc46f8"

// Event Hub tail: max events then stop (0 = run until you cancel)
const int MaxEventHubEvents = 0;
// ─────────────────────────────────────────────────────────────────────────────

void Main()
{
	"=== Import jobs ===".Dump();
	ListImportJobs().Dump();

	if (Mode is "Outbox" or "Both")
	{
		"=== Postgres outbox table ===".Dump();
		MineOutbox().Dump();
	}

	if (Mode is "EventHub" or "Both")
	{
		"\n=== Event Hubs emulator (published only) ===".Dump();
		MineEventHubAsync().GetAwaiter().GetResult();
	}
}

List<OutboxRow> MineOutbox()
{
	var sql = """
		SELECT e.id,
		       e.import_job_id,
		       e.status,
		       e.inserted_at,
		       e.published_at,
		       e.retry_count,
		       e.last_error,
		       e.cloud_event
		FROM outbox e
		WHERE (@job_id::uuid IS NULL OR e.import_job_id = @job_id::uuid)
		ORDER BY e.inserted_at DESC
		LIMIT 50
		""";

	using var conn = new NpgsqlConnection(PostgresConnection);
	conn.Open();

	using var cmd = new NpgsqlCommand(sql, conn);
	cmd.Parameters.AddWithValue("job_id",
		(object?)ImportJobIdFilter ?? DBNull.Value);

	var rows = new List<OutboxRow>();
	using var reader = cmd.ExecuteReader();
	while (reader.Read())
	{
		var cloudJson = reader.GetFieldValue<string>(7);
		using var doc = JsonDocument.Parse(cloudJson);
		var root = doc.RootElement;

		rows.Add(new OutboxRow(
			Id: reader.GetGuid(0),
			ImportJobId: reader.IsDBNull(1) ? null : reader.GetGuid(1),
			Status: reader.GetString(2),
			Type: root.GetProperty("type").GetString()!,
			Subject: root.GetProperty("subject").GetString()!,
			EventId: root.GetProperty("id").GetString()!,
			Time: root.GetProperty("time").GetString()!,
			InsertedAt: reader.GetDateTime(3),
			PublishedAt: reader.IsDBNull(4) ? null : reader.GetDateTime(4),
			RetryCount: reader.GetInt32(5),
			LastError: reader.IsDBNull(6) ? null : reader.GetString(6),
			Data: root.GetProperty("data").GetRawText()
		));
	}

	return rows;
}

List<ImportJobRow> ListImportJobs()
{
	const string sql = """
		SELECT id,
		       filename,
		       stored_path,
		       status,
		       row_count,
		       error,
		       created_at,
		       updated_at
		FROM import_jobs
		ORDER BY created_at DESC
		LIMIT 200
		""";

	using var conn = new NpgsqlConnection(PostgresConnection);
	conn.Open();

	using var cmd = new NpgsqlCommand(sql, conn);
	var rows = new List<ImportJobRow>();
	using var reader = cmd.ExecuteReader();
	while (reader.Read())
	{
		rows.Add(new ImportJobRow(
			Id: reader.GetGuid(0),
			Filename: reader.GetString(1),
			StoredPath: reader.GetString(2),
			Status: reader.GetString(3),
			RowCount: reader.IsDBNull(4) ? null : reader.GetInt32(4),
			Error: reader.IsDBNull(5) ? null : reader.GetString(5),
			CreatedAt: reader.GetDateTime(6),
			UpdatedAt: reader.GetDateTime(7)
		));
	}

	return rows;
}

async Task MineEventHubAsync()
{
	var received = 0;

	await using var consumer = new EventHubConsumerClient(
		ConsumerGroup,
		EventHubConnectionString,
		EventHubName);

	await foreach (var pe in consumer.ReadEventsAsync(
		startReadingAtEarliestEvent: true))
	{
		var decoded = DecodeCloudEvent(pe.Data);
		var jobId = decoded.Data.TryGetProperty("import_job_id", out var j)
			? j.GetString()
			: null;

		if (ImportJobIdFilter != null &&
			!string.Equals(jobId, ImportJobIdFilter, StringComparison.OrdinalIgnoreCase))
			continue;

		var attrs = decoded.Attributes;
		Console.WriteLine(
			$"{attrs.GetValueOrDefault("type")} | {attrs.GetValueOrDefault("subject")} | job={jobId} | {attrs.GetValueOrDefault("id")} @ {attrs.GetValueOrDefault("time")}");
		received++;

		if (MaxEventHubEvents > 0 && received >= MaxEventHubEvents)
			break;
	}

	Console.WriteLine($"--- done ({received} event(s)) ---");
}

static int EventCount = 0;
static DecodedCloudEvent DecodeCloudEvent(EventData eventData)
{
	const string prefix = "cloudEvents:";
	var attrs = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

	if (eventData.Properties != null)
	{
		EventCount++;
		foreach (var (key, value) in eventData.Properties)
		{
			var keyStr = key; // key is already string (IDictionary<string, object>)
			if (!keyStr.StartsWith(prefix, StringComparison.Ordinal))
				continue;

			var name = keyStr[prefix.Length..];
			attrs[name] = value switch
			{
				byte[] b => Encoding.UTF8.GetString(b),
				null => "",
				_ => value.ToString() ?? ""
			};
		}
		if(EventCount % 100 == 0){
			"=====================================".Dump();
			$"Events Processed: {EventCount.ToString()}".Dump();
			"=====================================".Dump();
		}
	}

	var body = eventData.EventBody.ToArray();
	var data = body.Length == 0
		? JsonDocument.Parse("{}").RootElement
		: JsonDocument.Parse(body).RootElement;

	return new DecodedCloudEvent(attrs, data);
}

record ImportJobRow(
	Guid Id,
	string Filename,
	string StoredPath,
	string Status,
	int? RowCount,
	string? Error,
	DateTime CreatedAt,
	DateTime UpdatedAt);

record OutboxRow(
	Guid Id,
	Guid? ImportJobId,
	string Status,
	string Type,
	string Subject,
	string EventId,
	string Time,
	DateTime InsertedAt,
	DateTime? PublishedAt,
	int RetryCount,
	string? LastError,
	string Data);

record DecodedCloudEvent(
	Dictionary<string, string> Attributes,
	JsonElement Data);
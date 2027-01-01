using System.Text.Json;
using Cronos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MySqlConnector;

namespace JobForge;

public interface IJob<T>
{
    Task RunAsync(T input, CancellationToken cancellation);
}

public sealed class JobOptions(string connectionString)
{
    internal string Connection { get; } = connectionString;
    public bool InitializeSchema { get; set; } = true;
    internal Dictionary<string, int> RetryLimits { get; } = new();
    public int HistoryDays { get; set; }
    public int FailureDays { get; set; }
    public int AlertDelaySeconds { get; set; } = 120;
    public int Workers { get; set; } = 2;
    public int Retries { get; set; } = 3;
    public string Queue { get; set; } = "default";
    internal Dictionary<string, (Type Input, Func<IServiceProvider, string, CancellationToken, Task> Run)> Handlers { get; } = new();

    public void Register<T, TJob>(string name, int? retries = null) where TJob : class, IJob<T>
    {
        Jobs.Validate(name);
        if (retries is < 0 or > 50) throw new ArgumentOutOfRangeException(nameof(retries));
        if (retries.HasValue) RetryLimits.Add(name, retries.Value);
        Handlers.Add(name, (typeof(T), async (services, json, token) =>
        {
            await using var scope = services.CreateAsyncScope();
            var job = scope.ServiceProvider.GetRequiredService<TJob>();
            await job.RunAsync(JsonSerializer.Deserialize<T>(json)!, token);
        }
        ));
    }
}

public static class Registration
{
    public static IServiceCollection AddJobForge(this IServiceCollection services, string connectionString, Action<JobOptions> configure)
    {
        var options = new JobOptions(connectionString);
        configure(options);
        Jobs.Validate(options.Queue);
        if (options.HistoryDays is < 0 or > 36500 || options.FailureDays is < 0 or > 36500 || options.AlertDelaySeconds < 1)
            throw new ArgumentException("Retention must be 0–36500 days and alert delay must be positive.");
        services.AddHealthChecks().AddCheck<JobForgeHealth>("jobforge", tags: ["jobs"]);
        if (options.Workers is < 0 or > 128 || options.Retries is < 0 or > 50 ||
            string.IsNullOrWhiteSpace(new MySqlConnectionStringBuilder(connectionString).Database))
            throw new ArgumentException("Specify a database, 0–128 workers and 0–50 retries.");
        return services.AddSingleton(options).AddSingleton<Jobs>().AddHostedService<Server>();
    }
}

public sealed record JobInfo(long Id, string Handler, string Queue, string State, DateTime DueUtc, int Attempts, string? Error, string? Schedule);
public sealed record ScheduleInfo(string Name, string Handler, string Queue, string Cron, DateTime? NextUtc);

public sealed partial class Jobs(JobOptions options)
{
    internal static void Validate(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Length > 100 || value.Any(c => !char.IsAsciiLetterOrDigit(c) && !"._-".Contains(c)))
            throw new ArgumentException("Use 1–100 letters, digits, periods, hyphens or underscores.");
    }

    internal async Task<MySqlConnection> Open()
    {
        var db = new MySqlConnection(options.Connection);
        try { await db.OpenAsync(); return db; }
        catch { await db.DisposeAsync(); throw; }
    }

    internal static MySqlCommand Sql(MySqlConnection db, string sql, params object?[] values)
    {
        var cmd = new MySqlCommand(sql, db);
        for (int i = 0; i < values.Length; i++) cmd.Parameters.AddWithValue("@p" + i, values[i]);
        return cmd;
    }

    internal async Task<int> Execute(string sql, params object?[] values)
    {
        await using var db = await Open();
        using var cmd = Sql(db, sql, values);
        // A deadlock rolls back this statement. Retry the write, never the handler.
        for (int retry = 0; ; retry++)
        {
            try { return await cmd.ExecuteNonQueryAsync(); }
            catch (MySqlException ex) when (ex.Number == 1213 && retry < 3)
            {
                await Task.Delay(Random.Shared.Next(20, 100) * (retry + 1));
            }
        }
    }

    internal async Task Initialize()
    {
        if (!options.InitializeSchema) return;
        using var reader = new StreamReader(typeof(Jobs).Assembly.GetManifestResourceStream("JobForge.schema.sql")!);
        await Execute(await reader.ReadToEndAsync());
    }

    internal long LastPoll;
    public bool Online => Interlocked.Read(ref LastPoll) > DateTime.UtcNow.AddMinutes(-2).Ticks;

    string Payload<T>(string handler, T data, string? queue)
    {
        Validate(queue ?? options.Queue);
        if (!options.Handlers.TryGetValue(handler, out var h) || h.Input != typeof(T))
            throw new ArgumentException("Unknown handler or incorrect payload type.");
        return JsonSerializer.Serialize(data);
    }

    public async Task<long> EnqueueAsync<T>(string handler, T data, TimeSpan delay = default, string? queue = null)
    {
        if (delay < TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(delay));
        await using var db = await Open();
        using var cmd = Sql(db, "INSERT INTO jf_jobs(handler,queue,payload,due) VALUES(@p0,@p1,@p2,@p3)",
            handler, queue ?? options.Queue, Payload(handler, data, queue), DateTime.UtcNow + delay);
        await cmd.ExecuteNonQueryAsync();
        return cmd.LastInsertedId;
    }

    public Task RecurringAsync<T>(string name, string handler, T data, string cron, string? queue = null)
    {
        Validate(name);
        var next = CronExpression.Parse(cron).GetNextOccurrence(DateTime.UtcNow) ?? throw new ArgumentException("No future occurrence.");
        return Execute("""
            INSERT INTO jf_schedules(name,handler,queue,payload,cron,next_due) VALUES(@p0,@p1,@p2,@p3,@p4,@p5)
            ON DUPLICATE KEY UPDATE handler=@p1,queue=@p2,payload=@p3,next_due=IF(cron=@p4,next_due,@p5),cron=@p4
            """, name, handler, queue ?? options.Queue, Payload(handler, data, queue), cron, next);
    }

    public Task<int> RemoveScheduleAsync(string name) => Execute("DELETE FROM jf_schedules WHERE name=@p0", name);
    public Task<int> CancelAsync(long id) => Execute("UPDATE jf_jobs SET state='cancelled',finished_utc=UTC_TIMESTAMP(6) WHERE id=@p0 AND state='queued'", id);
    public Task<int> RetryAsync(long id) => Execute("UPDATE jf_jobs SET state='queued',legacy_history=FALSE,finished_utc=NULL,attempts=0,error_type=NULL,due=UTC_TIMESTAMP(6) WHERE id=@p0 AND state IN ('failed','cancelled')", id);

    async Task<List<T>> Read<T>(string sql, Func<MySqlDataReader, T> map, params object?[] args)
    {
        await using var db = await Open();
        using var cmd = Sql(db, sql, args);
        await using var reader = await cmd.ExecuteReaderAsync();
        List<T> rows = [];
        while (await reader.ReadAsync()) rows.Add(map(reader));
        return rows;
    }

    const string Columns = "SELECT id,handler,queue,state,due,attempts,error_type,schedule_name FROM jf_jobs ";
    static JobInfo Map(MySqlDataReader r) => new(r.GetInt64(0), r.GetString(1), r.GetString(2), r.GetString(3),
        DateTime.SpecifyKind(r.GetDateTime(4), DateTimeKind.Utc), r.GetInt32(5), r[6] as string, r[7] as string);
    public Task<List<JobInfo>> RecentAsync() => Read(Columns + "ORDER BY id DESC LIMIT 100", Map);
    public async Task<JobInfo?> GetAsync(long id) => (await Read(Columns + "WHERE id=@p0", Map, id)).SingleOrDefault();
    public Task<List<ScheduleInfo>> SchedulesAsync() => Read("SELECT name,handler,queue,cron,next_due FROM jf_schedules ORDER BY next_due",
        r => new ScheduleInfo(r.GetString(0), r.GetString(1), r.GetString(2), r.GetString(3),
            r.IsDBNull(4) ? null : DateTime.SpecifyKind(r.GetDateTime(4), DateTimeKind.Utc)));
}

using JobForge;
using MySqlConnector;
using System.Security.Claims;
using System.Collections.Concurrent;

var connection = Environment.GetEnvironmentVariable("JF_TEST") ?? throw new Exception("Set JF_TEST to a disposable database");
var builder = WebApplication.CreateBuilder();
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.Services.AddScoped<Probe>();
builder.Services.AddJobForge(connection, o =>
{
    o.Register<string, Probe>("probe", retries: 1);
    o.Retries = 3;
    o.Workers = 4;
    o.Queue = Guid.NewGuid().ToString("N");
});
builder.Services.AddAntiforgery();
builder.Services.AddAuthorizationBuilder().AddPolicy("test", p => p.RequireRole("test"));
await using var app = builder.Build();
app.Use(async (ctx, next) =>
{
    ctx.User = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, "tester"), new Claim(ClaimTypes.Role, "test")], "test"));
    await next();
});
app.UseAuthorization();
app.MapJobForgeDashboard("/jobs", "test");
app.Urls.Add("http://127.0.0.1:0");
await app.StartAsync();
try
{
    var jobs = app.Services.GetRequiredService<Jobs>();
    async Task WaitFor(long id, string state)
    {
        for (int i = 0; i < 100; i++)
        {
            if ((await jobs.GetAsync(id))?.State == state) return;
            await Task.Delay(100);
        }
        throw new Exception($"Expected {state} for {id}");
    }
    var delayed = await jobs.EnqueueAsync("probe", "later", TimeSpan.FromMinutes(30));
    using var http = new HttpClient();
    var url = app.Urls.Single() + "/jobs";
    var html = await http.GetStringAsync(url);
    if (!html.Contains($"#{delayed}") || (int)(await http.PostAsync(url, new FormUrlEncodedContent(
        new Dictionary<string, string> { { "id", delayed.ToString() }, { "action", "Cancel" } }))).StatusCode != 400)
        throw new Exception("Dashboard validation");
    await jobs.CancelAsync(delayed);
    await WaitFor(delayed, "cancelled");
    await jobs.RetryAsync(delayed);
    await WaitFor(delayed, "succeeded");
    var batch = await Task.WhenAll(Enumerable.Range(0, 100).Select(i => jobs.EnqueueAsync("probe", i.ToString())));
    var retry = await jobs.EnqueueAsync("probe", "retry");
    var failed = await jobs.EnqueueAsync("probe", "fail");
    var lost = await jobs.EnqueueAsync("probe", "lost", TimeSpan.FromHours(1));
    await jobs.RecurringAsync("test", "probe", "tick", "0 0 1 1 *");
    await using var db = new MySqlConnection(connection);
    await db.OpenAsync();
    using var cmd = new MySqlCommand("""
        UPDATE jf_jobs SET state='running',lease_until=UTC_TIMESTAMP()-INTERVAL 1 SECOND WHERE id=@id;
        UPDATE jf_schedules SET next_due=UTC_TIMESTAMP()-INTERVAL 1 SECOND WHERE name='test'
        """, db);
    cmd.Parameters.AddWithValue("@id", lost);
    await cmd.ExecuteNonQueryAsync();
    foreach (var id in batch) await WaitFor(id, "succeeded");
    await WaitFor(lost, "succeeded");
    await WaitFor(retry, "succeeded");
    await WaitFor(failed, "failed");
    for (int i = 0; i < 50 && !Probe.Count.ContainsKey("tick"); i++) await Task.Delay(100);
    await jobs.RemoveScheduleAsync("test");
    if (Probe.Count["retry"] != 2 || Probe.Count["fail"] != 2 || Probe.Count["tick"] != 1 ||
        Enumerable.Range(0, 100).Any(i => Probe.Count[i.ToString()] != 1)) throw new Exception("Unexpected execution counts");
    var health = await jobs.MonitorAsync();
    if (!health.Online || health.Status != "Degraded" || health.Failed < 1 || health.Succeeded < 100)
        throw new Exception("Unexpected queue health after failure");

    // Use a queue without workers so stale leases and retries remain available for inspection.
    string queue = Guid.NewGuid().ToString("N");
    var policy = new JobOptions(connection) { Queue = queue, Workers = 0, HistoryDays = 30, FailureDays = 90 };
    var isolated = new Jobs(policy);
    using var seed = new MySqlCommand("""
        INSERT INTO jf_jobs(handler,queue,state,finished_utc,due,attempts,lease_until) VALUES
        ('probe',@q,'succeeded',UTC_TIMESTAMP()-INTERVAL 31 DAY,UTC_TIMESTAMP(),1,NULL),
        ('probe',@q,'cancelled',UTC_TIMESTAMP()-INTERVAL 31 DAY,UTC_TIMESTAMP(),0,NULL),
        ('probe',@q,'failed',UTC_TIMESTAMP()-INTERVAL 91 DAY,UTC_TIMESTAMP(),2,NULL),
        ('probe',@q,'failed',UTC_TIMESTAMP()-INTERVAL 31 DAY,UTC_TIMESTAMP(),2,NULL),
        ('probe',@q,'succeeded',NULL,UTC_TIMESTAMP(),1,NULL),
        ('probe',@q,'queued',UTC_TIMESTAMP()-INTERVAL 99 DAY,UTC_TIMESTAMP()-INTERVAL 1 HOUR,2,NULL),
        ('probe',@q,'running',UTC_TIMESTAMP()-INTERVAL 99 DAY,UTC_TIMESTAMP(),1,UTC_TIMESTAMP()-INTERVAL 1 SECOND)
        """, db);
    seed.Parameters.AddWithValue("@q", queue);
    await seed.ExecuteNonQueryAsync();
    if (await new Jobs(new JobOptions(connection) { Queue = queue }).PruneAsync() != 0 ||
        await isolated.PruneAsync() != 3 || await isolated.PruneAsync() != 0)
        throw new Exception("Retention windows or disabled policy");
    var stale = await isolated.MonitorAsync();
    if (stale.Status != "Unhealthy" || stale.Ready != 1 || stale.Expired != 1 ||
        stale.Retrying != 1 || stale.LagSeconds < 3600 || stale.Succeeded != 0)
        throw new Exception("Stale queue or legacy completion counts");
    using var remaining = new MySqlCommand("SELECT COUNT(*) FROM jf_jobs WHERE queue=@q", db);
    remaining.Parameters.AddWithValue("@q", queue);
    if (Convert.ToInt32(await remaining.ExecuteScalarAsync()) != 4 || (await jobs.GetAsync(failed))?.State != "failed")
        throw new Exception("Incorrect retention scope");
    Console.WriteLine("JobForge integration checks passed");
}
finally { await app.StopAsync(); }

class Probe : IJob<string>
{
    public static ConcurrentDictionary<string, int> Count = new();
    public Task RunAsync(string input, CancellationToken token)
    {
        int count = Count.AddOrUpdate(input, 1, (_, n) => n + 1);
        if (input == "fail" || (input == "retry" && count == 1)) throw new InvalidOperationException();
        return Task.CompletedTask;
    }
}

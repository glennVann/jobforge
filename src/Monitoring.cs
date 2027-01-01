using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;

namespace JobForge;

public sealed record QueueHealth(string Queue, string Status, bool Online, long Ready, long Running,
    long Retrying, long Expired, long LagSeconds, long ScheduleLagSeconds, long Succeeded, long Failed,
    int HistoryDays, int FailureDays, bool CleanupFailed);

public sealed partial class Jobs
{
    internal volatile bool CleanupFailed;

    public async Task<QueueHealth> MonitorAsync()
    {
        await using var db = await Open();
        using var cmd = Sql(db, """
            SELECT
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='queued' AND due<=UTC_TIMESTAMP(6)),
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='running'),
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='queued' AND attempts>0),
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='running' AND lease_until<=UTC_TIMESTAMP(6)),
              (SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(due),UTC_TIMESTAMP(6)),0) FROM jf_jobs
                 WHERE queue=@p0 AND state='queued' AND due<=UTC_TIMESTAMP(6)),
              (SELECT COALESCE(TIMESTAMPDIFF(SECOND,MIN(next_due),UTC_TIMESTAMP(6)),0) FROM jf_schedules
                 WHERE queue=@p0 AND next_due<=UTC_TIMESTAMP(6)),
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='succeeded' AND legacy_history=FALSE AND finished_utc>=UTC_TIMESTAMP(6)-INTERVAL 1 DAY),
              (SELECT COUNT(*) FROM jf_jobs WHERE queue=@p0 AND state='failed' AND legacy_history=FALSE AND finished_utc>=UTC_TIMESTAMP(6)-INTERVAL 1 DAY)
            """, options.Queue);
        await using var r = await cmd.ExecuteReaderAsync();
        await r.ReadAsync();
        var online = Online;
        var status = (!online && options.Workers > 0) || r.GetInt64(3) > 0 ||
            Math.Max(r.GetInt64(4), r.GetInt64(5)) >= options.AlertDelaySeconds ? "Unhealthy" :
            CleanupFailed || r.GetInt64(7) > 0 ? "Degraded" : "Healthy";
        return new(options.Queue, status, online, r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), r.GetInt64(3),
            r.GetInt64(4), r.GetInt64(5), r.GetInt64(6), r.GetInt64(7), options.HistoryDays, options.FailureDays, CleanupFailed);
    }

    // One bounded pass per state. Check state and age inside each write so retries are safe.
    public async Task<int> PruneAsync(CancellationToken token = default)
    {
        int removed = 0;
        foreach (var state in new[] { "succeeded", "cancelled", "failed" })
        {
            var days = state == "failed" ? options.FailureDays : options.HistoryDays;
            if (days == 0) continue;
            token.ThrowIfCancellationRequested();
            await Execute("""
                UPDATE jf_jobs SET finished_utc=UTC_TIMESTAMP(6),legacy_history=TRUE
                WHERE queue=@p0 AND state=@p1 AND finished_utc IS NULL LIMIT 500
                """, options.Queue, state);
            removed += await Execute("""
                DELETE FROM jf_jobs WHERE queue=@p0 AND state=@p1
                  AND finished_utc < UTC_TIMESTAMP(6)-INTERVAL @p2 DAY
                ORDER BY finished_utc,id LIMIT 500
                """, options.Queue, state, days);
        }
        return removed;
    }
}

internal sealed class JobForgeHealth(Jobs jobs) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken)
    {
        var health = await jobs.MonitorAsync();
        return health.Status switch
        {
            "Healthy" => HealthCheckResult.Healthy(),
            "Degraded" => HealthCheckResult.Degraded("Recent job failures or retention error"),
            _ => HealthCheckResult.Unhealthy("Check scheduler, leases and queue lag")
        };
    }
}

internal sealed partial class Server
{
    async Task Monitor(CancellationToken token)
    {
        var nextCleanup = DateTime.MinValue;
        string? previous = null;
        while (!token.IsCancellationRequested)
        {
            await Task.Delay(TimeSpan.FromSeconds(previous is null ? 2 : 30), token);
            if (DateTime.UtcNow >= nextCleanup)
            {
                nextCleanup = DateTime.UtcNow.AddMinutes(5);
                try
                {
                    int count = await jobs.PruneAsync(token);
                    jobs.CleanupFailed = false;
                    if (count > 0) logger.LogInformation("JobForge removed {Count} expired jobs from {Queue}", count, options.Queue);
                }
                catch (Exception ex) when (!token.IsCancellationRequested)
                {
                    jobs.CleanupFailed = true;
                    logger.LogError(ex, "JobForge retention failed for {Queue}", options.Queue);
                }
            }
            try
            {
                var h = await jobs.MonitorAsync();
                if (previous != h.Status)
                    logger.Log(h.Status == "Healthy" ? LogLevel.Information : h.Status == "Degraded" ? LogLevel.Warning : LogLevel.Error,
                        "JobForge {Queue} {Status}: ready {Ready}, running {Running}, expired leases {Expired}, queue lag {Lag}s, schedule lag {ScheduleLag}s, failures in 24h {Failed}",
                        h.Queue, h.Status, h.Ready, h.Running, h.Expired, h.LagSeconds, h.ScheduleLagSeconds, h.Failed);
                previous = h.Status;
            }
            catch (Exception ex)
            {
                previous = "Unavailable";
                logger.LogError(ex, "JobForge monitoring unavailable for {Queue}", options.Queue);
            }
        }
    }
}

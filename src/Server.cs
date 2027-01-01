using Cronos;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using static JobForge.Jobs;

namespace JobForge;

internal sealed partial class Server(Jobs jobs, JobOptions options, IServiceProvider services, ILogger<Server> logger) : BackgroundService
{
    public override async Task StartAsync(CancellationToken token)
    {
        await jobs.Initialize();
        await base.StartAsync(token);
    }

    protected override Task ExecuteAsync(CancellationToken token) =>
        Task.WhenAll(Enumerable.Range(0, options.Workers).Select(_ => Loop(RunOne, token))
            .Concat(options.Workers == 0 ? [] : new[] { Loop(Schedule, token), Monitor(token) }));

    async Task Loop(Func<CancellationToken, Task<bool>> work, CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try { if (await work(token)) continue; }
            catch (OperationCanceledException) when (token.IsCancellationRequested) { return; }
            catch (Exception ex) { logger.LogError(ex, "JobForge worker error"); }
            await Task.Delay(500, token);
        }
    }

    // Lock and advance the schedule in the same transaction as its durable enqueue.
    async Task<bool> Schedule(CancellationToken token)
    {
        await using var db = await jobs.Open();
        await using var tx = await db.BeginTransactionAsync(token);
        using var select = Sql(db, "SELECT name,cron FROM jf_schedules WHERE queue=@p0 AND next_due<=UTC_TIMESTAMP(6) ORDER BY next_due LIMIT 1 FOR UPDATE SKIP LOCKED", options.Queue);
        select.Transaction = tx;
        string name, cron;
        await using (var reader = await select.ExecuteReaderAsync(token))
        {
            Interlocked.Exchange(ref jobs.LastPoll, DateTime.UtcNow.Ticks);
            if (!await reader.ReadAsync(token)) return false;
            name = reader.GetString(0);
            cron = reader.GetString(1);
        }
        var next = CronExpression.Parse(cron).GetNextOccurrence(DateTime.UtcNow);
        using var advance = Sql(db, """
            INSERT INTO jf_jobs(handler,queue,payload,due,schedule_name)
            SELECT handler,queue,payload,next_due,name FROM jf_schedules WHERE name=@p0;
            UPDATE jf_schedules SET next_due=@p1 WHERE name=@p0
            """, name, next);
        advance.Transaction = tx;
        await advance.ExecuteNonQueryAsync(token);
        await tx.CommitAsync(token);
        return true;
    }

    async Task Renew(long id, string owner, CancellationTokenSource execution)
    {
        try
        {
            while (true)
            {
                await Task.Delay(15000, execution.Token);
                if (await jobs.Execute("UPDATE jf_jobs SET lease_until=UTC_TIMESTAMP(6)+INTERVAL 60 SECOND WHERE id=@p0 AND owner=@p1", id, owner) == 0)
                {
                    execution.Cancel();
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (execution.IsCancellationRequested) { }
        catch (Exception ex) { logger.LogError(ex, "Lease renewal failed for {Id}", id); execution.Cancel(); }
    }

    async Task<bool> RunOne(CancellationToken token)
    {
        string owner = Guid.NewGuid().ToString("N");
        long id;
        string handler, payload;
        int attempts;
        await using (var db = await jobs.Open())
        {
            // Lock just one candidate, skipping other workers' claims and completions.
            await using var tx = await db.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, token);
            using var select = Sql(db, """
                SELECT id,handler,payload,attempts FROM jf_jobs
                WHERE queue=@p0 AND ((state='queued' AND due<=UTC_TIMESTAMP(6))
                  OR (state='running' AND lease_until<=UTC_TIMESTAMP(6)))
                ORDER BY due,id LIMIT 1 FOR UPDATE SKIP LOCKED
                """, options.Queue);
            select.Transaction = tx;
            await using (var reader = await select.ExecuteReaderAsync(token))
            {
                if (!await reader.ReadAsync(token)) return false;
                id = reader.GetInt64(0);
                handler = reader.GetString(1);
                payload = reader.GetString(2);
                attempts = reader.GetInt32(3) + 1;
            }
            using var claim = Sql(db, """
                UPDATE jf_jobs SET owner=@p0,lease_until=UTC_TIMESTAMP(6)+INTERVAL 60 SECOND,
                    state='running', attempts=attempts+1 WHERE id=@p1
                """, owner, id);
            claim.Transaction = tx;
            await claim.ExecuteNonQueryAsync(token);
            await tx.CommitAsync(token);
        }

        using var execution = CancellationTokenSource.CreateLinkedTokenSource(token);
        var heartbeat = Renew(id, owner, execution);
        string state = "succeeded";
        string? error = null;
        try
        {
            await options.Handlers[handler].Run(services, payload, execution.Token);
        }
        catch (OperationCanceledException) when (execution.IsCancellationRequested) { return false; }
        catch (Exception ex)
        {
            state = attempts <= options.RetryLimits.GetValueOrDefault(handler, options.Retries) ? "queued" : "failed";
            error = ex.GetType().Name;
            logger.LogWarning(ex, "Job {Id} failed on attempt {Attempt}", id, attempts);
        }
        finally { execution.Cancel(); await heartbeat; }

        await jobs.Execute("""
            UPDATE jf_jobs SET state=@p0,error_type=@p1,owner=NULL,lease_until=NULL,
            finished_utc=IF(@p0='queued',NULL,UTC_TIMESTAMP(6)),
            due=IF(@p0='queued',UTC_TIMESTAMP(6)+INTERVAL @p2 SECOND,due)
            WHERE id=@p3 AND owner=@p4
            """, state, error, 1 << Math.Min(attempts - 1, 10), id, owner);
        return true;
    }
}

# JobForge

JobForge is a background job scheduler for ASP.NET Core on .NET 10. It stores jobs in MariaDB so queued work survives application restarts.

Use typed handlers to run jobs immediately, after a delay, or on a UTC cron schedule. Workers can process jobs concurrently and retry failed attempts with exponential backoff. Built-in health checks report queue delays and expired leases. An optional dashboard lets authorized operators inspect jobs, cancel queued work, and retry failures.

## Install the preview

Download [JobForge 0.1.0-preview.4](https://github.com/glennVann/jobforge/releases/tag/v0.1.0-preview.4) and place the .nupkg in a local directory. Register that directory as a NuGet source alongside nuget.org, then run

```sh
dotnet add package JobForge --version 0.1.0-preview.4
```

## Build and install locally

Run from the repository root with the .NET 10 SDK.

```sh
dotnet pack src -c Release -o artifacts
dotnet restore sample --source "$PWD/artifacts" --source https://api.nuget.org/v3/index.json
dotnet build sample --no-restore
```

For another ASP.NET Core project, register the artifacts directory as a NuGet source alongside nuget.org and install JobForge version 0.1.0-preview.4. Supply ConnectionStrings__Jobs through your environment or secret store. Use a dedicated existing database on MariaDB 10.6+ with InnoDB, CREATE, ALTER, SELECT, INSERT, UPDATE and DELETE. On host startup the library creates jf_jobs and jf_schedules. Do not share these tables between unrelated applications.

```csharp
using JobForge;

builder.Services.AddScoped<PrintJob>();
builder.Services.AddJobForge(builder.Configuration.GetConnectionString("Jobs")!, options =>
{
    options.Workers = 4;
    options.Retries = 3;
    options.Register<string, PrintJob>("print");
});
```

Implement IJob<string>.RunAsync(string input, CancellationToken cancellation) on PrintJob. Inject Jobs in an endpoint or service after host startup.

```csharp
long id = await jobs.EnqueueAsync("print", "Hello");
await jobs.EnqueueAsync("print", "Later", TimeSpan.FromMinutes(5));
await jobs.RecurringAsync("hourly", "print", "Tick", "0 * * * *");
var status = await jobs.GetAsync(id);
await jobs.RemoveScheduleAsync("hourly");
```

Run the sample with dotnet run --project sample --no-restore. It prints two messages and schedules a tick each minute. Its cookie scheme has no login endpoint. To use the dashboard, configure your host's authentication and a policy for trusted operators, register AddAntiforgery(), then call app.MapJobForgeDashboard("/jobs", "operator") before app.Run(). The sample requires the JobsAdmin role. Dashboard access covers all queues. POST actions require an antiforgery token.

## Execution contract

- Each host processes one queue (default "default"). Set Workers to 0 for producers. Use the queue argument to target another worker pool. Register compatible named handlers and payload types on every participating host.
- Delivery is at least once. Make effects idempotent. Workers renew a 60-second lease every 15 seconds. Expired work can run again, including after shutdown. Handler exceptions trigger exponential delays starting at one second, capped at 1,024 seconds. Cancellation applies to queued jobs only. Manual retry resets attempts.
- Use synchronized UTC clocks. Five-field cron expressions coalesce missed occurrences into one job. Removing a schedule leaves existing jobs intact.
- Payloads are JSON stored in plaintext. Avoid secrets. Exceptions go to host logs. The dashboard shows only the error type. Completed rows remain indefinitely unless retention is enabled. Plan retention, backups and schema upgrades before production.
- This preview has no bundled redistribution license.

## Integration tests

Set JF_TEST to a disposable empty MariaDB connection string and run dotnet run --project tests. The test host binds to loopback with a synthetic operator, executes jobs and modifies test data. Never target a live database.

For restricted database roles, apply src/schema.sql as the owner and set options.InitializeSchema = false. Workers need SELECT, INSERT and UPDATE on both tables. Removing schedules also requires DELETE on jf_schedules. Set a per-handler retry limit with options.Register<string, PrintJob>("print", retries: 2). Jobs.Online reports whether this process polled the schedule table in the last two minutes.

## Monitoring and retention

The registered ASP.NET Core health check is named jobforge and tagged jobs. Map it through your host's health endpoint. Jobs.MonitorAsync() returns the configured queue's snapshot, including pending retry count, expired leases, oldest ready job and schedule delays, and 24-hour terminal outcomes. A producer-only host cannot verify remote worker heartbeats. Monitor a worker host for scheduler liveness. The embedded dashboard shows the configured queue's health above its cross-queue lists.

Set options.HistoryDays for successful and cancelled jobs, options.FailureDays for failed jobs, and options.AlertDelaySeconds for queue and schedule delay alerts (120 by default). Both retention settings default to 0, which keeps records indefinitely. Positive windows use UTC completion time. Automatic cleanup requires DELETE on jf_jobs and runs on worker hosts every five minutes. Jobs.PruneAsync() performs one pass manually. A pass removes at most 500 rows per terminal state for this queue. Legacy terminal jobs get a full window from first cleanup and are excluded from daily counts. Retrying a job clears its completion time. Back up records before enabling or shortening retention.

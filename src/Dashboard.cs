using Microsoft.AspNetCore.Antiforgery;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using static System.Net.WebUtility;

namespace JobForge;

public static class Dashboard
{
    public static void MapJobForgeDashboard(this IEndpointRouteBuilder endpoints, string path, string policy)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(policy);
        var group = endpoints.MapGroup(path).RequireAuthorization(policy);
        group.MapGet("/", async (Jobs jobs, HttpContext ctx, IAntiforgery csrf) =>
        {
            var health = await jobs.MonitorAsync();
            var token = csrf.GetAndStoreTokens(ctx);
            string ActionFor(JobInfo j)
            {
                var action = j.State switch { "queued" => "Cancel", "failed" or "cancelled" => "Retry", _ => null };
                return action == null ? "" : $"""
                    <form method="post"><input type="hidden" name="{HtmlEncode(token.FormFieldName)}" value="{HtmlEncode(token.RequestToken)}">
                    <input type="hidden" name="id" value="{j.Id}"><button name="action" value="{action}">{action}</button></form>
                    """;
            }
            var rows = (await jobs.RecentAsync()).Select(j => $"""
                <tr><td>#{j.Id}<td>{HtmlEncode(j.Handler)}<br><small>{HtmlEncode(j.Schedule)}</small><td>{HtmlEncode(j.Queue)}
                <td>{HtmlEncode(j.State)}<td>{j.DueUtc:u}<td>{j.Attempts}<td>{HtmlEncode(j.Error)}<td>{ActionFor(j)}
                """);
            var schedules = (await jobs.SchedulesAsync()).Select(s =>
                $"<tr><td>{HtmlEncode(s.Name)}<td>{HtmlEncode(s.Handler)}<td>{HtmlEncode(s.Queue)}<td>{HtmlEncode(s.Cron)}<td>{s.NextUtc:u}");
            ctx.Response.Headers.ContentSecurityPolicy = "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; form-action 'self'";
            return Results.Content($$"""
                <!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width">
                <meta http-equiv="refresh" content="10"><title>JobForge</title>
                <style>body{font:15px system-ui;background:#f4f7fa;color:#193043;margin:4vw auto;padding:0 4vw;max-width:1150px}
                section{overflow:auto;background:white;border-radius:12px}table{border-collapse:collapse;width:100%;text-align:left}
                th,td{padding:14px;border-bottom:1px solid #e4edf5;white-space:nowrap}th,button{background:#164559;color:white}
                button{border:0;border-radius:6px;padding:7px 14px;cursor:pointer}small{color:#42697b}h2{margin-top:2em}</style>
                <h1>JobForge</h1>UTC · Refreshes every 10 seconds
                <h2>{{HtmlEncode(health.Status)}} · {{HtmlEncode(health.Queue)}}</h2>
                <p>{{health.Running}} running · {{health.Ready}} ready · {{health.Retrying}} retrying · {{health.Expired}} expired leases · {{health.LagSeconds}}s backlog</p>
                <p>Last 24 hours · {{health.Succeeded}} succeeded · {{health.Failed}} failed</p>
                <h2>Recurring schedules</h2><section><table><tr><th>Name<th>Handler<th>Queue<th>Cron<th>Next run
                {{string.Concat(schedules)}}</table></section>
                <h2>Latest 100 jobs</h2><section><table><tr><th>ID<th>Handler<th>Queue<th>Status<th>Due<th>Attempts<th>Error<th>Action
                {{string.Concat(rows)}}</table></section></html>
                """, "text/html; charset=utf-8");
        });
        group.MapPost("/", async Task<IResult> (Jobs jobs, HttpContext ctx, IAntiforgery csrf) =>
        {
            if (!await csrf.IsRequestValidAsync(ctx)) return Results.BadRequest();
            var form = await ctx.Request.ReadFormAsync();
            if (!long.TryParse(form["id"], out var id)) return Results.BadRequest();
            switch (form["action"].ToString())
            {
                case "Retry": await jobs.RetryAsync(id); break;
                case "Cancel": await jobs.CancelAsync(id); break;
                default: return Results.BadRequest();
            }
            return Results.LocalRedirect(ctx.Request.PathBase.Add(ctx.Request.Path).ToUriComponent());
        });
    }
}

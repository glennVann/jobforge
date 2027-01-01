using JobForge;
using Microsoft.AspNetCore.Authentication.Cookies;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddScoped<PrintJob>();
builder.Services.AddJobForge(builder.Configuration.GetConnectionString("Jobs") ??
    throw new InvalidOperationException("Set ConnectionStrings__Jobs"), o => o.Register<string,PrintJob>("print"));
builder.Services.AddAuthentication(CookieAuthenticationDefaults.AuthenticationScheme).AddCookie();
builder.Services.AddAuthorizationBuilder().AddPolicy("operator", p => p.RequireRole("JobsAdmin"));
builder.Services.AddAntiforgery();
var app = builder.Build();
app.MapJobForgeDashboard("/jobs","operator");
await app.StartAsync();
var jobs = app.Services.GetRequiredService<Jobs>();
await jobs.EnqueueAsync("print","Hello");
await jobs.EnqueueAsync("print","Delayed",TimeSpan.FromSeconds(5));
await jobs.RecurringAsync("minute","print","Tick","* * * * *");
await app.WaitForShutdownAsync();

class PrintJob : IJob<string>
{
    public Task RunAsync(string input,CancellationToken cancellation)
    {
        Console.WriteLine(input);
        return Task.CompletedTask;
    }
}

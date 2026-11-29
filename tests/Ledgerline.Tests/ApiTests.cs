using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Ledgerline.Samples;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;

namespace Ledgerline.Tests;

/// <summary>The real API host with its real background worker, in memory.</summary>
public sealed class ApiTests(WebApplicationFactory<Program> factory) : IClassFixture<WebApplicationFactory<Program>>
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };

    [Fact]
    public async Task Lists_the_generated_workflows()
    {
        var workflows = await factory.CreateClient().GetFromJsonAsync<JsonElement>("/workflows", Json, TestContext.Current.CancellationToken);
        Assert.Equal(["invoice-approval", "missed-call-recovery"], workflows.EnumerateArray().Select(w => w.GetProperty("name").GetString()));
    }

    [Fact]
    public async Task Starts_a_run_over_http_and_the_background_worker_finishes_it()
    {
        var ct = TestContext.Current.CancellationToken;
        factory.Services.GetRequiredService<FakeFinanceSystem>().AddPurchaseOrder("PO-API", 10_000m);
        var http = factory.CreateClient();
        var invoice = new Invoice("INV-API-1", "Coastal Linen", "PO-API", 1_200m, "finance@example.test");

        using var first = await PostAsync(http, "/workflows/invoice-approval/runs", invoice, "inv-api-1", ct);
        using var again = await PostAsync(http, "/workflows/invoice-approval/runs", invoice, "inv-api-1", ct);
        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
        var runId = (await first.Content.ReadFromJsonAsync<JsonElement>(Json, ct)).GetProperty("runId").GetGuid();
        Assert.Equal(runId, (await again.Content.ReadFromJsonAsync<JsonElement>(Json, ct)).GetProperty("runId").GetGuid());

        JsonElement run = default;
        for (var i = 0; i < 100; i++)
        {
            run = await http.GetFromJsonAsync<JsonElement>($"/runs/{runId}", Json, ct);
            if (run.GetProperty("status").GetString() == "Completed")
            {
                break;
            }

            await Task.Delay(100, ct);
        }

        Assert.Equal("Completed", run.GetProperty("status").GetString());
        Assert.Equal("AutoApprovedAndScheduled", run.GetProperty("output").GetProperty("result").GetString());
        Assert.Contains(run.GetProperty("journal").EnumerateArray(), e => e.GetProperty("kind").GetString() == "step-completed");

        var impact = await http.GetFromJsonAsync<JsonElement>("/impact", Json, ct);
        Assert.Equal("ZAR", impact.GetProperty("currency").GetString());
        Assert.True(impact.GetProperty("totalHoursSaved").GetDouble() >= 0.2);
    }

    [Fact]
    public async Task Rejects_input_that_does_not_fit_the_workflow()
    {
        var ct = TestContext.Current.CancellationToken;
        using var response = await factory.CreateClient().PostAsync(
            "/workflows/invoice-approval/runs", new StringContent("{\"amount\":\"lots\"}", System.Text.Encoding.UTF8, "application/json"), ct);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Unknown_workflows_and_runs_are_404s()
    {
        var ct = TestContext.Current.CancellationToken;
        var http = factory.CreateClient();
        using var noWorkflow = await PostAsync(http, "/workflows/nope/runs", new { }, null, ct);
        using var noRun = await http.GetAsync($"/runs/{Guid.NewGuid()}", ct);
        using var noSignal = await http.PostAsJsonAsync($"/runs/{Guid.NewGuid()}/signals/decision", new { approved = true }, ct);

        Assert.Equal(HttpStatusCode.NotFound, noWorkflow.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, noRun.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, noSignal.StatusCode);
    }

    [Fact]
    public async Task Serves_an_openapi_document()
    {
        var doc = await factory.CreateClient().GetFromJsonAsync<JsonElement>("/openapi/v1.json", TestContext.Current.CancellationToken);
        Assert.True(doc.GetProperty("paths").TryGetProperty("/workflows/{name}/runs", out _));
    }

    private static async Task<HttpResponseMessage> PostAsync(HttpClient http, string url, object body, string? key, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, url) { Content = JsonContent.Create(body, options: Json) };
        if (key is not null)
        {
            request.Headers.Add("Idempotency-Key", key);
        }

        return await http.SendAsync(request, ct);
    }
}

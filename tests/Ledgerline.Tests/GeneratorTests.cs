using System.Collections.Immutable;
using Ledgerline.Generators;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.Diagnostics;

namespace Ledgerline.Tests;

public sealed class GeneratorTests
{
    private const string Workflows = """
        using System;
        using System.Threading.Tasks;
        using Ledgerline;

        namespace Demo;

        public interface IGreeter { string Greet(string name); }
        public sealed record Person(string Name);

        [Workflow("send-greeting", MinutesSavedPerRun = 1.5)]
        public sealed class SendGreetingWorkflow(IGreeter greeter) : IWorkflow<Person, string>
        {
            public Task<string> RunAsync(WorkflowContext ctx, Person input) => Task.FromResult(greeter.Greet(input.Name));
        }

        [Workflow("noop")]
        public sealed class Noop : IWorkflow<int, int>
        {
            public Task<int> RunAsync(WorkflowContext ctx, int input) => Task.FromResult(input);
        }
        """;

    [Fact]
    public void Emits_registrations_with_direct_constructor_calls_and_typed_clients()
    {
        var (output, diagnostics) = Generate(Workflows);

        Assert.Empty(diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error));
        Assert.Contains(
            "builder.AddWorkflow<global::Demo.SendGreetingWorkflow, global::Demo.Person, string>(\"send-greeting\", 1.5d, static sp => new global::Demo.SendGreetingWorkflow(global::Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions.GetRequiredService<global::Demo.IGreeter>(sp)));",
            output,
            StringComparison.Ordinal);
        Assert.Contains("static sp => new global::Demo.Noop()", output, StringComparison.Ordinal);
        Assert.Contains("StartSendGreetingAsync(this global::Ledgerline.Hosting.IWorkflowClient client, global::Demo.Person input", output, StringComparison.Ordinal);
        Assert.Contains("StartNoopAsync(this global::Ledgerline.Hosting.IWorkflowClient client, int input", output, StringComparison.Ordinal);
        Assert.Contains("Names { get; } = [\"noop\", \"send-greeting\"];", output, StringComparison.Ordinal);
    }

    [Fact]
    public void The_generated_code_compiles()
    {
        var compilation = Compile(Workflows);
        var driver = CSharpGeneratorDriver.Create([new WorkflowGenerator().AsSourceGenerator()], parseOptions: Parse).RunGeneratorsAndUpdateCompilation(compilation, out var updated, out _);
        Assert.Empty(updated.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
        Assert.Single(driver.GetRunResult().GeneratedTrees);
    }

    [Fact]
    public void Unchanged_workflows_are_served_from_the_incremental_cache()
    {
        var compilation = Compile(Workflows);
        GeneratorDriver driver = CSharpGeneratorDriver.Create(
            [new WorkflowGenerator().AsSourceGenerator()],
            parseOptions: Parse,
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));
        driver = driver.RunGenerators(compilation);

        // An edit that does not touch any workflow: add an unrelated file.
        var edited = compilation.AddSyntaxTrees(CSharpSyntaxTree.ParseText("namespace Demo; public static class Unrelated { }", Parse));
        driver = driver.RunGenerators(edited);

        var outputs = driver.GetRunResult().Results[0].TrackedOutputSteps.SelectMany(s => s.Value).SelectMany(s => s.Outputs);
        Assert.All(outputs, o => Assert.True(o.Reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged, $"output was {o.Reason}"));
    }

    [Fact]
    public async Task Flags_wall_clock_randomness_and_sleeps_in_workflow_code()
    {
        var diagnostics = await AnalyzeAsync("""
            using System;
            using System.Threading.Tasks;
            using Ledgerline;

            [Workflow("bad")]
            public sealed class Bad : IWorkflow<int, int>
            {
                public async Task<int> RunAsync(WorkflowContext ctx, int input)
                {
                    var now = DateTime.UtcNow;
                    var id = Guid.NewGuid();
                    var dice = new Random().Next();
                    await Task.Delay(1000);
                    return input;
                }
            }
            """);

        Assert.Equal(["LL0001", "LL0001", "LL0001", "LL0001"], diagnostics.Select(d => d.Id));
        Assert.Contains(diagnostics, d => d.GetMessage(System.Globalization.CultureInfo.InvariantCulture).Contains("'DateTime.UtcNow' gives a different result on replay; use ctx.UtcNow", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Allows_the_same_calls_inside_activities_and_outside_workflows()
    {
        var diagnostics = await AnalyzeAsync("""
            using System;
            using System.Threading.Tasks;
            using Ledgerline;

            [Workflow("good")]
            public sealed class Good : IWorkflow<int, Guid>
            {
                public Task<Guid> RunAsync(WorkflowContext ctx, int input) =>
                    ctx.StepAsync("make-id", async ct => { await Task.Delay(1, ct); return Guid.NewGuid(); });
            }

            public static class NotAWorkflow
            {
                public static DateTime Now() => DateTime.UtcNow;
            }
            """);

        Assert.Empty(diagnostics);
    }

    [Fact]
    public async Task Flags_a_workflow_attribute_on_a_class_without_the_contract()
    {
        var diagnostics = await AnalyzeAsync("""
            [Ledgerline.Workflow("orphan")]
            public sealed class Orphan { }
            """);

        Assert.Equal("LL0002", Assert.Single(diagnostics).Id);
    }

    private static readonly CSharpParseOptions Parse = new(LanguageVersion.Preview);

    private static CSharpCompilation Compile(string source)
    {
        var references = AppDomain.CurrentDomain.GetAssemblies()
            .Where(a => !a.IsDynamic && !string.IsNullOrEmpty(a.Location))
            .Select(a => MetadataReference.CreateFromFile(a.Location))
            .Append(MetadataReference.CreateFromFile(typeof(WorkflowContext).Assembly.Location))
            .Append(MetadataReference.CreateFromFile(typeof(Microsoft.Extensions.DependencyInjection.ServiceProviderServiceExtensions).Assembly.Location));

        return CSharpCompilation.Create(
            "Demo.Workflows",
            [CSharpSyntaxTree.ParseText(source, Parse)],
            references,
            new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary, nullableContextOptions: NullableContextOptions.Enable));
    }

    private static (string Output, ImmutableArray<Diagnostic> Diagnostics) Generate(string source)
    {
        var driver = CSharpGeneratorDriver.Create([new WorkflowGenerator().AsSourceGenerator()], parseOptions: Parse).RunGenerators(Compile(source));
        var result = driver.GetRunResult();
        return (string.Join("\n", result.GeneratedTrees.Select(t => t.ToString())), result.Diagnostics);
    }

    private static async Task<ImmutableArray<Diagnostic>> AnalyzeAsync(string source)
    {
        var compilation = Compile(source).WithAnalyzers([new DeterminismAnalyzer()]);
        var diagnostics = await compilation.GetAnalyzerDiagnosticsAsync(TestContext.Current.CancellationToken);
        return [.. diagnostics.OrderBy(d => d.Location.SourceSpan.Start)];
    }
}

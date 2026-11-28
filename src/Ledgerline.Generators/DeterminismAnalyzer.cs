using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Diagnostics;
using Microsoft.CodeAnalysis.Operations;

namespace Ledgerline.Generators;

/// <summary>
/// Workflow code is replayed, so it must make the same decisions every time. This analyzer catches the usual
/// sources of drift inside <c>[Workflow]</c> classes and points at the deterministic replacement.
/// Code inside a <c>ctx.StepAsync(...)</c> lambda is exempt: activities run once and their result is journaled.
/// </summary>
[DiagnosticAnalyzer(LanguageNames.CSharp)]
public sealed class DeterminismAnalyzer : DiagnosticAnalyzer
{
    public static readonly DiagnosticDescriptor NonDeterministicCall = new(
        id: "LL0001",
        title: "Non-deterministic API in workflow code",
        messageFormat: "'{0}' gives a different result on replay; use {1}",
        category: "Determinism",
        defaultSeverity: DiagnosticSeverity.Warning,
        isEnabledByDefault: true,
        description: "Workflow methods are replayed after every crash and wake-up. Read time, randomness and delays through WorkflowContext, or move the call into ctx.StepAsync.");

    public static readonly DiagnosticDescriptor MissingContract = new(
        id: "LL0002",
        title: "Workflow class does not implement IWorkflow<TInput, TOutput>",
        messageFormat: "'{0}' is marked [Workflow] but does not implement IWorkflow<TInput, TOutput>, so it will not be registered",
        category: "Usage",
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    private static readonly (string Type, string Member, string Fix)[] BannedMembers =
    [
        ("System.DateTime", "Now", "ctx.UtcNow"),
        ("System.DateTime", "UtcNow", "ctx.UtcNow"),
        ("System.DateTime", "Today", "ctx.UtcNow"),
        ("System.DateTimeOffset", "Now", "ctx.UtcNow"),
        ("System.DateTimeOffset", "UtcNow", "ctx.UtcNow"),
        ("System.Guid", "NewGuid", "ctx.NewGuid()"),
        ("System.Random", "Shared", "a value returned from ctx.StepAsync"),
        ("System.Threading.Tasks.Task", "Delay", "ctx.DelayAsync"),
        ("System.Threading.Thread", "Sleep", "ctx.DelayAsync"),
        ("System.TimeProvider", "GetUtcNow", "ctx.UtcNow"),
        ("System.Environment", "TickCount", "ctx.UtcNow"),
        ("System.Environment", "TickCount64", "ctx.UtcNow"),
    ];

    public override ImmutableArray<DiagnosticDescriptor> SupportedDiagnostics => [NonDeterministicCall, MissingContract];

    public override void Initialize(AnalysisContext context)
    {
        context.ConfigureGeneratedCodeAnalysis(GeneratedCodeAnalysisFlags.None);
        context.EnableConcurrentExecution();
        context.RegisterCompilationStartAction(start =>
        {
            var workflowAttribute = start.Compilation.GetTypeByMetadataName("Ledgerline.WorkflowAttribute");
            var workflowInterface = start.Compilation.GetTypeByMetadataName("Ledgerline.IWorkflow`2");
            var contextType = start.Compilation.GetTypeByMetadataName("Ledgerline.WorkflowContext");
            var randomType = start.Compilation.GetTypeByMetadataName("System.Random");
            if (workflowAttribute is null || workflowInterface is null || contextType is null)
            {
                return;
            }

            start.RegisterSymbolAction(
                symbolContext =>
                {
                    var type = (INamedTypeSymbol)symbolContext.Symbol;
                    if (IsWorkflow(type, workflowAttribute)
                        && !type.AllInterfaces.Any(i => SymbolEqualityComparer.Default.Equals(i.OriginalDefinition, workflowInterface)))
                    {
                        symbolContext.ReportDiagnostic(Diagnostic.Create(MissingContract, type.Locations[0], type.Name));
                    }
                },
                SymbolKind.NamedType);

            start.RegisterOperationAction(
                op => Check(op, op.Operation switch
                {
                    IPropertyReferenceOperation p => p.Property,
                    IInvocationOperation i => i.TargetMethod,
                    _ => null,
                }),
                OperationKind.PropertyReference,
                OperationKind.Invocation);

            start.RegisterOperationAction(
                op =>
                {
                    if (randomType is not null && op.Operation is IObjectCreationOperation creation
                        && SymbolEqualityComparer.Default.Equals(creation.Type, randomType)
                        && InWorkflowCode(op.Operation, op.ContainingSymbol, workflowAttribute, contextType))
                    {
                        op.ReportDiagnostic(Diagnostic.Create(NonDeterministicCall, creation.Syntax.GetLocation(), "new Random()", "a value returned from ctx.StepAsync"));
                    }
                },
                OperationKind.ObjectCreation);

            void Check(OperationAnalysisContext op, ISymbol? member)
            {
                if (member?.ContainingType is null)
                {
                    return;
                }

                var typeName = member.ContainingType.ToDisplayString();
                foreach (var (type, name, fix) in BannedMembers)
                {
                    if (member.Name == name && typeName == type && InWorkflowCode(op.Operation, op.ContainingSymbol, workflowAttribute, contextType))
                    {
                        op.ReportDiagnostic(Diagnostic.Create(NonDeterministicCall, op.Operation.Syntax.GetLocation(), $"{member.ContainingType.Name}.{name}", fix));
                        return;
                    }
                }
            }
        });
    }

    private static bool IsWorkflow(INamedTypeSymbol type, INamedTypeSymbol attribute) =>
        type.GetAttributes().Any(a => SymbolEqualityComparer.Default.Equals(a.AttributeClass, attribute));

    private static bool InWorkflowCode(IOperation operation, ISymbol containingSymbol, INamedTypeSymbol attribute, INamedTypeSymbol contextType)
    {
        var type = containingSymbol.ContainingType;
        while (type is not null && !IsWorkflow(type, attribute))
        {
            type = type.ContainingType;
        }

        if (type is null)
        {
            return false;
        }

        // Walk up: if the call sits inside a lambda handed to WorkflowContext.StepAsync, it is activity code and allowed.
        for (var current = operation.Parent; current is not null; current = current.Parent)
        {
            if (current is IAnonymousFunctionOperation or ILocalFunctionOperation
                && current.Parent?.Parent is IArgumentOperation { Parent: IInvocationOperation invocation }
                && invocation.TargetMethod.Name == "StepAsync"
                && SymbolEqualityComparer.Default.Equals(invocation.TargetMethod.ContainingType, contextType))
            {
                return false;
            }
        }

        return true;
    }
}

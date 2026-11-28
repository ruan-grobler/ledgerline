// Lets records and init-only setters compile on netstandard2.0, which analyzers must target.
namespace System.Runtime.CompilerServices
{
    internal static class IsExternalInit
    {
    }
}

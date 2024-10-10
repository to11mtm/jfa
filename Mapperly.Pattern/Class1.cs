using Riok.Mapperly.Abstractions;

namespace Mapperly.Pattern;

public class TestIn
{
    public required string Input { get; init; }
}

public record TestOut(string Output);

public interface IMapPattern<TIn, out TOut>
{
   TOut Map(TIn input);
}

public class Wat : IFormattable
{
    public string ToString(string? format, IFormatProvider? formatProvider)
    {
        FormattableString formattable = $"";
        return formattable.ToString(formatProvider);
    }

    public override string ToString()
    {
        return $"";
    }
}
[Mapper]
public sealed partial class Impl : IMapPattern<TestIn,TestOut>
{
    [MapProperty(nameof(TestIn.Input),nameof(TestOut.Output))]
    [MapProperty("In","out")]
    public partial TestOut Map(TestIn input);
}
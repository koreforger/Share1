using System.Text;

namespace Dcs.MemLib;
internal static class StringKeys
{
    internal static readonly UTF8Encoding Utf8=new(false,true);
    private static bool White(char c)=>c is >= '\u0009' and <= '\u000d' or '\u0020' or '\u0085' or '\u00a0' or '\u1680' or >= '\u2000' and <= '\u200a' or '\u2028' or '\u2029' or '\u202f' or '\u205f' or '\u3000';
    internal static ReadOnlySpan<char> Trim(string value){ArgumentNullException.ThrowIfNull(value);var span=value.AsSpan();var start=0;var end=span.Length;while(start<end&&White(span[start]))start++;while(end>start&&White(span[end-1]))end--;return span[start..end];}
    internal static string Normalize(string value){var span=Trim(value);Validate(span);return span.Length==value.Length?value:new string(span);}
    private static void Validate(ReadOnlySpan<char> value){if(value.IsEmpty||Utf8.GetByteCount(value)>512)throw new ArgumentException("String key must contain1..512 UTF-8 bytes after trimming.");}
    internal static int Encode(string value,Span<byte> bytes){var span=Trim(value);Validate(span);return Utf8.GetBytes(span,bytes);}
    internal static void ValidateCanonical(ReadOnlySpan<byte> bytes){
        try{Span<char> text=stackalloc char[512];var length=Utf8.GetChars(bytes,text);if(length==0||White(text[0])||White(text[length-1]))throw new DcsSnapshotCorruptException("Noncanonical string key.");}
        catch(DecoderFallbackException){throw new DcsSnapshotCorruptException("Invalid string UTF-8.");}
    }
}

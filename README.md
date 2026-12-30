<#
.SYNOPSIS
    High-speed uuencode + byte reverse (and undo) using compiled .NET via Add-Type.

.EXAMPLE
    .\UuReverseFast.ps1 -Mode Encode -InputPath .\bigfile.bin -OutputPath .\bigfile.uurev
    .\UuReverseFast.ps1 -Mode Decode -InputPath .\bigfile.uurev -OutputPath .\bigfile.restored.bin
#>
[CmdletBinding()]
param (
    [Parameter(Mandatory = $true)]
    [ValidateSet('Encode', 'Decode')]
    [string]$Mode,

    [Parameter(Mandatory = $true)]
    [ValidateScript({ Test-Path -LiteralPath $_ -PathType Leaf })]
    [string]$InputPath,

    [Parameter(Mandatory = $true)]
    [string]$OutputPath
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

if (-not ('UuReverseFast' -as [type])) {
    Add-Type -TypeDefinition @'
using System;
using System.IO;
using System.Text;

public static class UuReverseFast
{
    private static readonly byte[] EncTable = new byte[64];
    private static readonly sbyte[] DecTable = new sbyte[128];

    static UuReverseFast()
    {
        for (int i = 0; i < 64; i++)
            EncTable[i] = (i == 0) ? (byte)0x60 : (byte)(i + 0x20); // '`' for 0

        for (int i = 0; i < 128; i++)
            DecTable[i] = -1;

        for (int i = 0; i < 64; i++)
            DecTable[i + 0x20] = (sbyte)i;

        DecTable[0x60] = 0; // '`' also decodes to 0
    }

    public static int EncodeAndReverse(string inputPath, string outputPath)
    {
        byte[] src = File.ReadAllBytes(inputPath);
        string fileName = Path.GetFileName(inputPath);
        byte[] header = Encoding.ASCII.GetBytes("begin 644 " + fileName + "\n");
        byte[] footer = Encoding.ASCII.GetBytes("`\nend\n");

        // Exact output size calculation to avoid dynamic resizing
        int total = src.Length;
        int fullLines = total / 45;
        int rem = total % 45;
        int bodySize = fullLines * 62; // 1 len byte + 60 data bytes + 1 '\n'
        if (rem > 0)
            bodySize += 1 + (((rem + 2) / 3) * 4) + 1;

        byte[] dst = new byte[header.Length + bodySize + footer.Length];
        int p = 0;

        Buffer.BlockCopy(header, 0, dst, p, header.Length);
        p += header.Length;

        int offset = 0;
        while (offset < total)
        {
            int chunkLen = total - offset;
            if (chunkLen > 45) chunkLen = 45;

            dst[p++] = EncTable[chunkLen];

            int end = offset + chunkLen;
            while (offset < end)
            {
                int b0 = src[offset++];
                int b1 = (offset < end) ? src[offset++] : 0;
                int b2 = (offset < end) ? src[offset++] : 0;

                dst[p++] = EncTable[(b0 >> 2) & 0x3F];
                dst[p++] = EncTable[((b0 & 0x03) << 4) | ((b1 >> 4) & 0x0F)];
                dst[p++] = EncTable[((b1 & 0x0F) << 2) | ((b2 >> 6) & 0x03)];
                dst[p++] = EncTable[b2 & 0x3F];
            }

            dst[p++] = (byte)'\n';
        }

        Buffer.BlockCopy(footer, 0, dst, p, footer.Length);
        p += footer.Length;

        Array.Reverse(dst, 0, p);
        File.WriteAllBytes(outputPath, dst);
        return p;
    }

    public static int ReverseAndDecode(string inputPath, string outputPath)
    {
        byte[] src = File.ReadAllBytes(inputPath);
        Array.Reverse(src);

        int len = src.Length;
        int i = 0;

        // Skip until after the "begin ..." header line
        bool foundBegin = false;
        while (i < len)
        {
            int lineStart = i;
            while (i < len && src[i] != (byte)'\n' && src[i] != (byte)'\r')
                i++;

            int lineLen = i - lineStart;
            if (lineLen >= 6 &&
                src[lineStart] == (byte)'b' &&
                src[lineStart + 1] == (byte)'e' &&
                src[lineStart + 2] == (byte)'g' &&
                src[lineStart + 3] == (byte)'i' &&
                src[lineStart + 4] == (byte)'n' &&
                src[lineStart + 5] == (byte)' ')
            {
                foundBegin = true;
            }

            while (i < len && (src[i] == (byte)'\n' || src[i] == (byte)'\r'))
                i++;

            if (foundBegin) break;
        }

        // Upper-bound allocation for decoded bytes
        byte[] dst = new byte[((len - i) / 4) * 3 + 3];
        int p = 0;

        while (i < len)
        {
            int lineStart = i;
            while (i < len && src[i] != (byte)'\n' && src[i] != (byte)'\r')
                i++;
            int lineEnd = i;

            while (i < len && (src[i] == (byte)'\n' || src[i] == (byte)'\r'))
                i++;

            if (lineEnd == lineStart) continue;

            // Check for "end"
            if (lineEnd - lineStart >= 3 &&
                src[lineStart] == (byte)'e' &&
                src[lineStart + 1] == (byte)'n' &&
                src[lineStart + 2] == (byte)'d')
            {
                break;
            }

            byte lenByte = src[lineStart];
            if (lenByte >= 128) continue;
            int outCount = DecTable[lenByte];
            if (outCount <= 0) continue;

            int pos = lineStart + 1;
            int decoded = 0;
            while (decoded < outCount && pos + 3 < lineEnd)
            {
                int c0 = DecTable[src[pos++] & 0x7F];
                int c1 = DecTable[src[pos++] & 0x7F];
                int c2 = DecTable[src[pos++] & 0x7F];
                int c3 = DecTable[src[pos++] & 0x7F];

                dst[p++] = (byte)((c0 << 2) | (c1 >> 4));
                decoded++;
                if (decoded < outCount)
                {
                    dst[p++] = (byte)(((c1 & 0x0F) << 4) | (c2 >> 2));
                    decoded++;
                }
                if (decoded < outCount)
                {
                    dst[p++] = (byte)(((c2 & 0x03) << 6) | c3);
                    decoded++;
                }
            }
        }

        if (p != dst.Length)
            Array.Resize(ref dst, p);

        File.WriteAllBytes(outputPath, dst);
        return p;
    }
}
'@
}

$resolvedInput = (Resolve-Path -LiteralPath $InputPath).Path
$outDir = Split-Path -Parent -Path $OutputPath
if ($outDir -and -not (Test-Path -LiteralPath $outDir)) {
    New-Item -ItemType Directory -Path $outDir -Force | Out-Null
}

$sw = [System.Diagnostics.Stopwatch]::StartNew()
if ($Mode -eq 'Encode') {
    $written = [UuReverseFast]::EncodeAndReverse($resolvedInput, $OutputPath)
    $sw.Stop()
    Write-Host "Encoded and reversed '$resolvedInput' -> '$OutputPath' ($written bytes in $($sw.ElapsedMilliseconds) ms)"
}
else {
    $written = [UuReverseFast]::ReverseAndDecode($resolvedInput, $OutputPath)
    $sw.Stop()
    Write-Host "Reversed and decoded '$resolvedInput' -> '$OutputPath' ($written bytes in $($sw.ElapsedMilliseconds) ms)"
}

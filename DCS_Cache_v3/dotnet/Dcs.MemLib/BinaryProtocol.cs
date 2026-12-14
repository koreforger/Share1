using System.Buffers;
using System.Buffers.Binary;

namespace Dcs.MemLib;

internal static class BinaryProtocol
{
    public static (byte[] Body,Guid RequestId) Encode(LookupOperation[] operations,Func<uint,ulong> preferred)
    {
        var id=Guid.NewGuid();var writer=new ArrayBufferWriter<byte>();
        Write(writer,"DCL3"u8);Write(writer,[3,0,2,0]);Write(writer,id.ToByteArray(bigEndian:true));U32(writer,(uint)operations.Length);
        for(var i=0;i<operations.Length;i++)
        {
            var operation=operations[i];var opcode=operation.BinaryOpcode;var keyLength=operation.BinaryKeySize;
            var descriptor=DatasetContracts.Find(operation.DatasetId)??throw new DcsProtocolException("Unknown binary dataset.");
            U32(writer,(uint)(28+keyLength));U32(writer,(uint)i);U32(writer,operation.DatasetId);U32(writer,descriptor.PreferredWireSchema);Write(writer,[opcode,0,0,0]);I64(writer,checked((long)preferred(operation.DatasetId)));U32(writer,(uint)keyLength);
            operation.WriteBinaryKey(writer.GetSpan(keyLength)[..keyLength]);writer.Advance(keyLength);
        }
        return(writer.WrittenSpan.ToArray(),id);
    }
    private static void Write(ArrayBufferWriter<byte>w,ReadOnlySpan<byte>b){b.CopyTo(w.GetSpan(b.Length));w.Advance(b.Length);}
    private static void U32(ArrayBufferWriter<byte>w,uint n){BinaryPrimitives.WriteUInt32LittleEndian(w.GetSpan(4),n);w.Advance(4);}
    private static void I64(ArrayBufferWriter<byte>w,long n){BinaryPrimitives.WriteInt64LittleEndian(w.GetSpan(8),n);w.Advance(8);}
    private static uint U32(ReadOnlySpan<byte>b,int at)=>BinaryPrimitives.ReadUInt32LittleEndian(b[at..]);
    public static LookupWireResult[] Decode(ReadOnlySpan<byte>body,Guid id,LookupOperation[]operations)
    {
        if(body.Length<28||!body[..4].SequenceEqual("DCL3"u8)||body[4]!=3||body[5]!=0||body[6]!=3||body[7]!=0||new Guid(body.Slice(8,16),bigEndian:true)!=id||U32(body,24)!=operations.Length)throw new DcsProtocolException("Invalid binary response header.");
        var results=new LookupWireResult[operations.Length];var offset=28;
        for(var i=0;i<results.Length;i++)
        {
            if(body.Length-offset<4)throw new DcsProtocolException("Truncated record length.");var length=U32(body,offset);offset+=4;
            if(length<44||length>body.Length-offset)throw new DcsProtocolException("Invalid response record length.");
            var b=body.Slice(offset,(int)length);offset+=(int)length;var operationId=U32(b,0);
            if(operationId>=operations.Length||results[operationId] is not null||U32(b,4)!=operations[operationId].DatasetId||U32(b,8)!=DatasetContracts.Find(operations[operationId].DatasetId)!.PreferredWireSchema||b[22]!=0||b[23]!=0||(b[21]&~3)!=0)throw new DcsProtocolException("Invalid binary response correlation.");
            var valueLength=U32(b,24);if(valueLength!=length-44)throw new DcsProtocolException("Invalid value length.");
            var generation=BinaryPrimitives.ReadInt64LittleEndian(b[12..]);if(generation<0)throw new DcsProtocolException("Invalid generation.");
            var status=b[20]switch{1=>LookupStatus.Found,2=>LookupStatus.NotFound,3=>LookupStatus.DatasetUnavailable,4=>LookupStatus.InvalidKey,5=>LookupStatus.SchemaMismatch,6=>LookupStatus.NotAuthorised,7=>LookupStatus.Failed,_=>throw new DcsProtocolException("Unknown lookup status.")};
            object? value=null;
            if(valueLength>0){
                if(!operations[operationId].ReturnsValue||status!=LookupStatus.Found||valueLength!=DatasetContracts.Find(operations[operationId].DatasetId)!.ValueStride)throw new DcsProtocolException("Unexpected binary value.");
                try{value=DatasetValueCodecs.DecodeBinary(operations[operationId].DatasetId,b.Slice(28,(int)valueLength));}
                catch(DcsSnapshotCorruptException error){throw new DcsProtocolException("Invalid binary value record.",error);}
            }
            var source=BinaryPrimitives.ReadUInt64LittleEndian(b.Slice(28+(int)valueLength,8));var created=BinaryPrimitives.ReadUInt64LittleEndian(b.Slice(36+(int)valueLength,8));
            results[operationId]=new(){DatasetId=U32(b,4),Generation=(ulong)generation,Status=status,Value=value,Error=status is LookupStatus.Found or LookupStatus.NotFound?null:status.ToString(),Stale=(b[21]&1)!=0,FreshnessUnknown=(b[21]&2)!=0,Transport="rest-binary",SourceReadUnixMs=source==0?null:source,SnapshotCreatedUnixMs=created==0?null:created};
        }
        if(offset!=body.Length||results.Any(r=>r is null))throw new DcsProtocolException("Unexpected trailing bytes/missing result.");return results;
    }
}

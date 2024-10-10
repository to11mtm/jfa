using System;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Jose;
using MessagePack;
using Microsoft.Extensions.ObjectPool;
using NATS.Client.KeyValueStore;

namespace System.Runtime.CompilerServices
{
    internal sealed class IsExternalInit{}
}
namespace MasterKey
{
    public interface IMasterKeyRecordValidator
    {
        
    }

    public interface IMasterKeyRecordKeyGenerator
    {
        
    }
    namespace MasterKey.JoseJwt
    {
        public class JoseJwtMasterKeyHandler : IMasterKeyRecordValidator, IMasterKeyRecordKeyGenerator
        {
            public void Generate(MasterKeyRecord record)
            {
                
            }
        }
    }
    public record MasterKeyRecord(ulong KeyId, long ExpiresAtEpochMillis, byte[] SigningKey, AlgType Alg);
    public enum AlgType
    {
        Hmac,
        Aes,
        Rsa
    }
    public sealed class MasterKeyLifeTime
    {
        public long EpochMillis { get; }
    }
    public class MasterKeyVersion
    {
    }

    public abstract class MasterKeySignedRecord
    {
        public abstract byte[] EncryptedBytes { get; set; }
        public abstract ulong KeyId { get; set; }
    }

    public class MasterKeyKvHandler
    {
        private readonly INatsKVStore kvs;
        private ulong _currRev;
        private MasterKeyRecord _currRec;

        public async ValueTask Start(CancellationToken token = default)
        {
            var kve =  await kvs.GetEntryAsync<MasterKeyRecord>("currentKey", cancellationToken: token);
            _currRec = kve.Value;
            _currRev = kve.Revision;
        }
        public async ValueTask UpdateKey(MasterKeyRecord rec, CancellationToken token = default)
        {
            while (true)
            {
                try
                {
                    var rev = await kvs.UpdateAsync("currentKey", rec, _currRev, cancellationToken: token);
                    _currRev = rev;
                    _currRec = rec;
                }
                catch (NatsKVWrongLastRevisionException)
                {
                    
                }
            }
        }
    }
}
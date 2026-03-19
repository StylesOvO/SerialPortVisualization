using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Model.Infrastructure
{
    public sealed class SerialPortData
    {
        public SerialPortData(byte[] buffer, string rawText, DateTime receivedAt)
        {
            Buffer = buffer ?? Array.Empty<byte>();
            RawText = rawText ?? string.Empty;
            ReceivedAt = receivedAt;
        }

        public byte[] Buffer { get; }

        public string RawText { get; }

        public DateTime ReceivedAt { get; }

        public int Length
        {
            get
            {
                return Buffer.Length;
            }
        }
    }
}

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Model.Infrastructure
{
    public sealed class SerialPortData
    {
        readonly byte[] _buffer;

        public SerialPortData(byte[] buffer, string rawText, DateTime receivedAt)
        {
            if (buffer == null || buffer.Length == 0)
            {
                _buffer = Array.Empty<byte>();
            }
            else
            {
                _buffer = new byte[buffer.Length];
                System.Buffer.BlockCopy(buffer, 0, _buffer, 0, buffer.Length);
            }

            RawText = rawText ?? string.Empty;
            ReceivedAt = receivedAt;
        }

        public byte[] Buffer
        {
            get
            {
                return GetBufferCopy();
            }
        }

        public string RawText { get; }

        public DateTime ReceivedAt { get; }

        public int Length
        {
            get
            {
                return Buffer.Length;
            }
        }
        public byte[] GetBufferCopy()
        {
            if (_buffer.Length == 0)
            {
                return Array.Empty<byte>();
            }

            byte[] copy = new byte[_buffer.Length];
            System.Buffer.BlockCopy(_buffer, 0, copy, 0, _buffer.Length);
            return copy;
        }
    }
}

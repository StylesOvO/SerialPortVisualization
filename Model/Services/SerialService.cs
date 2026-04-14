using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Collections.Concurrent;
using System.IO.Ports;
using System.Threading;

namespace Model.Services
{
    // Enterprise SerialPort Communication Framework (Full Production Grade)
    // Features:
    // - Full Serial Config
    // - Protocol (Header + Length + Seq + Cmd + Status + CRC16)
    // - ACK / NACK
    // - Retry + Timeout
    // - Heartbeat
    // - Reconnect (Exponential Backoff)
    // - Logging
    // - Thread-safe Send Queue


    #region Config
    public class SerialConfig
    {
        public string PortName { get; set; }
        public int BaudRate { get; set; } = 9600;
        public Parity Parity { get; set; } = Parity.None;
        public int DataBits { get; set; } = 8;
        public StopBits StopBits { get; set; } = StopBits.One;
        public Handshake Handshake { get; set; } = Handshake.None;
    }
    #endregion

    #region Enums
    public enum Cmd : byte
    {
        Heartbeat = 0x01,
        Ack = 0x80,
        Nack = 0x81
    }

    public enum NackCode : byte
    {
        CrcError = 0x01,
        Unsupported = 0x02,
        Busy = 0x03
    }
    #endregion

    #region Pending
    public class PendingMessage
    {
        public byte Seq;
        public byte[] Data;
        public DateTime Time;
        public int RetryCount;
    }
    #endregion

    public class SerialService
    {
        private SerialPort _port;
        private readonly ConcurrentQueue<byte[]> _sendQueue = new ConcurrentQueue<byte[]>();
        private readonly ConcurrentDictionary<byte, PendingMessage> _pending = new ConcurrentDictionary<byte, PendingMessage>();
        private readonly CancellationTokenSource _cts = new CancellationTokenSource();

        private byte[] _buffer = new byte[8192];
        private int _bufferLen = 0;

        private byte _seq = 0;

        #region Start
        public void Start(SerialConfig config)
        {
            _port = new SerialPort(config.PortName, config.BaudRate, config.Parity, config.DataBits, config.StopBits);
            _port.Handshake = config.Handshake;
            _port.DataReceived += OnDataReceived;

            Task.Run(ReconnectLoop);
            Task.Run(SendLoop);
            Task.Run(RetryLoop);
            Task.Run(HeartbeatLoop);
        }
        #endregion

        #region Reconnect
        private async Task ReconnectLoop()
        {
            int retry = 0;

            while (!_cts.Token.IsCancellationRequested)
            {
                if (_port != null && _port.IsOpen)
                {
                    await Task.Delay(2000);
                    continue;
                }

                try
                {
                    _port.Open();
                    Log("Connected");
                    retry = 0;
                }
                catch (Exception ex)
                {
                    retry++;
                    Log("Reconnect Failed: " + ex.Message);
                    await Task.Delay(Math.Min(30000, retry * 2000));
                }
            }
        }
        #endregion

        #region Receive
        private void OnDataReceived(object sender, SerialDataReceivedEventArgs e)
        {
            try
            {
                int len = _port.Read(_buffer, _bufferLen, _buffer.Length - _bufferLen);
                if (len <= 0) return;
                _bufferLen += len;
                ParseBuffer();
            }
            catch (Exception ex)
            {
                Log("Read Failed: " + ex.Message);
            }
        }

        private void ParseBuffer()
        {
            while (true)
            {
                if (_bufferLen < 8) return;

                if (_buffer[0] != 0xAA || _buffer[1] != 0x55)
                {
                    ShiftBuffer(1);
                    continue;
                }

                int len = _buffer[2];
                int frameLen = len + 8;

                if (_bufferLen < frameLen) return;

                byte[] packet = new byte[frameLen];
                Array.Copy(_buffer, 0, packet, 0, frameLen);

                if (!CheckCRC(packet))
                {
                    Log("CRC ERROR");
                    ShiftBuffer(1);
                    continue;
                }

                HandlePacket(packet);
                ShiftBuffer(frameLen);
            }
        }

        private void HandlePacket(byte[] packet)
        {
            byte seq = packet[3];
            byte cmd = packet[4];

            Log("RX: " + BitConverter.ToString(packet));

            if (cmd == (byte)Cmd.Ack)
            {
                _pending.TryRemove(seq, out _);
            }
            else if (cmd == (byte)Cmd.Nack)
            {
                if (_pending.TryGetValue(seq, out var msg))
                {
                    HandleNack(msg, packet);
                }
            }
        }
        #endregion

        #region NACK
        private void HandleNack(PendingMessage msg, byte[] packet)
        {
            byte code = packet[5];

            switch ((NackCode)code)
            {
                case NackCode.CrcError:
                    Log("NACK CRC → Retry");
                    _sendQueue.Enqueue(msg.Data);
                    break;

                case NackCode.Unsupported:
                    Log("NACK Unsupported → Drop");
                    _pending.TryRemove(msg.Seq, out _);
                    break;

                case NackCode.Busy:
                    Log("NACK Busy → Delay Retry");
                    Task.Delay(1000).ContinueWith(_ => _sendQueue.Enqueue(msg.Data));
                    break;
            }
        }
        #endregion

        #region Send
        public void Send(byte cmd, byte[] data)
        {
            byte seq = _seq++;
            var packet = BuildPacket(seq, cmd, data);

            _sendQueue.Enqueue(packet);

            _pending[seq] = new PendingMessage
            {
                Seq = seq,
                Data = packet,
                Time = DateTime.Now,
                RetryCount = 0
            };
        }

        private async Task SendLoop()
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                if (_sendQueue.TryDequeue(out var data))
                {
                    try
                    {
                        if (_port != null && _port.IsOpen)
                        {
                            _port.Write(data, 0, data.Length);
                            Log("TX: " + BitConverter.ToString(data));
                        }
                    }
                    catch (Exception ex)
                    {
                        Log("Send Failed: " + ex.Message);
                    }
                }
                await Task.Delay(10);
            }
        }
        #endregion

        #region Retry
        private async Task RetryLoop()
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                foreach (var item in _pending)
                {
                    if ((DateTime.Now - item.Value.Time).TotalMilliseconds > 2000)
                    {
                        if (item.Value.RetryCount > 3)
                        {
                            Log("Retry Failed Drop");
                            _pending.TryRemove(item.Key, out _);
                            continue;
                        }

                        _sendQueue.Enqueue(item.Value.Data);
                        item.Value.Time = DateTime.Now;
                        item.Value.RetryCount++;
                    }
                }
                await Task.Delay(500);
            }
        }
        #endregion

        #region Heartbeat
        private async Task HeartbeatLoop()
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                Send((byte)Cmd.Heartbeat, Array.Empty<byte>());
                await Task.Delay(5000);
            }
        }
        #endregion

        #region Protocol
        public byte[] BuildPacket(byte seq, byte cmd, byte[] data)
        {
            int len = data.Length;
            byte[] packet = new byte[len + 8];

            packet[0] = 0xAA;
            packet[1] = 0x55;
            packet[2] = (byte)len;
            packet[3] = seq;
            packet[4] = cmd;
            packet[5] = 0x00; // status/reserved

            Array.Copy(data, 0, packet, 6, len);

            ushort crc = CRC16(packet, packet.Length - 2);
            packet[packet.Length - 2] = (byte)(crc & 0xFF);
            packet[packet.Length - 1] = (byte)(crc >> 8);

            return packet;
        }
    
        private bool CheckCRC(byte[] data)
        {
            ushort crc = CRC16(data, data.Length - 2);
            return data[data.Length - 2] == (byte)(crc & 0xFF) && data[data.Length - 1] == (byte)(crc >> 8);
        }

        private ushort CRC16(byte[] data, int length)
        {
            ushort crc = 0xFFFF;
            for (int i = 0; i < length; i++)
            {
                crc ^= data[i];
                for (int j = 0; j < 8; j++)
                {
                    if ((crc & 1) != 0)
                        crc = (ushort)((crc >> 1) ^ 0xA001);
                    else
                        crc >>= 1;
                }
            }
            return crc;
        }
        #endregion

        private void ShiftBuffer(int count)
        {
            Array.Copy(_buffer, count, _buffer, 0, _bufferLen - count);
            _bufferLen -= count;
        }

        private void Log(string msg)
        {
            Console.WriteLine($"[{DateTime.Now:HH:mm:ss.fff}] {msg}");
        }
    }
}



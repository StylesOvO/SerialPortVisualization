using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Model.Infrastructure
{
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
}

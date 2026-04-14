using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Model.Infrastructure
{
    #region Pending
    public class PendingMessage
    {
        public byte Seq;
        public byte[] Data;
        public DateTime Time;
        public int RetryCount;
    }
    #endregion
}

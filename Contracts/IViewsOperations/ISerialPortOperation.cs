using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Contracts.IViewsOperations
{
    public interface ISerialPortOperation
    {
        event EventHandler StartSerialPortDataCollection;
        event EventHandler StopSerialPortDataCollection;
    }
}

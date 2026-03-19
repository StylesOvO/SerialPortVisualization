using Contracts.ViewDtos;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace Contracts.IViewsOperations
{
    public interface IMainView
    {
        void RefreshSerialPortData(SerialPortCollectionDatasDto serialPortDataList);
        void ClearSerialPortDatas();
    }
}

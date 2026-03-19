using Contracts.IViewsOperations;
using Contracts.ViewDtos;
using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Data;
using System.Drawing;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using System.Windows.Forms;

namespace SerialPortVisualization.View
{
    public partial class MainView : Form, ISerialPortOperation, IMainView
    {
        public MainView()
        {
            InitializeComponent();
            Bind();
        }

        public event EventHandler StartSerialPortDataCollection;
        public event EventHandler StopSerialPortDataCollection;

        public void ClearSerialPortDatas()
        {
            throw new NotImplementedException();
        }


        public void RefreshSerialPortData(SerialPortCollectionDatasDto serialPortDataList)
        {
            throw new NotImplementedException();
        }

        void Bind()
        {
            btnStart.Click += (s, e) => StartSerialPortDataCollection?.Invoke(this, e);
            btnStop.Click += (s, e) => StopSerialPortDataCollection?.Invoke(this, e);
        }
    }
}

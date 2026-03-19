using Model.Infrastructure;
using System;
using System.IO;
using System.IO.Ports;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Model.Services
{
    public class SerialPortDataCollectionThread : IDisposable
    {
        SerialPort _serialPort;
        readonly object _syncRoot = new object();
        Task _listeningTask;
        CancellationTokenSource _listeningCts;
        bool _disposed;
        bool _isStopping = false;
        int _receiveTimeoutMillSeconds;
        SerialPortState _currentState;
        DateTime _lastReceivedDataTime;

        public SerialPortDataCollectionThread(int baudRate, int dataBits, StopBits stopBits, Parity parity, int readTimeout, string portName, int receiveTimeoutMillSeconds)
        {
            _serialPort = new SerialPort(portName, baudRate, parity, dataBits, stopBits);
            _serialPort.StopBits = stopBits;
            _serialPort.ReadTimeout = readTimeout;
            _serialPort.DataReceived += SerialPortDataReceived;
            _serialPort.ErrorReceived += SerialPortErrorReceived;
            _currentState = SerialPortState.Stopped;
            _receiveTimeoutMillSeconds = receiveTimeoutMillSeconds;
        }

        public event EventHandler<CollectedDataEventArgs> DataCollected;

        public event EventHandler<SerialPortStateChangedEventArgs> StateChanged;

        public event EventHandler<SerialPortErrorEventArgs> ErrorOccurred;

        public string PortName
        {
            get
            {
                return _serialPort.PortName;
            }
        }

        public bool IsOpen
        {
            get
            {
                return _serialPort.IsOpen;
            }
        }

        public SerialPortState CurrentState
        {
            get
            {
                return _currentState;
            }
        }

        private void SerialPortDataReceived(object sender, SerialDataReceivedEventArgs e)
        {
            if (_disposed || !_serialPort.IsOpen)
            {
                return;
            }

            try
            {
                UpdateState(SerialPortState.Receiving);

                int bytesToRead = _serialPort.BytesToRead;
                if (bytesToRead <= 0)
                {
                    UpdateState(SerialPortState.Listening);
                    return;
                }

                byte[] buffer = new byte[bytesToRead];
                int bytesRead = _serialPort.Read(buffer, 0, bytesToRead);
                if (bytesRead <= 0)
                {
                    UpdateState(SerialPortState.Listening);
                    return;
                }

                if (bytesRead != buffer.Length)
                {
                    Array.Resize(ref buffer, bytesRead);
                }

                //string rawText = _serialPort.Encoding.GetString(buffer, 0, buffer.Length);
                //将串口中的数据转存到缓存中，后续再异步处理，避免在串口事件中进行过多的处理逻辑，导致串口数据接收不及时
                DateTime now = DateTime.Now;
                _lastReceivedDataTime = now;
                OnDataCollected(new SerialPortData(buffer, null, now));
                UpdateState(SerialPortState.Listening);
            }
            catch (Exception ex)
            {
                UpdateState(SerialPortState.Error);
                OnErrorOccurred(ex);
            }
        }

        public void Start()
        {
            ThrowIfDisposed();

            lock (_syncRoot)
            {
                if (_listeningTask != null && !_listeningTask.IsCompleted)
                {
                    return;
                }
                //端口是否存在
                if (!ComportExists(_serialPort.PortName))
                {
                    UpdateState(SerialPortState.PortNotFound);
                    return;
                }

                try
                {
                    UpdateState(SerialPortState.Opening);

                    if (!_serialPort.IsOpen)
                    {
                        _serialPort.Open();
                    }

                    _lastReceivedDataTime = DateTime.Now;
                    _listeningCts = new CancellationTokenSource();
                    _listeningTask = Task.Run(() => ThreadStateListeningFunc(_listeningCts.Token), _listeningCts.Token);
                    _isStopping = false;
                    UpdateState(SerialPortState.Listening);
                }
                catch (UnauthorizedAccessException ex)
                {
                    //串口被占用或没有权限访问
                }
                catch (IOException ex)
                {
                    UpdateState(SerialPortState.Error);
                    OnErrorOccurred(ex);
                }
                catch (Exception ex)
                {
                    UpdateState(SerialPortState.Error);
                    OnErrorOccurred(ex);
                    throw;
                }
            }
        }

        public void Stop()
        {
            lock (_syncRoot)
            {
                _isStopping = true;
                Task listeningTask = _listeningTask;

                if (_listeningCts != null && !_listeningCts.IsCancellationRequested)
                {
                    _listeningCts.Cancel();
                }

                if (_serialPort.IsOpen)
                {
                    _serialPort.Close();
                }

                if (listeningTask != null && !listeningTask.IsCompleted)
                {
                    try
                    {
                        listeningTask.Wait(100);
                    }
                    catch (AggregateException ex)
                    {
                        AggregateException flattenedException = ex.Flatten();
                        bool onlyCancellation = flattenedException.InnerExceptions.All(inner => inner is TaskCanceledException || inner is OperationCanceledException);
                        if (!onlyCancellation)
                        {
                            OnErrorOccurred(flattenedException);
                        }
                    }
                }

                _listeningTask = null;
                _listeningCts?.Dispose();
                _listeningCts = null;
            }

            UpdateState(SerialPortState.Stopped);
        }

        void ThreadStateListeningFunc(CancellationToken cancellationToken)
        {
            int lastCheck = Environment.TickCount;
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    //如果串口不存在了，说明设备被拔掉了，更新状态为Disconnected，并关闭串口
                    if (!ComportExists(_serialPort.PortName))
                    {
                        UpdateState(SerialPortState.Disconnected);

                        if (_serialPort.IsOpen)
                        {
                            _serialPort.Close();
                        }
                        Stop();
                    }

                    //串口未打开，且未处于正在关闭状态，则说明可能设备出现了异常，更新状态为Disconnected
                    if (!_isStopping && !_serialPort.IsOpen)
                    {
                        //5s内重连，超时则退出
                        if(Environment.TickCount - lastCheck <= 5000)
                        {
                            try
                            {
                                if (ReconnectSerialPort())
                                {
                                    UpdateState(SerialPortState.Listening);
                                }
                                else
                                {
                                    lastCheck = Environment.TickCount;
                                    continue;
                                }
                            }
                            catch
                            {
                                //重连失败，继续等待
                            }
                        }
                        else
                        {
                            UpdateState(SerialPortState.Disconnected);
                            Stop();
                        }
                    }

                    //如果超过10秒没有接收到数据，说明可能设备出现了异常，更新状态为Timeout

                    if (_serialPort.IsOpen && DateTime.Now - _lastReceivedDataTime > TimeSpan.FromMilliseconds(_receiveTimeoutMillSeconds))
                    {
                        UpdateState(SerialPortState.Timeout);
                        cancellationToken.WaitHandle.WaitOne(300);
                        continue;
                    }

                    if (_serialPort.IsOpen && _currentState != SerialPortState.Receiving)
                    {
                        UpdateState(SerialPortState.Listening);
                    }
                }
                catch (Exception ex)
                {
                    UpdateState(SerialPortState.Error);
                    OnErrorOccurred(ex);
                }

                cancellationToken.WaitHandle.WaitOne(300);
            }
        }
        bool ReconnectSerialPort()
        {
            if(ComportExists(_serialPort.PortName))
            {
                try
                {
                    _serialPort.Open();
                    UpdateState(SerialPortState.Listening);
                    return true;
                }
                catch
                {
                    _serialPort.Close();
                    return false;
                }
            }
            return false;

        }

        bool ComportExists(string portName)
        {
            string[] ports = SerialPort.GetPortNames();
            for (int i = 0; i < ports.Length; i++)
            {
                if(portName.ToUpper() == ports[i].ToUpper())
                {
                    return true;
                }
            }
            return false;
        }

        void SerialPortErrorReceived(object sender, SerialErrorReceivedEventArgs e)
        {
            UpdateState(SerialPortState.Error);
            OnErrorOccurred(new InvalidOperationException("串口通信发生错误: " + e.EventType));
        }

        void UpdateState(SerialPortState newState)
        {
            if (_currentState == newState)
            {
                return;
            }
            SerialPortState previousState;
            lock (_syncRoot)
            {
                previousState = _currentState;
                _currentState = newState;
            }
            StateChanged?.Invoke(this, new SerialPortStateChangedEventArgs(previousState, newState));
        }

        void OnDataCollected(SerialPortData data)
        {
            DataCollected?.Invoke(this, new CollectedDataEventArgs(data));
        }

        void OnErrorOccurred(Exception exception)
        {
            ErrorOccurred?.Invoke(this, new SerialPortErrorEventArgs(exception));
        }

        void ThrowIfDisposed()
        {
            if (_disposed)
            {
                throw new ObjectDisposedException(GetType().FullName);
            }
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            Stop();
            _serialPort.DataReceived -= SerialPortDataReceived;
            _serialPort.ErrorReceived -= SerialPortErrorReceived;
            _serialPort?.Dispose();
            _disposed = true;
        }
    }


    public enum SerialPortState
    {
        Stopped,
        Opening,
        Listening,
        Receiving,
        PortNotFound,
        Disconnected,
        Error,
        Timeout
    }

    public sealed class CollectedDataEventArgs : EventArgs
    {
        public CollectedDataEventArgs(SerialPortData data)
        {
            Data = data;
        }

        public SerialPortData Data { get; }
    }

    public sealed class SerialPortStateChangedEventArgs : EventArgs
    {
        public SerialPortStateChangedEventArgs(SerialPortState previousState, SerialPortState currentState)
        {
            PreviousState = previousState;
            CurrentState = currentState;
        }

        public SerialPortState PreviousState { get; }

        public SerialPortState CurrentState { get; }
    }

    public sealed class SerialPortErrorEventArgs : EventArgs
    {
        public SerialPortErrorEventArgs(Exception exception)
        {
            Exception = exception;
        }

        public Exception Exception { get; }
    }
}

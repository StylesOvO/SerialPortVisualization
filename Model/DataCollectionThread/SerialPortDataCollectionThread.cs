using Model.Infrastructure;
using System;
using System.Collections.Concurrent;
using System.IO;
using System.IO.Ports;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace Model.DataCollectionThread
{
    public class SerialPortDataCollectionThread : IDisposable
    {
        SerialPort _serialPort;
        readonly object _syncRoot = new object();
        Task _listeningTask;
        Task _sendMsgTask;
        Task _retryTask;
        Task _heartBeatTask;
        //待发送消息队列
        ConcurrentQueue<byte[]> _sendMsgQueue = new ConcurrentQueue<byte[]>();
        //已发送消息，待下位机回复ACK词典
        //byte:序号
        ConcurrentDictionary<byte, PendingMessage> _pendingMsgDic = new ConcurrentDictionary<byte, PendingMessage>();
        //消息序列号
        byte _seq = 0;
        CancellationTokenSource _cts;
        bool _disposed;
        bool _isStopping = false;
        int _receiveTimeoutMillSeconds;
        SerialPortState _currentState;
        DateTime _lastReceivedDataTime;
        int _reconnectDelay = 1000;
        const int MaxReconnectDelay = 30000;
        const int MaxRetryCount = 3;
        const int MaxRetryDelay = 5000;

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

        #region 事件
        public event EventHandler<CollectedDataEventArgs> DataCollected;

        public event EventHandler<SerialPortStateChangedEventArgs> StateChanged;

        public event EventHandler<SerialPortErrorEventArgs> ErrorOccurred;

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
            //直接发送数据，未进行协议解析处理，应考虑是否先进行协议解析，或者在订阅者中进行解析
            DataCollected?.Invoke(this, new CollectedDataEventArgs(data));
        }

        void OnErrorOccurred(Exception exception)
        {
            ErrorOccurred?.Invoke(this, new SerialPortErrorEventArgs(exception));
        }
        #endregion

        #region 状态信息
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
        #endregion

        #region 数据接收
        void SerialPortDataReceived(object sender, SerialDataReceivedEventArgs e)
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
                //连接正常，重置重联时间
                _reconnectDelay = 1000;
            }
            catch (Exception ex)
            {
                UpdateState(SerialPortState.Error);
                OnErrorOccurred(ex);
            }
        }

        void SerialPortErrorReceived(object sender, SerialErrorReceivedEventArgs e)
        {
            UpdateState(SerialPortState.Error);
            OnErrorOccurred(new InvalidOperationException("串口通信发生错误: " + e.EventType));
        }
        #endregion

        #region 对外接口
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
                    _cts = new CancellationTokenSource();
                    //线程状态监听
                    _listeningTask = Task.Run(() => ThreadStateListeningLoop(_cts.Token), _cts.Token);
                    //发送消息循环
                    _sendMsgTask = Task.Run(() => SendMsgLoop(_cts.Token), _cts.Token);
                    //重试循环
                    _retryTask = Task.Run(() => RetryLoop(_cts.Token), _cts.Token);
                    //心跳循环
                    _heartBeatTask = Task.Run(() => HeartBeatLoop(_cts.Token), _cts.Token);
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

                if (_cts != null && !_cts.IsCancellationRequested)
                {
                    _cts.Cancel();
                }

                CloseSerialPortSafe();
                WaitTasksFinished();
                _cts?.Dispose();
                _cts = null;
            }

            UpdateState(SerialPortState.Stopped);
        }

        public void Send(Cmd cmd, byte[] dataArr)
        {
            //将消息添加到消息队列
            byte[] packet = BuildPacket(cmd, dataArr);
            if (_sendMsgQueue != null)
            {
                _sendMsgQueue.Enqueue(packet);
            }
            //将消息添加到已发送消息词典，等待下位机返回ACK报文
            if (_pendingMsgDic != null)
            {
                _seq++;
                PendingMessage pMsg = new PendingMessage()
                {
                    Seq = _seq,
                    RetryCount = 0,
                    Time = DateTime.Now,
                    Data = packet
                };
                _pendingMsgDic.AddOrUpdate(_seq, (key) => pMsg, (key, pmsg) => pMsg);
            }
        }
        #endregion

        #region 工具函数
        bool ComportExists(string portName)
        {
            string[] ports = SerialPort.GetPortNames();
            for (int i = 0; i < ports.Length; i++)
            {
                if (portName.ToUpper() == ports[i].ToUpper())
                {
                    return true;
                }
            }
            return false;
        }
        bool ReconnectSerialPort()
        {
            if (ComportExists(_serialPort.PortName))
            {
                try
                {
                    CloseSerialPortSafe();
                    _serialPort.Open();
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
        void CloseSerialPortSafe()
        {
            try
            {
                if (_serialPort.IsOpen)
                    _serialPort.Close();
            }
            catch
            {

            }
        }

        void WaitTasksFinished()
        {
            try
            {
                Task[] tasks = new Task[] { _listeningTask, _sendMsgTask, _heartBeatTask, _retryTask }.Where(t => t != null).ToArray();
                if (tasks.Length == 0) return;

                // 等待最多 500ms，让任务优雅退出
                Task.WaitAll(tasks, 500);
            }
            catch (AggregateException ex)
            {
                // 忽略取消异常（正常现象）
                var ignored = ex.Flatten().InnerExceptions
                    .All(e => e is TaskCanceledException || e is OperationCanceledException);
            }
            catch
            {
                // 忽略其他超时错误
            }
        }
        #region Protocol
        byte[] BuildPacket(Cmd cmd, byte[] data)
        {
            return new byte[data.Length + 1];
        }
        #endregion

        #endregion

        #region 工作循环
        /// <summary>
        /// 线程状态循环
        /// </summary>
        /// <param name="ct"></param>
        /// <returns></returns>
        async Task ThreadStateListeningLoop(CancellationToken ct)
        {
            int lastCheck = Environment.TickCount;
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    //如果串口不存在了，说明设备被拔掉了，更新状态为Disconnected，并尝试等待接口重连
                    if (!ComportExists(_serialPort.PortName))
                    {
                        UpdateState(SerialPortState.Disconnected);
                        CloseSerialPortSafe();
                        //不停止循环，等待下一次重连
                        await Task.Delay(_reconnectDelay, ct);
                        continue;
                    }

                    //串口未打开，且未处于正在关闭状态，则说明可能设备出现了异常，更新状态为Disconnected
                    int retryCnt = 0;
                    if (!_isStopping && !_serialPort.IsOpen)
                    {
                        if (ReconnectSerialPort())
                        {
                            _lastReceivedDataTime = DateTime.Now;
                            _reconnectDelay = 1000;
                            retryCnt = 1;
                            UpdateState(SerialPortState.Listening);
                        }
                        else
                        {
                            UpdateState(SerialPortState.Disconnected);
                            retryCnt++;
                        }
                        await Task.Delay(Math.Min(_reconnectDelay * retryCnt, MaxReconnectDelay), ct);
                        continue;
                    }

                    //如果超过10秒没有接收到数据，说明可能设备出现了异常，更新状态为Timeout

                    if (_serialPort.IsOpen && DateTime.Now - _lastReceivedDataTime > TimeSpan.FromMilliseconds(_receiveTimeoutMillSeconds))
                    {
                        UpdateState(SerialPortState.Timeout);
                        continue;
                    }

                    if (_serialPort.IsOpen && _currentState != SerialPortState.Receiving)
                    {
                        UpdateState(SerialPortState.Listening);
                    }
                    ct.WaitHandle.WaitOne(300);
                }
                catch (Exception ex)
                {
                    UpdateState(SerialPortState.Error);
                    OnErrorOccurred(ex);
                }
                
                ct.WaitHandle.WaitOne(300);//等价于 Task.Delay(300, cancellationToken);
            }
        }
        /// <summary>
        /// 发送消息循环
        /// </summary>
        /// <param name="ct"></param>
        /// <returns></returns>
        async Task SendMsgLoop(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                if(_sendMsgQueue.TryDequeue(out byte[] data))
                {
                    try
                    {
                        if(_serialPort != null && _serialPort.IsOpen)
                        {
                            _serialPort.Write(data, 0, data.Length);
                        }
                    }
                    catch
                    {

                    }
                }
                await Task.Delay(300);
            }
        }
        /// <summary>
        /// 心跳循环
        /// </summary>
        /// <param name="ct"></param>
        /// <returns></returns>
        async Task HeartBeatLoop(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                Send(Cmd.Heartbeat, new byte[5]);
                await Task.Delay(5000);
            }
        }
        /// <summary>
        /// 重试循环
        /// </summary>
        /// <param name="ct"></param>
        /// <returns></returns>
        async Task RetryLoop(CancellationToken ct)
        {
            while (!ct.IsCancellationRequested)
            {
                foreach(var item in _pendingMsgDic)
                {
                    if(DateTime.Now.Subtract(item.Value.Time).TotalMilliseconds > MaxRetryDelay)
                    {
                        if(item.Value.RetryCount > MaxRetryCount)
                        {
                            _pendingMsgDic.TryRemove(item.Key, out _);
                            continue;
                        }
                        _sendMsgQueue.Enqueue(item.Value.Data);
                    }
                }
                await Task.Delay(500);
            }
        }
        #endregion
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

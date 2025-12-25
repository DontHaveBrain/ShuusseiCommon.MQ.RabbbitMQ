using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using ShuseiCommon.Common.MQ.BaseConfig;
using ShuseiCommon.Common.MQ.MQReceive;
using ShuseiCommon.DependencyInjection;
using ShuseiCommon.HelpCommon;
using ShuseiCommon.HTTP.DefineHttpInteraction;
using System.Collections.Concurrent;
using System.Text;
using System.Timers;
using Timer = System.Timers.Timer; 

namespace ShuseiCommon.Common.MQ
{
    [Injection(type = typeof(IMqCilent), serviceLifetime = ServiceLifetime.Singleton)]
    public class MqCilent : IMqCilent, IAsyncDisposable
    {
        private readonly IConfiguration _configuration;
        private readonly ILogger<MqCilent> _Log;

        private bool _disposed = false;
        private readonly object _disposeLock = new object();

        // 存储所有接收通道，用于关闭时清理
        private readonly ConcurrentDictionary<string, IChannel> _receiveChannels = new();

        // 存储消费者信息，用于重建
        private readonly ConcurrentDictionary<string, ConsumerInfo> _consumerInfos = new();

        // 防止重复重建消费者
        private readonly ConcurrentDictionary<string, bool> _recreatingConsumers = new();

        // 存储 Exchange 消费者信息，用于重建
        private readonly ConcurrentDictionary<string, ExchangeConsumerInfo> _exchangeConsumerInfos = new();

        private const string rabbitQueueNamePrefix = "ShuseiCommon_";

        // 使用信号量替代lock，支持异步
        private readonly SemaphoreSlim _receiveConnectionSemaphore = new(1, 1);
        private readonly SemaphoreSlim _publishConnectionSemaphore = new(1, 1);
        // 独立的 Channel 创建信号量，避免与连接信号量嵌套导致死锁
        private readonly SemaphoreSlim _publishChannelSemaphore = new(1, 1);

        // 健康检查定时器
        private Timer _healthCheckTimer;
        private const int HealthCheckIntervalMs = 30000; // 30秒检查一次

        // 指数退避重试配置
        private const int MaxRetryDelaySeconds = 60;
        private const int InitialRetryDelaySeconds = 5;

        // 连接状态统计
        private int _connectionRecoveryCount = 0;
        private int _consumerRecreateCount = 0;
        private DateTime _lastConnectionTime = DateTime.MinValue;

        private readonly MqConnectionConfig config;
        // 与rabbitmq建立的主连接，没有特殊情形不需要开新的--它相当于一个socket连接
        private IConnection _ReceiveConnection;

        /// <summary>
        /// 异步获取接收连接（推荐使用）
        /// </summary>
        private async Task<IConnection> GetReceiveConnectionAsync()
        {
            // 快速路径：连接正常
            if (_ReceiveConnection != null && _ReceiveConnection.IsOpen)
            {
                return _ReceiveConnection;
            }

            await _receiveConnectionSemaphore.WaitAsync();
            try
            {
                // 双重检查
                if (_ReceiveConnection != null && _ReceiveConnection.IsOpen)
                {
                    return _ReceiveConnection;
                }

                // 清理旧连接
                if (_ReceiveConnection != null && !_ReceiveConnection.IsOpen)
                {
                    _Log.LogWarning("ReceiveConnection 已关闭，正在重新创建连接...");
                    try { _ReceiveConnection.Dispose(); } catch { }
                    _ReceiveConnection = null;
                }

                // 创建新连接
                _ReceiveConnection = await MQFactory.CreateConnectionAsync();
                if (_ReceiveConnection == null)
                {
                    _Log.LogError("Rabbitmq无法获取到Connection");
                    return null;
                }

                // 注册所有连接事件
                RegisterReceiveConnectionEvents(_ReceiveConnection);

                _lastConnectionTime = DateTime.Now;
                _Log.LogInformation("ReceiveConnection 连接创建成功");

                return _ReceiveConnection;
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, "创建 ReceiveConnection 失败");
                return null;
            }
            finally
            {
                _receiveConnectionSemaphore.Release();
            }
        }

        /// <summary>
        /// 注册接收连接的所有事件（关键：确保连接稳定性）
        /// </summary>
        private void RegisterReceiveConnectionEvents(IConnection connection)
        {
            // 连接阻塞事件
            connection.ConnectionBlockedAsync += (sender, ea) =>
            {
                _Log.LogError($"[严重] ReceiveConnection 连接被阻止: {ea.Reason}");
                return Task.CompletedTask;
            };

            // 连接解除阻塞事件
            connection.ConnectionUnblockedAsync += (sender, ea) =>
            {
                _Log.LogInformation("ReceiveConnection 连接阻塞已解除");
                return Task.CompletedTask;
            };

            // 连接关闭事件
            connection.ConnectionShutdownAsync += async (sender, ea) =>
            {
                try
                {
                    _Log.LogWarning($"[警告] ReceiveConnection 连接关闭: ReplyCode={ea.ReplyCode}, ReplyText={ea.ReplyText}, Initiator={ea.Initiator}");

                    // 如果不是正常关闭且未在释放中，触发消费者重建
                    if (ea.ReplyCode != 200 && !_disposed)
                    {
                        _Log.LogInformation("检测到异常断开，将在连接恢复后重建消费者...");
                    }
                }
                catch (Exception ex)
                {
                    _Log.LogError(ex, "[异常] ConnectionShutdownAsync 处理异常");
                }
            };

            // ========== 关键：连接恢复事件 ==========
            // 注意：TopologyRecoveryEnabled = true 时，RabbitMQ 会自动恢复消费者
            // 这里只记录日志，延迟检查通道状态，避免与自动恢复冲突
            connection.RecoverySucceededAsync += async (sender, ea) =>
            {
                try
                {
                    Interlocked.Increment(ref _connectionRecoveryCount);
                    _Log.LogInformation($"[恢复成功] ReceiveConnection 连接恢复成功，累计恢复次数: {_connectionRecoveryCount}");

                    // 延迟一段时间后检查，让 RabbitMQ 自动恢复先完成
                    await Task.Delay(TimeSpan.FromSeconds(3)).ConfigureAwait(false);

                    // 只检查并重建那些自动恢复失败的消费者
                    await VerifyAndRebuildFailedConsumersAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _Log.LogError(ex, "[异常] RecoverySucceededAsync 处理异常");
                }
            };

            // 连接恢复失败事件
            connection.ConnectionRecoveryErrorAsync += (sender, ea) =>
            {
                _Log.LogError(ea.Exception, $"[恢复失败] ReceiveConnection 连接恢复失败");
                return Task.CompletedTask;
            };

            // 消费者恢复事件（RabbitMQ 自动恢复时触发）
            connection.RecoveringConsumerAsync += (sender, ea) =>
            {
                _Log.LogInformation($"[消费者自动恢复] 正在恢复消费者: {ea.ConsumerTag}");
                return Task.CompletedTask;
            };

            // 消费者标签变更事件（恢复后消费者标签可能改变）
            connection.ConsumerTagChangeAfterRecoveryAsync += (sender, ea) =>
            {
                _Log.LogInformation($"[消费者标签变更] 消费者标签从 {ea.TagBefore} 变更为 {ea.TagAfter}");
                return Task.CompletedTask;
            };

            // 回调异常事件
            connection.CallbackExceptionAsync += (sender, ea) =>
            {
                _Log.LogError(ea.Exception, "[回调异常] RabbitMQ 回调发生异常");
                return Task.CompletedTask;
            };
        }

        /// <summary>
        /// 验证并重建自动恢复失败的消费者
        /// 只重建那些通道已关闭的消费者，避免与 RabbitMQ 自动恢复冲突
        /// </summary>
        private async Task VerifyAndRebuildFailedConsumersAsync()
        {
            if (_disposed) return;

            var failedConsumers = new List<ConsumerInfo>();

            // 检查哪些消费者的通道已经失效
            foreach (var kvp in _consumerInfos)
            {
                var queueName = kvp.Key;
                var consumerInfo = kvp.Value;

                // 检查通道是否有效
                if (!_receiveChannels.TryGetValue(queueName, out var channel) || channel == null || !channel.IsOpen)
                {
                    _Log.LogWarning($"[验证] 队列 {queueName} 的通道无效，需要重建");
                    failedConsumers.Add(consumerInfo);
                }
                else
                {
                    _Log.LogDebug($"[验证] 队列 {queueName} 的通道有效，跳过重建");
                }
            }

            if (failedConsumers.Count == 0)
            {
                _Log.LogInformation("[验证完成] 所有消费者通道均有效，无需重建");
                return;
            }

            _Log.LogInformation($"[开始重建] 发现 {failedConsumers.Count} 个消费者需要重建");

            foreach (var consumerInfo in failedConsumers)
            {
                if (_disposed) break;

                try
                {
                    await RecreateConsumerWithRetryAsync(consumerInfo).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _Log.LogError(ex, $"重建消费者 {consumerInfo.QueueName} 失败");
                }
            }

            _Log.LogInformation("[重建完成] 消费者重建流程结束");
        }

        private IConnection _PublishConnection;

        /// <summary>
        /// 异步获取发布连接（推荐使用）
        /// </summary>
        private async Task<IConnection> GetPublishConnectionAsync()
        {
            // 快速路径：连接正常
            if (_PublishConnection != null && _PublishConnection.IsOpen)
            {
                return _PublishConnection;
            }

            await _publishConnectionSemaphore.WaitAsync().ConfigureAwait(false);
            try
            {
                // 双重检查
                if (_PublishConnection != null && _PublishConnection.IsOpen)
                {
                    return _PublishConnection;
                }

                // 清理旧连接
                if (_PublishConnection != null && !_PublishConnection.IsOpen)
                {
                    _Log.LogWarning("PublishConnection 已关闭，正在重新创建连接...");
                    try { _PublishConnection.Dispose(); } catch { }
                    _PublishConnection = null;
                    // 同时清理发布缓存，因为旧的 Channel 已经失效
                    await ClearCacheAsync().ConfigureAwait(false);
                }

                // 创建新连接
                _PublishConnection = await MQFactory.CreateConnectionAsync().ConfigureAwait(false);
                if (_PublishConnection == null)
                {
                    _Log.LogError("Rabbitmq无法获取到Connection");
                    return null;
                }

                // 注册发布连接事件
                RegisterPublishConnectionEvents(_PublishConnection);

                _Log.LogInformation("PublishConnection 连接创建成功");
                return _PublishConnection;
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, "创建 PublishConnection 失败");
                return null;
            }
            finally
            {
                _publishConnectionSemaphore.Release();
            }
        }

        /// <summary>
        /// 注册发布连接的事件
        /// </summary>
        private void RegisterPublishConnectionEvents(IConnection connection)
        {
            // 连接阻塞事件
            connection.ConnectionBlockedAsync += (sender, ea) =>
            {
                _Log.LogError($"PublishConnection 连接被阻止: {ea.Reason}");
                return Task.CompletedTask;
            };

            // 连接解除阻塞事件
            connection.ConnectionUnblockedAsync += (sender, ea) =>
            {
                _Log.LogInformation("PublishConnection 连接阻塞已解除");
                return Task.CompletedTask;
            };

            // 连接关闭事件
            connection.ConnectionShutdownAsync += async (sender, ea) =>
            {
                try
                {
                    _Log.LogWarning($"PublishConnection 连接关闭: ReplyCode={ea.ReplyCode}, ReplyText={ea.ReplyText}");
                    // 清理发布缓存
                    await ClearCacheAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    _Log.LogError(ex, "[异常] PublishConnection ConnectionShutdownAsync 处理异常");
                }
            };

            // 连接恢复成功事件
            connection.RecoverySucceededAsync += (sender, ea) =>
            {
                _Log.LogInformation("PublishConnection 连接恢复成功");
                return Task.CompletedTask;
            };

            // 连接恢复失败事件
            connection.ConnectionRecoveryErrorAsync += (sender, ea) =>
            {
                _Log.LogError(ea.Exception, "PublishConnection 连接恢复失败");
                return Task.CompletedTask;
            };
        }

        private Lazy<IConnectionFactory> _MQFactoryLazy;
        private IConnectionFactory MQFactory => _MQFactoryLazy.Value;

        /// <summary>
        /// 创建 ConnectionFactory（线程安全，由 Lazy 保证只执行一次）
        /// </summary>
        private IConnectionFactory CreateConnectionFactory()
        {
            try
            {
                var factory = new ConnectionFactory
                {
                    HostName = config.HostName,
                    Port = config.Port,
                    //VirtualHost = config.VirtualHost,
                    UserName = config.UserName,
                    Password = config.Password,

                    // ========== 连接恢复配置（关键） ==========
                    AutomaticRecoveryEnabled = true,                        // 启用自动恢复
                    TopologyRecoveryEnabled = true,                         // 自动恢复队列、交换机、绑定、消费者
                    NetworkRecoveryInterval = TimeSpan.FromSeconds(5),      // 断线后重连间隔（缩短为5秒）

                    // ========== 心跳配置（防止连接被中间设备断开） ==========
                    RequestedHeartbeat = TimeSpan.FromSeconds(30),          // 心跳检测间隔（缩短为30秒，更快检测断连）

                    // ========== 连接超时配置 ==========
                    ContinuationTimeout = TimeSpan.FromSeconds(30),         // RPC调用超时
                    HandshakeContinuationTimeout = TimeSpan.FromSeconds(30),// 握手超时

                    // ========== 消费者调度配置 ==========
                    ConsumerDispatchConcurrency = 1,                        // 消费者并发数，设为1保证顺序处理
                };

                _Log.LogInformation($"RabbitMQ ConnectionFactory 创建成功: Host={config.HostName}, Port={config.Port}");
                return factory;
            }
            catch (Exception ex)
            {
                _Log.LogError("Rabbitmq无法创建Factory" + ex.Message + ex.StackTrace);
                return null;
            }
        }

        private ConcurrentDictionary<string, PublishCacheData> _PublishCache = new ConcurrentDictionary<string, PublishCacheData>();

        /// <summary>
        /// 主构造函数（推荐使用，通过 DI 注入）
        /// </summary>
        public MqCilent(IConfiguration configuration, ILogger<MqCilent> log)
        {
            _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
            _Log = log ?? throw new ArgumentNullException(nameof(log));
            config = _configuration.GetSection("RabbitMq").Get<MqConnectionConfig>();

            if (config == null)
            {
                throw new InvalidOperationException("RabbitMq 配置节不存在或配置无效");
            }

            // 使用 Lazy 实现线程安全的延迟初始化
            _MQFactoryLazy = new Lazy<IConnectionFactory>(CreateConnectionFactory, LazyThreadSafetyMode.ExecutionAndPublication);

            InitializeHealthCheck();
        }

        /// <summary>
        /// 指定配置节的构造函数
        /// </summary>
        public MqCilent(IConfiguration configuration, ILogger<MqCilent> log, string rabbitSection)
        {
            _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
            _Log = log ?? throw new ArgumentNullException(nameof(log));

            if (string.IsNullOrEmpty(rabbitSection))
            {
                throw new ArgumentNullException(nameof(rabbitSection));
            }

            config = _configuration.GetSection(rabbitSection).Get<MqConnectionConfig>();

            if (config == null)
            {
                throw new InvalidOperationException($"{rabbitSection} 配置节不存在或配置无效");
            }

            // 使用 Lazy 实现线程安全的延迟初始化
            _MQFactoryLazy = new Lazy<IConnectionFactory>(CreateConnectionFactory, LazyThreadSafetyMode.ExecutionAndPublication);

            InitializeHealthCheck();
        }

        /// <summary>
        /// 初始化健康检查定时器
        /// </summary>
        private void InitializeHealthCheck()
        {
            _healthCheckTimer = new Timer(HealthCheckIntervalMs);
            _healthCheckTimer.Elapsed += OnHealthCheckTimerElapsed;
            _healthCheckTimer.AutoReset = true;
            _healthCheckTimer.Start();
            _Log?.LogInformation($"[健康检查] 定时器已启动，间隔: {HealthCheckIntervalMs / 1000} 秒");
        }

        /// <summary>
        /// 健康检查定时器事件处理（安全包装异步调用）
        /// </summary>
        private async void OnHealthCheckTimerElapsed(object sender, ElapsedEventArgs e)
        {
            try
            {
                await PerformHealthCheckAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // 捕获所有异常，防止 async void 导致应用崩溃
                _Log?.LogError(ex, "[健康检查] 定时器执行时发生未处理异常");
            }
        }

        /// <summary>
        /// 执行健康检查
        /// </summary>
        private async Task PerformHealthCheckAsync()
        {
            if (_disposed) return;

            try
            {
                // 检查接收连接状态
                await CheckReceiveConnectionHealthAsync();

                // 检查所有消费者通道状态
                await CheckConsumerChannelsHealthAsync();

                // 输出状态统计
                LogHealthStatus();
            }
            catch (Exception ex)
            {
                _Log?.LogError(ex, "[健康检查] 执行健康检查时发生异常");
            }
        }

        /// <summary>
        /// 检查接收连接健康状态
        /// </summary>
        private async Task CheckReceiveConnectionHealthAsync()
        {
            if (_ReceiveConnection == null || !_ReceiveConnection.IsOpen)
            {
                _Log?.LogWarning("[健康检查] 接收连接不可用，尝试重新建立连接...");

                try
                {
                    var connection = await GetReceiveConnectionAsync();
                    if (connection != null && connection.IsOpen)
                    {
                        _Log?.LogInformation("[健康检查] 接收连接已恢复");
                    }
                    else
                    {
                        _Log?.LogError("[健康检查] 接收连接恢复失败");
                    }
                }
                catch (Exception ex)
                {
                    _Log?.LogError(ex, "[健康检查] 重建接收连接时发生异常");
                }
            }
        }

        /// <summary>
        /// 检查所有消费者通道健康状态
        /// </summary>
        private async Task CheckConsumerChannelsHealthAsync()
        {
            foreach (var kvp in _consumerInfos)
            {
                var queueName = kvp.Key;
                var consumerInfo = kvp.Value;

                // 检查通道是否存在且有效
                if (!_receiveChannels.TryGetValue(queueName, out var channel) || channel == null || !channel.IsOpen)
                {
                    _Log?.LogWarning($"[健康检查] 队列 {queueName} 的通道不可用，触发重建...");

                    // 触发重建（如果没有正在重建）
                    if (!_recreatingConsumers.ContainsKey(queueName))
                    {
                        _ = TriggerConsumerRecreateAsync(consumerInfo, "健康检查发现通道不可用");
                    }
                }
            }
        }

        /// <summary>
        /// 输出健康状态日志
        /// </summary>
        private void LogHealthStatus()
        {
            var receiveConnStatus = _ReceiveConnection?.IsOpen == true ? "正常" : "断开";
            var publishConnStatus = _PublishConnection?.IsOpen == true ? "正常" : "断开";
            var activeChannels = _receiveChannels.Count(c => c.Value?.IsOpen == true);
            var totalConsumers = _consumerInfos.Count;

            _Log?.LogInformation($"[健康状态] 接收连接: {receiveConnStatus}, 发布连接: {publishConnStatus}, " +
                          $"活跃通道: {activeChannels}/{totalConsumers}, " +
                          $"连接恢复次数: {_connectionRecoveryCount}, 消费者重建次数: {_consumerRecreateCount}");
        }

        /// <summary>
        /// 获取当前健康状态（供外部调用）
        /// </summary>
        public HealthStatus GetHealthStatus()
        {
            return new HealthStatus
            {
                IsReceiveConnectionOpen = _ReceiveConnection?.IsOpen == true,
                IsPublishConnectionOpen = _PublishConnection?.IsOpen == true,
                ActiveChannelCount = _receiveChannels.Count(c => c.Value?.IsOpen == true),
                TotalConsumerCount = _consumerInfos.Count,
                ConnectionRecoveryCount = _connectionRecoveryCount,
                ConsumerRecreateCount = _consumerRecreateCount,
                LastConnectionTime = _lastConnectionTime
            };
        }
        /// <summary>
        /// 发送消息到指定队列 注意队列名称和传入的消息主体是对应的
        /// </summary>
        /// <param name="queueName">队列名称，建议使用枚举的Description</param>
        /// <param name="msgObj">消息主体，使用Json对象转字符串</param>
        public async Task<Result> Publish(string queueName, object msgObj)
        {
            // 队列名称
            queueName = rabbitQueueNamePrefix + queueName;
            try
            {
                // 获取或创建 Channel
                var (channel, properties) = await GetOrCreatePublishChannelAsync(queueName).ConfigureAwait(false);
                if (channel == null)
                {
                    return Result.Fail("无法获取发布通道");
                }

                // 发布消息
                properties.Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
                await channel.BasicPublishAsync(
                    exchange: "",
                    routingKey: queueName,
                    mandatory: false,
                    basicProperties: properties,
                    body: msgObj.ToJson().ToBytes(Encoding.UTF8)
                ).ConfigureAwait(false);

                return Result.Success();
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, $"发布消息到队列 {queueName} 失败");
                // 移除失效的缓存
                if (_PublishCache.TryRemove(queueName, out var failedCache))
                {
                    try { failedCache.Channel?.Dispose(); } catch { }
                }
                return Result.Fail(ex.Message + ex.StackTrace);
            }
        }

        /// <summary>
        /// 获取或创建发布 Channel（带缓存和有效性检查）
        /// </summary>
        private async Task<(IChannel channel, BasicProperties properties)> GetOrCreatePublishChannelAsync(string queueName)
        {
            // 尝试从缓存获取（快速路径，无锁）
            if (_PublishCache.TryGetValue(queueName, out var pcd))
            {
                // 检查 Channel 是否仍然有效
                if (pcd.Channel != null && pcd.Channel.IsOpen)
                {
                    return (pcd.Channel, pcd.Properties);
                }
                // Channel 已失效，移除缓存
                _PublishCache.TryRemove(queueName, out _);
                try { pcd.Channel?.Dispose(); } catch { }
            }

            // 使用独立的 Channel 信号量，避免与连接信号量嵌套导致死锁
            await _publishChannelSemaphore.WaitAsync().ConfigureAwait(false);
            try
            {
                // 双重检查
                if (_PublishCache.TryGetValue(queueName, out pcd) && pcd.Channel != null && pcd.Channel.IsOpen)
                {
                    return (pcd.Channel, pcd.Properties);
                }

                // 获取连接（GetPublishConnectionAsync 内部使用 _publishConnectionSemaphore，不会死锁）
                var connection = await GetPublishConnectionAsync().ConfigureAwait(false);
                if (connection == null)
                {
                    _Log.LogError("无法获取 PublishConnection");
                    return (null, null);
                }

                // 创建 Channel
                var channel = await connection.CreateChannelAsync().ConfigureAwait(false);

                // 声明队列（等待完成）
                await channel.QueueDeclareAsync(
                    queue: queueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false
                ).ConfigureAwait(false);

                // 设置消息属性
                var properties = new BasicProperties()
                {
                    Persistent = true,
                    DeliveryMode = DeliveryModes.Persistent,
                    Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds())
                };

                // 注册 Channel 关闭事件
                channel.ChannelShutdownAsync += (sender, ea) =>
                {
                    _Log.LogWarning($"发布 Channel 关闭 [{queueName}]: {ea.ReplyText}");
                    _PublishCache.TryRemove(queueName, out _);
                    return Task.CompletedTask;
                };

                // 加入缓存
                var cacheData = new PublishCacheData
                {
                    Channel = channel,
                    Properties = properties
                };
                _PublishCache.AddOrUpdate(queueName, cacheData, (k, v) =>
                {
                    try { v.Channel?.Dispose(); } catch { }
                    return cacheData;
                });

                return (channel, properties);
            }
            finally
            {
                _publishChannelSemaphore.Release();
            }
        }
        public async Task<Result> Publish(string exchangeType, string exchangeName, string queueName, string routingKey, object msgObj)
        {
            // 确保exchangeName不是空的
            if (string.IsNullOrEmpty(exchangeName))
                throw new ArgumentException("exchangeName cannot be null or empty.", nameof(exchangeName));

            // 队列名称
            queueName = rabbitQueueNamePrefix + queueName;
            // 缓存 key 包含 exchange 信息以区分不同的绑定
            var cacheKey = $"{exchangeName}:{queueName}:{routingKey}";

            try
            {
                // 获取或创建 Channel
                var (channel, properties) = await GetOrCreateExchangePublishChannelAsync(
                    cacheKey, exchangeType, exchangeName, queueName, routingKey
                ).ConfigureAwait(false);

                if (channel == null)
                {
                    return Result.Fail("无法获取发布通道");
                }

                // 发布消息
                properties.Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
                byte[] body = Encoding.UTF8.GetBytes(msgObj.ToJson());
                await channel.BasicPublishAsync(
                    exchange: exchangeName,
                    routingKey: routingKey ?? "",
                    mandatory: false,
                    basicProperties: properties,
                    body: body
                ).ConfigureAwait(false);

                return Result.Success();
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, $"发布消息到 Exchange {exchangeName} 失败");
                // 移除失效的缓存
                if (_PublishCache.TryRemove(cacheKey, out var failedCache))
                {
                    try { failedCache.Channel?.Dispose(); } catch { }
                }
                return Result.Fail(ex.Message + ex.StackTrace);
            }
        }

        /// <summary>
        /// 获取或创建 Exchange 发布 Channel
        /// </summary>
        private async Task<(IChannel channel, BasicProperties properties)> GetOrCreateExchangePublishChannelAsync(
            string cacheKey, string exchangeType, string exchangeName, string queueName, string routingKey)
        {
            // 尝试从缓存获取（快速路径，无锁）
            if (_PublishCache.TryGetValue(cacheKey, out var pcd))
            {
                if (pcd.Channel != null && pcd.Channel.IsOpen)
                {
                    return (pcd.Channel, pcd.Properties);
                }
                _PublishCache.TryRemove(cacheKey, out _);
                try { pcd.Channel?.Dispose(); } catch { }
            }

            // 使用独立的 Channel 信号量，避免与连接信号量嵌套导致死锁
            await _publishChannelSemaphore.WaitAsync().ConfigureAwait(false);
            try
            {
                // 双重检查
                if (_PublishCache.TryGetValue(cacheKey, out pcd) && pcd.Channel != null && pcd.Channel.IsOpen)
                {
                    return (pcd.Channel, pcd.Properties);
                }

                // 获取连接（GetPublishConnectionAsync 内部使用 _publishConnectionSemaphore，不会死锁）
                var connection = await GetPublishConnectionAsync().ConfigureAwait(false);
                if (connection == null)
                {
                    return (null, null);
                }

                var channel = await connection.CreateChannelAsync().ConfigureAwait(false);

                // 声明队列
                await channel.QueueDeclareAsync(
                    queue: queueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false
                ).ConfigureAwait(false);

                // 声明 Exchange
                await channel.ExchangeDeclareAsync(
                    exchange: exchangeName,
                    type: exchangeType,
                    durable: true,
                    autoDelete: false,
                    arguments: null
                ).ConfigureAwait(false);

                // 绑定队列到 Exchange
                await channel.QueueBindAsync(
                    queue: queueName,
                    exchange: exchangeName,
                    routingKey: routingKey ?? "",
                    arguments: null
                ).ConfigureAwait(false);

                var properties = new BasicProperties()
                {
                    Persistent = true,
                    DeliveryMode = DeliveryModes.Persistent,
                    Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds())
                };

                // 注册 Channel 关闭事件
                channel.ChannelShutdownAsync += (sender, ea) =>
                {
                    _Log.LogWarning($"Exchange 发布 Channel 关闭 [{cacheKey}]: {ea.ReplyText}");
                    _PublishCache.TryRemove(cacheKey, out _);
                    return Task.CompletedTask;
                };

                var cacheData = new PublishCacheData
                {
                    Channel = channel,
                    Properties = properties
                };
                _PublishCache.AddOrUpdate(cacheKey, cacheData, (k, v) =>
                {
                    try { v.Channel?.Dispose(); } catch { }
                    return cacheData;
                });

                return (channel, properties);
            }
            finally
            {
                _publishChannelSemaphore.Release();
            }
        }

        public async Task<bool> CreateReceiveTask(IRabbitMQReceive IReceive, ushort Qos = 1)
        {
            var queueName = rabbitQueueNamePrefix + IReceive.QueueName;

            // 存储消费者信息，用于后续重建
            var consumerInfo = new ConsumerInfo
            {
                Receiver = IReceive,
                Qos = Qos,
                QueueName = queueName
            };
            _consumerInfos.AddOrUpdate(queueName, consumerInfo, (k, v) => consumerInfo);

            return await CreateReceiveTaskInternal(consumerInfo);
        }

        /// <summary>
        /// 内部创建消费者任务（支持重建）
        /// </summary>
        private async Task<bool> CreateReceiveTaskInternal(ConsumerInfo consumerInfo)
        {
            var queueName = consumerInfo.QueueName;
            var IReceive = consumerInfo.Receiver;
            var Qos = consumerInfo.Qos;

            try
            {
                // 使用异步方法获取连接
                var connection = await GetReceiveConnectionAsync();
                if (connection == null)
                {
                    _Log.LogError($"[{queueName}] 无法获取RabbitMQ连接");
                    return false;
                }

                var channel = await connection.CreateChannelAsync();
                if (channel == null)
                {
                    _Log.LogError($"[{queueName}] 无法获取通道连接");
                    return false;
                }

                // 清理旧通道
                if (_receiveChannels.TryGetValue(queueName, out var oldChannel))
                {
                    try
                    {
                        if (oldChannel.IsOpen)
                        {
                            await oldChannel.CloseAsync();
                        }
                        oldChannel.Dispose();
                    }
                    catch { }
                }

                // 存储新通道引用
                _receiveChannels.AddOrUpdate(queueName, channel, (k, v) => channel);

                // ========== 注册 Channel 关闭事件 ==========
                channel.ChannelShutdownAsync += async (sender, ea) =>
                {
                    try
                    {
                        _Log.LogWarning($"[Channel关闭] 队列 {queueName}: ReplyCode={ea.ReplyCode}, ReplyText={ea.ReplyText}, Initiator={ea.Initiator}");

                        // 从缓存中移除
                        _receiveChannels.TryRemove(queueName, out _);

                        // 如果已经在释放中，不要重新创建
                        if (_disposed) return;

                        // 如果不是正常关闭，触发重建
                        if (ea.ReplyCode != 200)
                        {
                            await TriggerConsumerRecreateAsync(consumerInfo, $"Channel关闭: {ea.ReplyText}");
                        }
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[异常] ChannelShutdownAsync 处理异常，队列: {queueName}");
                    }
                };

                // 声明队列
                await channel.QueueDeclareAsync(queue: queueName, durable: true, exclusive: false, autoDelete: false, arguments: null);

                // 设置 QoS
                await channel.BasicQosAsync(0, Qos, false);

                // 创建消费者
                var consumer = new AsyncEventingBasicConsumer(channel);

                // ========== 关键：注册消费者注销事件（消费者被取消时触发） ==========
                // 注意：UnregisteredAsync 在消费者被服务器取消时触发
                consumer.UnregisteredAsync += async (sender, ea) =>
                {
                    try
                    {
                        _Log.LogWarning($"[消费者注销] 队列 {queueName} 的消费者被注销: {string.Join(",", ea.ConsumerTags)}");

                        if (_disposed) return;

                        // 触发重建
                        await TriggerConsumerRecreateAsync(consumerInfo, "消费者被服务器注销");
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[异常] UnregisteredAsync 处理异常，队列: {queueName}");
                    }
                };

                // 注册消费者注册成功事件
                consumer.RegisteredAsync += (sender, ea) =>
                {
                    _Log.LogInformation($"[消费者注册] 队列 {queueName} 消费者注册成功: {string.Join(",", ea.ConsumerTags)}");
                    return Task.CompletedTask;
                };

                // 注册消费者关闭事件
                consumer.ShutdownAsync += async (sender, ea) =>
                {
                    try
                    {
                        _Log.LogWarning($"[消费者关闭] 队列 {queueName}: ReplyCode={ea.ReplyCode}, ReplyText={ea.ReplyText}");

                        if (_disposed) return;

                        if (ea.ReplyCode != 200)
                        {
                            await TriggerConsumerRecreateAsync(consumerInfo, $"消费者关闭: {ea.ReplyText}");
                        }
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[异常] ShutdownAsync 处理异常，队列: {queueName}");
                    }
                };

                // 注册消息接收事件
                if (Qos == 1)
                {
                    // 单条消息处理模式：清理可能存在的旧批量资源
                    consumerInfo.DisposeBatchResources();

                    consumer.ReceivedAsync += async (sender, ea) =>
                    {
                        try
                        {
                            await IReceive.ConsumerReceive(sender, ea, channel);
                        }
                        catch (Exception ex)
                        {
                            _Log.LogError(ex, $"[消息处理异常] 队列 {queueName}");
                            // 确保消息被确认，避免消息堆积
                            try
                            {
                                await channel.BasicNackAsync(ea.DeliveryTag, false, true);
                            }
                            catch { }
                        }
                    };
                }
                else
                {
                    // 批量处理模式：先清理旧的批量处理资源，防止资源泄漏
                    consumerInfo.DisposeBatchResources();

                    // 批量处理容器和同步锁
                    var batchBuffer = new List<BasicDeliverEventArgs>();
                    var batchLock = new SemaphoreSlim(1, 1);
                    var batchTimer = new Timer(5000); // 5秒超时，确保剩余消息被处理

                    // 保存资源引用到 consumerInfo，以便重建时清理
                    consumerInfo.BatchLock = batchLock;
                    consumerInfo.BatchTimer = batchTimer;

                    // 定时器触发处理剩余消息
                    batchTimer.Elapsed += async (s, e) =>
                    {
                        // 检查是否已释放
                        if (_disposed) return;

                        await batchLock.WaitAsync().ConfigureAwait(false);
                        try
                        {
                            if (batchBuffer.Count > 0)
                            {
                                var batch = new List<BasicDeliverEventArgs>(batchBuffer);
                                batchBuffer.Clear();
                                await ProcessBatchAsync(IReceive, channel, batch, queueName).ConfigureAwait(false);
                            }
                        }
                        catch (Exception ex)
                        {
                            _Log.LogError(ex, $"[批量定时处理异常] 队列 {queueName}");
                        }
                        finally
                        {
                            batchLock.Release();
                        }
                    };
                    batchTimer.AutoReset = true;
                    batchTimer.Start();

                    consumer.ReceivedAsync += async (sender, ea) =>
                    {
                        await batchLock.WaitAsync().ConfigureAwait(false);
                        try
                        {
                            batchBuffer.Add(ea);

                            if (batchBuffer.Count >= Qos)
                            {
                                var batch = new List<BasicDeliverEventArgs>(batchBuffer);
                                batchBuffer.Clear();
                                // 重置定时器
                                batchTimer.Stop();
                                batchTimer.Start();
                                await ProcessBatchAsync(IReceive, channel, batch, queueName).ConfigureAwait(false);
                            }
                        }
                        catch (Exception ex)
                        {
                            _Log.LogError(ex, $"[批量消息处理异常] 队列 {queueName}");
                            // 对当前消息进行 NACK，重新入队
                            try
                            {
                                await channel.BasicNackAsync(ea.DeliveryTag, false, true).ConfigureAwait(false);
                            }
                            catch { }
                        }
                        finally
                        {
                            batchLock.Release();
                        }
                    };
                }

                // 开始消费
                await channel.BasicConsumeAsync(queueName, false, consumer);

                // 重置重试计数
                consumerInfo.RetryCount = 0;

                _Log.LogInformation($"[启动成功] 队列 {queueName} 消费者启动成功");
                return true;
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, $"[启动失败] 队列 {queueName} 消费者启动失败");
                return false;
            }
        }

        /// <summary>
        /// 处理批量消息
        /// </summary>
        private async Task ProcessBatchAsync(IRabbitMQReceive receiver, IChannel channel, List<BasicDeliverEventArgs> batch, string queueName)
        {
            if (batch == null || batch.Count == 0) return;

            try
            {
                // 调用业务处理
                await receiver.ConsumerReceive(null, batch[^1], channel, batch).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, $"[批量处理失败] 队列 {queueName}，消息数量: {batch.Count}");
                // 批量 NACK，重新入队
                foreach (var ea in batch)
                {
                    try
                    {
                        await channel.BasicNackAsync(ea.DeliveryTag, false, true).ConfigureAwait(false);
                    }
                    catch { }
                }
            }
        }

        /// <summary>
        /// 触发消费者重建（带防重和指数退避）
        /// </summary>
        private async Task TriggerConsumerRecreateAsync(ConsumerInfo consumerInfo, string reason)
        {
            var queueName = consumerInfo.QueueName;

            // 防止重复重建
            if (!_recreatingConsumers.TryAdd(queueName, true))
            {
                _Log.LogInformation($"[跳过重建] 队列 {queueName} 正在重建中，跳过本次触发");
                return;
            }

            try
            {
                _Log.LogInformation($"[触发重建] 队列 {queueName}，原因: {reason}");

                // 指数退避计算
                consumerInfo.RetryCount++;
                var delay = CalculateRetryDelay(consumerInfo.RetryCount);
                consumerInfo.LastRetryTime = DateTime.Now;

                _Log.LogInformation($"[等待重建] 队列 {queueName}，第 {consumerInfo.RetryCount} 次重试，等待 {delay.TotalSeconds} 秒");

                await Task.Delay(delay);

                // 再次检查是否已释放
                if (_disposed)
                {
                    _Log.LogInformation($"[取消重建] 队列 {queueName}，客户端已释放");
                    return;
                }

                // 执行重建
                var success = await RecreateConsumerWithRetryAsync(consumerInfo);

                if (success)
                {
                    Interlocked.Increment(ref _consumerRecreateCount);
                    _Log.LogInformation($"[重建成功] 队列 {queueName}，累计重建次数: {_consumerRecreateCount}");
                }
                else
                {
                    _Log.LogError($"[重建失败] 队列 {queueName}，将在下次触发时重试");
                }
            }
            finally
            {
                _recreatingConsumers.TryRemove(queueName, out _);
            }
        }

        /// <summary>
        /// 带重试的消费者重建
        /// </summary>
        private async Task<bool> RecreateConsumerWithRetryAsync(ConsumerInfo consumerInfo)
        {
            const int maxAttempts = 3;
            var queueName = consumerInfo.QueueName;

            for (int attempt = 1; attempt <= maxAttempts; attempt++)
            {
                try
                {
                    _Log.LogInformation($"[重建尝试] 队列 {queueName}，第 {attempt}/{maxAttempts} 次尝试");

                    var success = await CreateReceiveTaskInternal(consumerInfo);
                    if (success)
                    {
                        return true;
                    }
                }
                catch (Exception ex)
                {
                    _Log.LogError(ex, $"[重建异常] 队列 {queueName}，第 {attempt}/{maxAttempts} 次尝试失败");
                }

                if (attempt < maxAttempts)
                {
                    var delay = TimeSpan.FromSeconds(attempt * 2);
                    _Log.LogInformation($"[重建等待] 队列 {queueName}，等待 {delay.TotalSeconds} 秒后重试");
                    await Task.Delay(delay);
                }
            }

            _Log.LogError($"[重建放弃] 队列 {queueName}，已达到最大重试次数 {maxAttempts}");
            return false;
        }

        /// <summary>
        /// 计算指数退避延迟
        /// </summary>
        private TimeSpan CalculateRetryDelay(int retryCount)
        {
            // 指数退避：5s, 10s, 20s, 40s, 60s (最大)
            var delaySeconds = Math.Min(
                InitialRetryDelaySeconds * Math.Pow(2, retryCount - 1),
                MaxRetryDelaySeconds
            );
            return TimeSpan.FromSeconds(delaySeconds);
        }
        public async Task<Result> CreateReceiveTask(IRabbitMQReceiveExchange IReceive)
        {
            // 生成唯一标识
            var consumerKey = $"exchange:{IReceive.exchange}:{IReceive.routingKey}";

            // 存储消费者信息，用于后续重建
            var consumerInfo = new ExchangeConsumerInfo
            {
                Receiver = IReceive,
                ExchangeName = IReceive.exchange,
                ExchangeType = IReceive.type,
                RoutingKey = IReceive.routingKey
            };
            _exchangeConsumerInfos.AddOrUpdate(consumerKey, consumerInfo, (k, v) => consumerInfo);

            return await CreateExchangeReceiveTaskInternal(consumerInfo, consumerKey).ConfigureAwait(false);
        }

        /// <summary>
        /// 内部创建 Exchange 消费者任务（支持重建）
        /// </summary>
        private async Task<Result> CreateExchangeReceiveTaskInternal(ExchangeConsumerInfo consumerInfo, string consumerKey)
        {
            try
            {
                var connection = await GetReceiveConnectionAsync().ConfigureAwait(false);
                if (connection == null)
                {
                    _Log.LogError($"[{consumerKey}] 无法获取RabbitMQ连接");
                    return Result.Fail("无法获取RabbitMQ连接");
                }

                IChannel channel = await connection.CreateChannelAsync().ConfigureAwait(false);
                if (channel == null)
                {
                    _Log.LogError($"[{consumerKey}] 无法获取通道连接");
                    return Result.Fail("无法获取通道连接");
                }

                // 清理旧通道
                if (_receiveChannels.TryGetValue(consumerKey, out var oldChannel))
                {
                    try
                    {
                        if (oldChannel.IsOpen)
                        {
                            await oldChannel.CloseAsync().ConfigureAwait(false);
                        }
                        oldChannel.Dispose();
                    }
                    catch { }
                }

                // 存储新通道引用
                _receiveChannels.AddOrUpdate(consumerKey, channel, (k, v) => channel);

                // 注册 Channel 关闭事件
                channel.ChannelShutdownAsync += async (sender, ea) =>
                {
                    try
                    {
                        _Log.LogWarning($"[Exchange Channel关闭] {consumerKey}: {ea.ReplyText}");
                        _receiveChannels.TryRemove(consumerKey, out _);

                        if (_disposed) return;

                        if (ea.ReplyCode != 200)
                        {
                            await TriggerExchangeConsumerRecreateAsync(consumerInfo, consumerKey, $"Channel关闭: {ea.ReplyText}").ConfigureAwait(false);
                        }
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[异常] Exchange ChannelShutdownAsync 处理异常: {consumerKey}");
                    }
                };

                // 声明 Exchange
                await channel.ExchangeDeclareAsync(
                    exchange: consumerInfo.ExchangeName,
                    type: consumerInfo.ExchangeType
                ).ConfigureAwait(false);

                // 声明一个队列（名称随机）
                var queueDeclareResult = await channel.QueueDeclareAsync().ConfigureAwait(false);
                var queueName = queueDeclareResult.QueueName;
                consumerInfo.QueueName = queueName;

                // 将队列绑定到交换机
                await channel.QueueBindAsync(
                    queue: queueName,
                    exchange: consumerInfo.ExchangeName,
                    routingKey: consumerInfo.RoutingKey
                ).ConfigureAwait(false);

                // 创建消费者
                var consumer = new AsyncEventingBasicConsumer(channel);

                // 注册消费者事件
                consumer.UnregisteredAsync += async (sender, ea) =>
                {
                    try
                    {
                        _Log.LogWarning($"[Exchange消费者注销] {consumerKey}");
                        if (_disposed) return;
                        await TriggerExchangeConsumerRecreateAsync(consumerInfo, consumerKey, "消费者被注销").ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[异常] Exchange UnregisteredAsync 处理异常: {consumerKey}");
                    }
                };

                consumer.ReceivedAsync += async (sender, ea) =>
                {
                    try
                    {
                        await consumerInfo.Receiver.ConsumerReceive(sender, ea, channel).ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        _Log.LogError(ex, $"[Exchange消息处理异常] {consumerKey}");
                        try
                        {
                            await channel.BasicNackAsync(ea.DeliveryTag, false, true).ConfigureAwait(false);
                        }
                        catch { }
                    }
                };

                await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer).ConfigureAwait(false);

                consumerInfo.RetryCount = 0;
                _Log.LogInformation($"[Exchange启动成功] {consumerKey} 消费者启动成功");
                return Result.Success();
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, $"[Exchange启动失败] {consumerKey}");
                return Result.Fail(ex.Message + ex.StackTrace);
            }
        }

        /// <summary>
        /// 触发 Exchange 消费者重建
        /// </summary>
        private async Task TriggerExchangeConsumerRecreateAsync(ExchangeConsumerInfo consumerInfo, string consumerKey, string reason)
        {
            if (!_recreatingConsumers.TryAdd(consumerKey, true))
            {
                _Log.LogInformation($"[跳过重建] {consumerKey} 正在重建中");
                return;
            }

            try
            {
                _Log.LogInformation($"[触发重建] {consumerKey}，原因: {reason}");

                consumerInfo.RetryCount++;
                var delay = CalculateRetryDelay(consumerInfo.RetryCount);
                consumerInfo.LastRetryTime = DateTime.Now;

                await Task.Delay(delay).ConfigureAwait(false);

                if (_disposed) return;

                var result = await CreateExchangeReceiveTaskInternal(consumerInfo, consumerKey).ConfigureAwait(false);
                if (result.isSuccess)
                {
                    Interlocked.Increment(ref _consumerRecreateCount);
                    _Log.LogInformation($"[Exchange重建成功] {consumerKey}");
                }
            }
            finally
            {
                _recreatingConsumers.TryRemove(consumerKey, out _);
            }
        }
        /// <summary>
        /// 异步清理发布缓存
        /// </summary>
        private async Task ClearCacheAsync()
        {
            foreach (var item in _PublishCache.Values)
            {
                try
                {
                    if (item.Channel.IsOpen)
                    {
                        await item.Channel.CloseAsync().ConfigureAwait(false);
                    }
                    item.Channel.Dispose();
                }
                catch (Exception ex)
                {
                    _Log?.LogWarning($"清理缓存 Channel 时出错: {ex.Message}");
                }
            }
            _PublishCache.Clear();
        }

        /// <summary>
        /// 异步关闭所有连接和通道
        /// </summary>
        public async Task CloseAsync()
        {
            if (_disposed)
            {
                return;
            }

            _Log.LogInformation("开始关闭 RabbitMQ 连接...");

            try
            {
                // 关闭所有接收通道
                foreach (var kvp in _receiveChannels)
                {
                    try
                    {
                        if (kvp.Value.IsOpen)
                        {
                            await kvp.Value.CloseAsync();
                            _Log.LogInformation($"已关闭接收通道: {kvp.Key}");
                        }
                        kvp.Value.Dispose();
                    }
                    catch (Exception ex)
                    {
                        _Log.LogWarning($"关闭接收通道 {kvp.Key} 时出错: {ex.Message}");
                    }
                }
                _receiveChannels.Clear();

                // 关闭发布缓存中的通道
                foreach (var kvp in _PublishCache)
                {
                    try
                    {
                        if (kvp.Value.Channel.IsOpen)
                        {
                            await kvp.Value.Channel.CloseAsync();
                        }
                        kvp.Value.Channel.Dispose();
                    }
                    catch (Exception ex)
                    {
                        _Log.LogWarning($"关闭发布通道 {kvp.Key} 时出错: {ex.Message}");
                    }
                }
                _PublishCache.Clear();

                // 关闭接收连接
                if (_ReceiveConnection != null)
                {
                    try
                    {
                        if (_ReceiveConnection.IsOpen)
                        {
                            await _ReceiveConnection.CloseAsync();
                            _Log.LogInformation("已关闭接收连接");
                        }
                        _ReceiveConnection.Dispose();
                        _ReceiveConnection = null;
                    }
                    catch (Exception ex)
                    {
                        _Log.LogWarning($"关闭接收连接时出错: {ex.Message}");
                    }
                }

                // 关闭发布连接
                if (_PublishConnection != null)
                {
                    try
                    {
                        if (_PublishConnection.IsOpen)
                        {
                            await _PublishConnection.CloseAsync();
                            _Log.LogInformation("已关闭发布连接");
                        }
                        _PublishConnection.Dispose();
                        _PublishConnection = null;
                    }
                    catch (Exception ex)
                    {
                        _Log.LogWarning($"关闭发布连接时出错: {ex.Message}");
                    }
                }

                _Log.LogInformation("RabbitMQ 连接已全部关闭");
            }
            catch (Exception ex)
            {
                _Log.LogError(ex, "关闭 RabbitMQ 连接时发生异常");
            }
        }

        /// <summary>
        /// 异步释放资源（推荐使用）
        /// </summary>
        public async ValueTask DisposeAsync()
        {
            if (_disposed)
            {
                return;
            }

            lock (_disposeLock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
            }

            _Log?.LogInformation("[DisposeAsync] 开始异步释放 RabbitMQ 客户端资源...");

            // 停止健康检查定时器
            try
            {
                _healthCheckTimer?.Stop();
                _healthCheckTimer?.Dispose();
                _Log?.LogInformation("[DisposeAsync] 健康检查定时器已停止");
            }
            catch (Exception ex)
            {
                _Log?.LogWarning($"[DisposeAsync] 停止健康检查定时器时出错: {ex.Message}");
            }

            // 清理消费者的批量处理资源
            foreach (var kvp in _consumerInfos)
            {
                try
                {
                    kvp.Value.DisposeBatchResources();
                }
                catch (Exception ex)
                {
                    _Log?.LogWarning($"[DisposeAsync] 清理消费者 {kvp.Key} 批量资源时出错: {ex.Message}");
                }
            }

            // 清理消费者信息
            _consumerInfos.Clear();
            _exchangeConsumerInfos.Clear();
            _recreatingConsumers.Clear();

            // 异步关闭连接
            try
            {
                await CloseAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _Log?.LogError(ex, "[DisposeAsync] 关闭连接时出错");
            }

            // 释放信号量
            try
            {
                _receiveConnectionSemaphore?.Dispose();
                _publishConnectionSemaphore?.Dispose();
                _publishChannelSemaphore?.Dispose();
            }
            catch (Exception ex)
            {
                _Log?.LogWarning($"[DisposeAsync] 释放信号量时出错: {ex.Message}");
            }

            _Log?.LogInformation("[DisposeAsync] RabbitMQ 客户端资源异步释放完成");

            GC.SuppressFinalize(this);
        }

        /// <summary>
        /// 释放资源（同步版本，内部调用异步方法）
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (_disposed)
            {
                return;
            }

            lock (_disposeLock)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;

                if (disposing)
                {
                    _Log?.LogInformation("[Dispose] 开始释放 RabbitMQ 客户端资源...");

                    // 停止健康检查定时器
                    try
                    {
                        _healthCheckTimer?.Stop();
                        _healthCheckTimer?.Dispose();
                        _Log?.LogInformation("[Dispose] 健康检查定时器已停止");
                    }
                    catch (Exception ex)
                    {
                        _Log?.LogWarning($"[Dispose] 停止健康检查定时器时出错: {ex.Message}");
                    }

                    // 清理消费者的批量处理资源
                    foreach (var kvp in _consumerInfos)
                    {
                        try
                        {
                            kvp.Value.DisposeBatchResources();
                        }
                        catch (Exception ex)
                        {
                            _Log?.LogWarning($"[Dispose] 清理消费者 {kvp.Key} 批量资源时出错: {ex.Message}");
                        }
                    }

                    // 清理消费者信息
                    _consumerInfos.Clear();
                    _exchangeConsumerInfos.Clear();
                    _recreatingConsumers.Clear();

                    // 使用 Task.Run 避免同步上下文死锁
                    try
                    {
                        Task.Run(async () => await CloseAsync().ConfigureAwait(false)).GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        _Log?.LogError(ex, "[Dispose] 关闭连接时出错");
                    }

                    // 释放信号量
                    try
                    {
                        _receiveConnectionSemaphore?.Dispose();
                        _publishConnectionSemaphore?.Dispose();
                        _publishChannelSemaphore?.Dispose();
                    }
                    catch (Exception ex)
                    {
                        _Log?.LogWarning($"[Dispose] 释放信号量时出错: {ex.Message}");
                    }

                    _Log?.LogInformation("[Dispose] RabbitMQ 客户端资源释放完成");
                }
            }
        }

        ~MqCilent()
        {
            Dispose(false);
        }

        private class PublishCacheData
        {
            public IChannel Channel { get; set; }

            public BasicProperties Properties { get; set; }

        }

        /// <summary>
        /// 消费者信息，用于重建消费者
        /// </summary>
        private class ConsumerInfo
        {
            public IRabbitMQReceive Receiver { get; set; }
            public ushort Qos { get; set; }
            public string QueueName { get; set; }
            public int RetryCount { get; set; } = 0;
            public DateTime LastRetryTime { get; set; } = DateTime.MinValue;

            // 批量处理资源（需要在重建时清理）
            public Timer BatchTimer { get; set; }
            public SemaphoreSlim BatchLock { get; set; }

            /// <summary>
            /// 清理批量处理资源
            /// </summary>
            public void DisposeBatchResources()
            {
                try
                {
                    BatchTimer?.Stop();
                    BatchTimer?.Dispose();
                    BatchTimer = null;
                }
                catch { }

                try
                {
                    BatchLock?.Dispose();
                    BatchLock = null;
                }
                catch { }
            }
        }

        /// <summary>
        /// Exchange 消费者信息，用于重建消费者
        /// </summary>
        private class ExchangeConsumerInfo
        {
            public IRabbitMQReceiveExchange Receiver { get; set; }
            public string ExchangeName { get; set; }
            public string ExchangeType { get; set; }
            public string RoutingKey { get; set; }
            public string QueueName { get; set; }
            public int RetryCount { get; set; } = 0;
            public DateTime LastRetryTime { get; set; } = DateTime.MinValue;
        }
    }

    /// <summary>
    /// RabbitMQ 客户端健康状态
    /// </summary>
    public class HealthStatus
    {
        /// <summary>
        /// 接收连接是否打开
        /// </summary>
        public bool IsReceiveConnectionOpen { get; set; }

        /// <summary>
        /// 发布连接是否打开
        /// </summary>
        public bool IsPublishConnectionOpen { get; set; }

        /// <summary>
        /// 活跃通道数量
        /// </summary>
        public int ActiveChannelCount { get; set; }

        /// <summary>
        /// 总消费者数量
        /// </summary>
        public int TotalConsumerCount { get; set; }

        /// <summary>
        /// 连接恢复次数
        /// </summary>
        public int ConnectionRecoveryCount { get; set; }

        /// <summary>
        /// 消费者重建次数
        /// </summary>
        public int ConsumerRecreateCount { get; set; }

        /// <summary>
        /// 最后连接时间
        /// </summary>
        public DateTime LastConnectionTime { get; set; }

        /// <summary>
        /// 是否健康（所有连接正常且消费者活跃）
        /// </summary>
        public bool IsHealthy => IsReceiveConnectionOpen && ActiveChannelCount == TotalConsumerCount;

        public override string ToString()
        {
            return $"IsHealthy={IsHealthy}, ReceiveConn={IsReceiveConnectionOpen}, PublishConn={IsPublishConnectionOpen}, " +
                   $"Channels={ActiveChannelCount}/{TotalConsumerCount}, Recoveries={ConnectionRecoveryCount}, Recreates={ConsumerRecreateCount}";
        }
    }
}

using ShuseiCommon.Common.MQ.MQReceive;
using ShuseiCommon.HTTP.DefineHttpInteraction;

namespace ShuseiCommon.Common.MQ
{
    public interface IMqCilent : IDisposable
    {
        Task<Result> Publish(string queueName, object msgObj);
        Task<Result> Publish(string exchangeType, string exchangeName, string queueName, string routingKey, object msgObj);
        Task<bool> CreateReceiveTask(IRabbitMQReceive IReceive, ushort Qos = 1);
        Task<Result> CreateReceiveTask(IRabbitMQReceiveExchange IReceive);
        Task CloseAsync();

        /// <summary>
        /// 获取当前健康状态
        /// </summary>
        HealthStatus GetHealthStatus();
    }
}

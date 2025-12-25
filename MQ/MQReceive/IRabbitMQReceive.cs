using RabbitMQ.Client.Events;
using RabbitMQ.Client;
using System; 

namespace ShuseiCommon.Common.MQ.MQReceive
{
    /// <summary>
    /// 用于创建消费客户端任务
    /// </summary>
    public interface IRabbitMQReceive
    {
        /// <summary>
        /// 要监控的队列名
        /// </summary>
        string QueueName { get; set; }

        /// <summary>
        /// 指定队列的消费方法,使用该方法来对队列中的任务进行处理
        /// </summary>
        /// <param name="sender"></param>
        /// <param name="ea"></param>
        /// <param name="channel"></param> 
         Task ConsumerReceive(object sender, BasicDeliverEventArgs ea, IChannel channel);


        Task ConsumerReceive(object sender, BasicDeliverEventArgs ea, IChannel channel,List<BasicDeliverEventArgs> list);
    }
    public interface IRabbitMQReceiveExchange
    { 
        string exchange { get; set; }
        string type { get; set; }
        string routingKey { get;set; }
        /// <summary>
        /// 指定队列的消费方法,使用该方法来对队列中的任务进行处理
        /// </summary>
        /// <param name="sender"></param>
        /// <param name="ea"></param>
        /// <param name="channel"></param> 
        Task ConsumerReceive(object sender, BasicDeliverEventArgs ea, IChannel channel);
    }
}

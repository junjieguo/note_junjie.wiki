
[Pulsar 介绍](https://www.infoq.cn/article/1UaxFKWUhUKTY1t_5gPq)
除了统一消息 API 之外，由于 Pulsar 主题分区实际上是存储在 Apache BookKeeper 中，它还提供了一个读取 API（Reader），类似于消费者 API（但 Reader 没有游标管理），以便用户完全控制如何使用 Topic 中的消息。
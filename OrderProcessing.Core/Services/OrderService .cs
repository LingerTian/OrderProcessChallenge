using System.Text.Json;
using Microsoft.Extensions.Logging;
using OrderProcessing.Core.Models;
using OrderProcessing.Core.Exceptions;
using OrderProcessing.Core.Events;
using OrderProcessing.Core.Services;

namespace OrderProcessing.Core.Services
{
    /// <summary>
    /// 订单处理服务 - 包含需要修复的运行时异常问题
    /// </summary>
    public class OrderProcessingService : IDisposable
    {
        private readonly IPaymentService _paymentService;
        private readonly IRedisService _redisService;
        private readonly IDeadLetterQueue _deadLetterQueue;
        private readonly ILogger<OrderProcessingService> _logger;

        // 问题点 6: 静态字典导致内存泄漏
        private static readonly Dictionary<string, Order> _pendingOrders = new();
        private static int _concurrentRequests = 0;
        private bool _disposed = false;

        // 问题点 4: 事件订阅导致内存泄漏
        public event EventHandler<OrderProcessedEventArgs>? OrderProcessed;
        public event EventHandler<OrderFailedEventArgs>? OrderFailed;

        public OrderProcessingService(
            IPaymentService paymentService,
            IRedisService redisService,
            IDeadLetterQueue deadLetterQueue,
            ILogger<OrderProcessingService> logger)
        {
            _paymentService = paymentService ?? throw new ArgumentNullException(nameof(paymentService));
            _redisService = redisService ?? throw new ArgumentNullException(nameof(redisService));
            _deadLetterQueue = deadLetterQueue ?? throw new ArgumentNullException(nameof(deadLetterQueue));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));

            // 问题点 4: 事件订阅 - 可能导致内存泄漏
            _paymentService.PaymentCompleted += OnPaymentCompleted;
            _paymentService.PaymentFailed += OnPaymentFailed;
        }

        /// <summary>
        /// 处理订单 - 包含多个需要修复的问题
        /// 问题点 1: 异步死锁风险
        /// 问题点 2: 需要分布式锁实现幂等性
        /// 问题点 3: 需要重试机制
        /// </summary>
        public async Task<OrderResult> ProcessOrderAsync(string idempotencyKey, OrderRequest request)
        {
            if (string.IsNullOrWhiteSpace(idempotencyKey))
                throw new ArgumentException("Idempotency key cannot be empty", nameof(idempotencyKey));

            if (request == null)
                throw new ArgumentNullException(nameof(request));

            // 问题点 6: 并发计数器 - 存在竞态条件
            Interlocked.Increment(ref _concurrentRequests);

            try
            {
                _logger.LogInformation("Starting order processing for idempotency key: {IdempotencyKey}", idempotencyKey);

                // 问题点 2: TODO - Trae需要在这里实现分布式锁
                // 基于idempotencyKey防止重复处理
                var lockKey = $"order_lock_{idempotencyKey}";
                var lockAcquired = await AcquireDistributedLockAsync(lockKey, TimeSpan.FromSeconds(30));

                if (!lockAcquired)
                {
                    throw new DistributedLockException($"Failed to acquire distributed lock for key: {idempotencyKey}");
                }

                try
                {
                    // 问题点 3: TODO - Trae需要实现指数退避重试
                    var paymentResult = await ProcessPaymentWithRetryAsync(request);

                    if (!paymentResult.Success)
                    {
                        throw new PaymentException($"Payment failed: {paymentResult.ErrorMessage}");
                    }

                    // 问题点 6: 添加到静态字典 - 内存泄漏风险
                    var order = new Order
                    {
                        Id = Guid.NewGuid().ToString(),
                        Request = request,
                        CreatedAt = DateTime.UtcNow,
                        Status = OrderStatus.Processing,
                        TransactionId = paymentResult.TransactionId
                    };

                    lock (_pendingOrders)
                    {
                        _pendingOrders[order.Id] = order;
                    }

                    // 触发事件
                    OnOrderProcessed(new OrderProcessedEventArgs
                    {
                        OrderId = order.Id,
                        Timestamp = DateTime.UtcNow,
                        Amount = request.TotalAmount
                    });

                    _logger.LogInformation("Order processed successfully: {OrderId}", order.Id);

                    return new OrderResult
                    {
                        Success = true,
                        OrderId = order.Id,
                        ProcessedAt = DateTime.UtcNow,
                        TransactionId = paymentResult.TransactionId
                    };
                }
                finally
                {
                    // 问题点 2: TODO - Trae需要实现锁释放
                    await ReleaseDistributedLockAsync(lockKey);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Order processing failed for idempotency key: {IdempotencyKey}", idempotencyKey);

                // 问题点 5: TODO - Trae需要实现死信队列处理
                await StoreFailedOrderInDeadLetterQueueAsync(idempotencyKey, request, ex);

                // 触发失败事件
                OnOrderFailed(new OrderFailedEventArgs
                {
                    IdempotencyKey = idempotencyKey,
                    Exception = ex,
                    Timestamp = DateTime.UtcNow
                });

                return new OrderResult
                {
                    Success = false,
                    ErrorMessage = ex.Message,
                    ProcessedAt = DateTime.UtcNow
                };
            }
            finally
            {
                Interlocked.Decrement(ref _concurrentRequests);
            }
        }

        /// <summary>
        /// 问题点 3: TODO - Trae需要实现指数退避重试
        /// </summary>
        private async Task<PaymentResult> ProcessPaymentWithRetryAsync(OrderRequest request)
        {
            // 当前实现：没有重试机制
            // Trae需要：使用指数退避策略实现重试

            try
            {
                // 问题点 1: 可能的异步死锁风险
                return await _paymentService.ProcessPaymentAsync(request.PaymentMethod, request.TotalAmount);
            }
            catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
            {
                _logger.LogWarning("Payment service timeout occurred");
                throw;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Payment processing failed");
                throw;
            }
        }

        /// <summary>
        /// 问题点 2: TODO - Trae需要基于Redis实现分布式锁
        /// </summary>
        private async Task<bool> AcquireDistributedLockAsync(string lockKey, TimeSpan expiry)
        {
            // Trae需要实现基于Redis的分布式锁
            // 返回true表示获取锁成功，false表示失败

            throw new NotImplementedException("Trae需要实现分布式锁获取逻辑");
        }

        private async Task ReleaseDistributedLockAsync(string lockKey)
        {
            // Trae需要实现锁释放逻辑
            throw new NotImplementedException("Trae需要实现分布式锁释放逻辑");
        }

        /// <summary>
        /// 问题点 5: TODO - Trae需要实现死信队列存储
        /// </summary>
        private async Task StoreFailedOrderInDeadLetterQueueAsync(string idempotencyKey, OrderRequest request, Exception exception)
        {
            // Trae需要实现失败订单的死信队列存储
            throw new NotImplementedException("Trae需要实现死信队列存储逻辑");
        }

        /// <summary>
        /// 问题点 4: 事件处理方法 - 可能导致内存泄漏
        /// </summary>
        private void OnPaymentCompleted(object? sender, PaymentEventArgs e)
        {
            _logger.LogInformation("Payment completed for order: {OrderId}", e.OrderId);

            // 查找并更新订单状态
            Order? order = null;
            lock (_pendingOrders)
            {
                if (_pendingOrders.TryGetValue(e.OrderId!, out order))
                {
                    order.Status = OrderStatus.Completed;
                    order.CompletedAt = DateTime.UtcNow;
                }
            }
        }

        private void OnPaymentFailed(object? sender, PaymentEventArgs e)
        {
            _logger.LogWarning("Payment failed for order: {OrderId}", e.OrderId);

            // 更新订单状态
            Order? order = null;
            lock (_pendingOrders)
            {
                if (_pendingOrders.TryGetValue(e.OrderId!, out order))
                {
                    order.Status = OrderStatus.Failed;
                    order.FailedAt = DateTime.UtcNow;
                }
            }
        }

        protected virtual void OnOrderProcessed(OrderProcessedEventArgs e)
        {
            OrderProcessed?.Invoke(this, e);
        }

        protected virtual void OnOrderFailed(OrderFailedEventArgs e)
        {
            OrderFailed?.Invoke(this, e);
        }

        /// <summary>
        /// 问题点 4 & 6: TODO - Trae需要正确实现Dispose模式
        /// 修复事件订阅内存泄漏和静态字典清理
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                if (disposing)
                {
                    // TODO: Trae需要在这里正确清理事件订阅
                    // 当前实现：没有正确取消事件订阅

                    // TODO: Trae需要清理静态字典
                    // 当前实现：没有清理静态字典
                }

                _disposed = true;
            }
        }

        /// <summary>
        /// 获取当前并发请求数（用于测试）
        /// </summary>
        public static int GetConcurrentRequests() => _concurrentRequests;

        /// <summary>
        /// 获取待处理订单数（用于测试）
        /// </summary>
        public static int GetPendingOrdersCount()
        {
            lock (_pendingOrders)
            {
                return _pendingOrders.Count;
            }
        }

        /// <summary>
        /// 清理待处理订单（用于测试）
        /// </summary>
        public static void ClearPendingOrders()
        {
            lock (_pendingOrders)
            {
                _pendingOrders.Clear();
            }
        }
    }
}
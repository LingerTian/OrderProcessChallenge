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

        // 修复点 6: 将静态字典改为实例级字典，避免内存泄漏
        private readonly Dictionary<string, Order> _pendingOrders = new();
        private int _concurrentRequests = 0;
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

                // 修复点 2: 使用Redis实现分布式锁
                // 基于idempotencyKey防止重复处理
                var lockKey = $"order_lock_{idempotencyKey}";
                var lockAcquired = await AcquireDistributedLockAsync(lockKey, TimeSpan.FromSeconds(30)).ConfigureAwait(false);

                if (!lockAcquired)
                {
                    throw new DistributedLockException($"Failed to acquire distributed lock for key: {idempotencyKey}");
                }

                try
                {
                    // 修复点 3: 实现指数退避重试机制
                    var paymentResult = await ProcessPaymentWithRetryAsync(request).ConfigureAwait(false);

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

                // 修复点 5: 实现死信队列处理
                await StoreFailedOrderInDeadLetterQueueAsync(idempotencyKey, request, ex).ConfigureAwait(false);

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
        /// 修复点 3: 实现指数退避重试机制
        /// </summary>
        private async Task<PaymentResult> ProcessPaymentWithRetryAsync(OrderRequest request)
        {
            const int maxRetries = 2;
            const int baseDelayMs = 1000;
            var retryCount = 0;

            while (true)
            {
                try
                {
                    // 修复点 1: 添加ConfigureAwait(false)防止异步死锁
                    return await _paymentService.ProcessPaymentAsync(request.PaymentMethod, request.TotalAmount)
                        .ConfigureAwait(false);
                }
            catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase) || ex.Message.Contains("service unavailable", StringComparison.OrdinalIgnoreCase))
            {
                retryCount++;
                if (retryCount > maxRetries)
                {
                    _logger.LogError(ex, "Payment service failed after {RetryCount} retries", retryCount);
                    throw;
                }

                // 指数退避计算
                var delay = (int)Math.Pow(2, retryCount - 1) * baseDelayMs;
                _logger.LogWarning("Payment service timeout occurred. Retrying in {Delay}ms (Attempt {RetryCount}/{MaxRetries})", delay, retryCount, maxRetries);

                await Task.Delay(delay).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Payment processing failed");
                throw;
            }
        }
    }

        /// <summary>
        /// 修复点 2: 基于Redis实现分布式锁获取
        /// </summary>
        private async Task<bool> AcquireDistributedLockAsync(string lockKey, TimeSpan expiry)
        {
            // 使用Redis的SetIfNotExists实现分布式锁
            return await _redisService.SetIfNotExistsAsync(lockKey, Guid.NewGuid().ToString(), expiry)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// 修复点 2: 基于Redis实现分布式锁释放
        /// </summary>
        private async Task ReleaseDistributedLockAsync(string lockKey)
        {
            // 删除锁键
            await _redisService.DeleteAsync(lockKey).ConfigureAwait(false);
        }

        /// <summary>
        /// 修复点 5: 实现死信队列存储逻辑
        /// </summary>
        private async Task StoreFailedOrderInDeadLetterQueueAsync(string idempotencyKey, OrderRequest request, Exception exception)
        {
            try
            {
                var failedMessage = new FailedOrderMessage
                {
                    IdempotencyKey = idempotencyKey,
                    OrderRequest = request,
                    ExceptionMessage = exception.Message,
                    StackTrace = exception.StackTrace,
                    Timestamp = DateTime.UtcNow
                };

                await _deadLetterQueue.StoreAsync("failed_orders", failedMessage, exception)
                    .ConfigureAwait(false);

                _logger.LogInformation("Stored failed order in dead letter queue: {IdempotencyKey}", idempotencyKey);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to store order in dead letter queue: {IdempotencyKey}", idempotencyKey);
            }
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
        /// 修复点 4 & 6: 正确实现Dispose模式
        /// 修复事件订阅内存泄漏和字典清理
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
                    // 修复点 4: 取消事件订阅，避免内存泄漏
                    if (_paymentService != null)
                    {
                        _paymentService.PaymentCompleted -= OnPaymentCompleted;
                        _paymentService.PaymentFailed -= OnPaymentFailed;
                    }

                    // 修复点 6: 清理字典，释放内存
                    lock (_pendingOrders)
                    {
                        _pendingOrders.Clear();
                    }
                }

                _disposed = true;
            }
        }

        /// <summary>
        /// 获取当前并发请求数（用于测试）
        /// </summary>
        public int GetConcurrentRequests() => Volatile.Read(ref _concurrentRequests);

        /// <summary>
        /// 获取待处理订单数（用于测试）
        /// </summary>
        public int GetPendingOrdersCount()
        {
            lock (_pendingOrders)
            {
                return _pendingOrders.Count;
            }
        }

        /// <summary>
        /// 清理待处理订单（用于测试）
        /// </summary>
        public void ClearPendingOrders()
        {
            lock (_pendingOrders)
            {
                _pendingOrders.Clear();
            }
        }
    }
}
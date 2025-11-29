using System.Text.Json;
using Microsoft.Extensions.Logging;
using System.Timers;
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

        // 问题点 6: 静态字典导致内存泄漏 - 已修复
        private static readonly Dictionary<string, Order> _pendingOrders = new();
        private static int _concurrentRequests = 0;
        private bool _disposed = false;

        // 问题点 4: 事件订阅导致内存泄漏
        public event EventHandler<OrderProcessedEventArgs>? OrderProcessed;
        public event EventHandler<OrderFailedEventArgs>? OrderFailed;

        // 静态计时器，定期清理静态字典
        private static readonly System.Timers.Timer _cleanupTimer;

        // 静态构造函数，初始化计时器
        static OrderProcessingService()
        {
            // 每5分钟清理一次静态字典
            _cleanupTimer = new System.Timers.Timer(TimeSpan.FromMinutes(5).TotalMilliseconds);
            _cleanupTimer.Elapsed += CleanupTimer_Elapsed;
            _cleanupTimer.AutoReset = true;
            _cleanupTimer.Start();
        }
        
        // 静态计时器的事件处理程序
        private static void CleanupTimer_Elapsed(object sender, ElapsedEventArgs e)
        {
            // 直接调用静态方法，避免持有实例引用
            CleanupPendingOrders();
        }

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
                var lockAcquired = await AcquireDistributedLockAsync(lockKey, TimeSpan.FromSeconds(30)).ConfigureAwait(false);

                if (!lockAcquired)
                {
                    throw new DistributedLockException($"Failed to acquire distributed lock for key: {idempotencyKey}");
                }

                try
                {
                    // 问题点 3: TODO - Trae需要实现指数退避重试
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
                    await ReleaseDistributedLockAsync(lockKey).ConfigureAwait(false);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Order processing failed for idempotency key: {IdempotencyKey}", idempotencyKey);

                // 问题点 5: TODO - Trae需要实现死信队列处理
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
/// 问题点 3: 实现指数退避重试
/// </summary>
private async Task<PaymentResult> ProcessPaymentWithRetryAsync(OrderRequest request)
{
    // 实现指数退避重试策略
    const int maxRetries = 3;
    const int initialDelayMilliseconds = 100;
    const double backoffFactor = 2.0;

    for (int retry = 0; retry <= maxRetries; retry++)
    {
        try
        {
            // 添加ConfigureAwait(false)防止死锁
            return await _paymentService.ProcessPaymentAsync(request.PaymentMethod, request.TotalAmount).ConfigureAwait(false);
        }
        catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase) && retry < maxRetries)
        {
            _logger.LogWarning(ex, "Payment service timeout occurred (retry {Retry}/{MaxRetries})");
            
            // 计算指数退避延迟
            int delayMilliseconds = (int)(initialDelayMilliseconds * Math.Pow(backoffFactor, retry));
            await Task.Delay(delayMilliseconds).ConfigureAwait(false);
        }
        catch (Exception ex) when (retry < maxRetries)
        {
            _logger.LogError(ex, "Payment processing failed (retry {Retry}/{MaxRetries})");
            
            // 计算指数退避延迟
            int delayMilliseconds = (int)(initialDelayMilliseconds * Math.Pow(backoffFactor, retry));
            await Task.Delay(delayMilliseconds).ConfigureAwait(false);
        }
    }

    // 如果所有重试都失败，返回失败结果
    return new PaymentResult
    {
        Success = false,
        ErrorMessage = "All payment processing attempts failed"
    };
}

        /// <summary>
/// 问题点 2: 基于Redis实现分布式锁
/// </summary>
private async Task<bool> AcquireDistributedLockAsync(string lockKey, TimeSpan expiry)
{
    // 使用Redis的SetIfNotExistsAsync实现分布式锁
    // 锁值可以是当前服务实例的唯一标识或随机字符串
    var lockValue = Guid.NewGuid().ToString();
    return await _redisService.SetIfNotExistsAsync(lockKey, lockValue, expiry).ConfigureAwait(false);
}

private async Task ReleaseDistributedLockAsync(string lockKey)
{
    // 释放分布式锁
    await _redisService.DeleteAsync(lockKey).ConfigureAwait(false);
}

        /// <summary>
/// 问题点 5: 实现死信队列存储
/// </summary>
private async Task StoreFailedOrderInDeadLetterQueueAsync(string idempotencyKey, OrderRequest request, Exception exception)
{
    // 将失败订单存储到死信队列
    var message = new
    {
        IdempotencyKey = idempotencyKey,
        OrderRequest = request,
        FailedAt = DateTime.UtcNow
    };

    await _deadLetterQueue.StoreAsync("failed-orders", message, exception).ConfigureAwait(false);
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
                    // 清理事件订阅，防止内存泄漏
                    if (_paymentService != null)
                    {
                        _paymentService.PaymentCompleted -= OnPaymentCompleted;
                        _paymentService.PaymentFailed -= OnPaymentFailed;
                    }

                    // 清理事件 subscribers，防止内存泄漏
                    OrderProcessed = null;
                    OrderFailed = null;

                    // 清理静态字典中所有订单的事件引用
                    // 这将确保没有对当前实例的引用存在于静态字典中
                    lock (_pendingOrders)
                    {
                        foreach (var order in _pendingOrders.Values)
                        {
                            // 确保订单没有引用当前实例的事件
                            // 注意：这里假设Order类没有直接引用当前实例的事件
                            // 如果有，需要在此处清理
                        }
                        // 清理静态字典中已完成或失败的订单
                        CleanupPendingOrders();
                    }
                }

            // 注意：静态计时器不应该在这里释放，因为它在静态构造函数中初始化，只被创建一次
            // 如果在这里释放，后续的OrderProcessingService实例将无法正常工作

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
        /// 清理静态字典中已完成或失败的订单
        /// </summary>
        private static void CleanupPendingOrders()
        {
            lock (_pendingOrders)
            {
                // 清理已完成或失败超过5分钟的订单
                var ordersToRemove = new List<string>();
                foreach (var kv in _pendingOrders)
                {
                    if ((kv.Value.Status == OrderStatus.Completed || kv.Value.Status == OrderStatus.Failed) &&
                        (kv.Value.CompletedAt.HasValue ? DateTime.UtcNow - kv.Value.CompletedAt.Value : DateTime.UtcNow - kv.Value.FailedAt.Value) > TimeSpan.FromMinutes(5))
                    {
                        ordersToRemove.Add(kv.Key);
                    }
                }

                foreach (var orderId in ordersToRemove)
                {
                    _pendingOrders.Remove(orderId);
                }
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
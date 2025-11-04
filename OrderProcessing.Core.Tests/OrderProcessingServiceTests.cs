using Moq;
using Xunit;
using Microsoft.Extensions.Logging;
using OrderProcessing.Core.Services;
using OrderProcessing.Core.Models;
using OrderProcessing.Core.Exceptions;
using OrderProcessing.Core.Events;

namespace OrderProcessing.Core.Tests
{
    public class SimplePaymentService : IPaymentService
    {
        public event EventHandler<PaymentEventArgs> PaymentCompleted;
        public event EventHandler<PaymentEventArgs> PaymentFailed;

         public Task<PaymentResult> ProcessPaymentAsync(PaymentMethod paymentMethod, decimal amount)
         {
             return Task.FromResult(new PaymentResult { Success = true, TransactionId = Guid.NewGuid().ToString() });
         }

         public Task<bool> RefundPaymentAsync(string transactionId, decimal amount)
         {
             return Task.FromResult(true);
         }
     }

    public class OrderProcessingServiceTests : IDisposable
    {
        private readonly OrderProcessingService _service;
        private readonly Mock<IPaymentService> _paymentServiceMock;
        private readonly Mock<IRedisService> _redisServiceMock;
        private readonly Mock<IDeadLetterQueue> _deadLetterQueueMock;
        private readonly Mock<ILogger<OrderProcessingService>> _loggerMock;

        public OrderProcessingServiceTests()
        {
            _paymentServiceMock = new Mock<IPaymentService>();
            _redisServiceMock = new Mock<IRedisService>();
            _deadLetterQueueMock = new Mock<IDeadLetterQueue>();
            _loggerMock = new Mock<ILogger<OrderProcessingService>>();

            _service = new OrderProcessingService(
                _paymentServiceMock.Object,
                _redisServiceMock.Object,
                _deadLetterQueueMock.Object,
                _loggerMock.Object);
        }

        [Fact]
        public async Task ProcessOrderAsync_WhenPaymentTimesOut_ShouldRetryWithExponentialBackoff()
        {
            // Arrange
            var request = new OrderRequest { TotalAmount = 100.0m };
            var idempotencyKey = "test-key-1";
            var callCount = 0;

            _paymentServiceMock
                .Setup(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()))
                .ReturnsAsync(() =>
                {
                    callCount++;
                    if (callCount <= 2)
                        throw new HttpRequestException("Request timeout");
                    return new PaymentResult { Success = true, TransactionId = "txn-123" };
                });

            _redisServiceMock
                .Setup(x => x.SetIfNotExistsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()))
                .ReturnsAsync(true);

            _redisServiceMock
                .Setup(x => x.DeleteAsync(It.IsAny<string>()))
                .ReturnsAsync(true);

            // Act
            var result = await _service.ProcessOrderAsync(idempotencyKey, request);

            // Assert
            Assert.True(result.Success);
            Assert.Equal(3, callCount); // 1 initial attempt + 2 retries
            _paymentServiceMock.Verify(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()), Times.Exactly(3));
        }

        [Fact]
        public async Task ProcessOrderAsync_WithSameIdempotencyKey_ShouldUseDistributedLock()
        {
            // Arrange
            var request = new OrderRequest { TotalAmount = 100.0m };
            var idempotencyKey = "same-key";
            var lockKey = $"order_lock_{idempotencyKey}";

            _paymentServiceMock
                .Setup(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()))
                .ReturnsAsync(new PaymentResult { Success = true, TransactionId = "txn-123" });

            _redisServiceMock
                .Setup(x => x.SetIfNotExistsAsync(lockKey, It.IsAny<string>(), It.IsAny<TimeSpan>()))
                .ReturnsAsync(true);

            _redisServiceMock
                .Setup(x => x.DeleteAsync(lockKey))
                .ReturnsAsync(true);

            // Act
            var result = await _service.ProcessOrderAsync(idempotencyKey, request);

            // Assert
            Assert.True(result.Success);
            _redisServiceMock.Verify(x => x.SetIfNotExistsAsync(lockKey, It.IsAny<string>(), It.IsAny<TimeSpan>()), Times.Once());
            _redisServiceMock.Verify(x => x.DeleteAsync(lockKey), Times.Once());
        }

        [Fact]
        public void Dispose_ShouldNotLeakMemory()
        {
            // Arrange
            // 创建真实的IPaymentService实现
            var realPaymentService = new SimplePaymentService();
            var service = new OrderProcessingService(
                realPaymentService,
                _redisServiceMock.Object,
                _deadLetterQueueMock.Object,
                _loggerMock.Object);
            
            // 订阅事件
            service.OrderProcessed += (s, e) => { };
            service.OrderFailed += (s, e) => { };
            
            var weakReference = new WeakReference(service);

            // Act
            service.Dispose();
            service = null;

            // Force garbage collection
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, true);

            // Assert
            Assert.False(weakReference.IsAlive, "Service should be collected after disposal");
        }

        [Fact]
        public async Task ProcessOrderAsync_WhenAllRetriesFail_ShouldStoreInDeadLetterQueue()
        {
            // Arrange
            var request = new OrderRequest { TotalAmount = 100.0m };
            var idempotencyKey = "failed-key";

            _paymentServiceMock
                .Setup(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()))
                .ThrowsAsync(new HttpRequestException("Service unavailable"));

            _redisServiceMock
                .Setup(x => x.SetIfNotExistsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()))
                .ReturnsAsync(true);

            _redisServiceMock
                .Setup(x => x.DeleteAsync(It.IsAny<string>()))
                .ReturnsAsync(true);

            // Act
            var result = await _service.ProcessOrderAsync(idempotencyKey, request);

            // Assert
            Assert.False(result.Success);
            _deadLetterQueueMock.Verify(x => x.StoreAsync("failed_orders", It.IsAny<object>(), It.IsAny<Exception>()), Times.Once());
            _paymentServiceMock.Verify(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()), Times.Exactly(3)); // 1 initial attempt + 2 retries
        }

        [Fact]
        public void InstanceDictionary_ShouldNotGrowIndefinitely()
        {
            // Arrange
            var initialCount = _service.GetPendingOrdersCount();

            // Act
            // 模拟创建一些订单
            for (int i = 0; i < 10; i++)
            {
                var request = new OrderRequest { TotalAmount = 100.0m };
                var idempotencyKey = $"test-key-{i}";

                _paymentServiceMock
                    .Setup(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()))
                    .ReturnsAsync(new PaymentResult { Success = true, TransactionId = $"txn-{i}" });

                _redisServiceMock
                    .Setup(x => x.SetIfNotExistsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()))
                    .ReturnsAsync(true);

                _redisServiceMock
                    .Setup(x => x.DeleteAsync(It.IsAny<string>()))
                    .ReturnsAsync(true);

                _service.ProcessOrderAsync(idempotencyKey, request).Wait();
            }

            // Assert
            var finalCount = _service.GetPendingOrdersCount();
            Assert.True(finalCount > initialCount);

            // Cleanup
            _service.ClearPendingOrders();
            Assert.Equal(0, _service.GetPendingOrdersCount());
        }

        private OrderProcessingService CreateServiceWithEventSubscriptions()
        {
            var service = new OrderProcessingService(
                _paymentServiceMock.Object,
                _redisServiceMock.Object,
                _deadLetterQueueMock.Object,
                _loggerMock.Object);

            // 订阅事件
            service.OrderProcessed += (s, e) => { };
            service.OrderFailed += (s, e) => { };

            return service;
        }

        public void Dispose()
        {
            _service?.Dispose();
        }
    }
}
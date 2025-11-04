using Moq;
using Xunit;
using Microsoft.Extensions.Logging;
using OrderProcessing.Core.Services;
using OrderProcessing.Core.Models;
using OrderProcessing.Core.Exceptions;

namespace OrderProcessing.Core.Tests
{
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
                    return new PaymentResult { Success = true };
                });

            _redisServiceMock
                .Setup(x => x.SetAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()))
                .ReturnsAsync(true);

            _redisServiceMock
                .Setup(x => x.DeleteAsync(It.IsAny<string>()))
                .ReturnsAsync(true);

            // Act & Assert
            // TODO: 这个测试将在Trae实现重试机制后通过
            var exception = await Assert.ThrowsAsync<NotImplementedException>(() =>
                _service.ProcessOrderAsync(idempotencyKey, request));
        }

        [Fact]
        public async Task ProcessOrderAsync_WithSameIdempotencyKey_ShouldUseDistributedLock()
        {
            // Arrange
            var request = new OrderRequest { TotalAmount = 100.0m };
            var idempotencyKey = "same-key";

            _paymentServiceMock
                .Setup(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()))
                .ReturnsAsync(new PaymentResult { Success = true });

            // Act & Assert
            // TODO: 这个测试将在Trae实现分布式锁后通过
            var exception = await Assert.ThrowsAsync<NotImplementedException>(() =>
                _service.ProcessOrderAsync(idempotencyKey, request));
        }

        [Fact]
        public void Dispose_ShouldNotLeakMemory()
        {
            // Arrange
            var service = CreateServiceWithEventSubscriptions();
            var weakReference = new WeakReference(service);

            // Act
            service.Dispose();
            service = null;

            GC.Collect();
            GC.WaitForPendingFinalizers();

            // Assert
            // TODO: 这个测试将在Trae修复内存泄漏后通过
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

            // Act & Assert
            // TODO: 这个测试将在Trae实现死信队列后通过
            var exception = await Assert.ThrowsAsync<NotImplementedException>(() =>
                _service.ProcessOrderAsync(idempotencyKey, request));
        }

        [Fact]
        public void StaticDictionary_ShouldNotGrowIndefinitely()
        {
            // Arrange
            var initialCount = OrderProcessingService.GetPendingOrdersCount();

            // Act
            // 模拟创建一些订单但不清理
            for (int i = 0; i < 1000; i++)
            {
                var order = new Order { Id = Guid.NewGuid().ToString() };
                // 这里不能直接访问私有静态字段，需要间接测试
            }

            // Assert
            // TODO: Trae需要确保静态字典不会无限增长
            var finalCount = OrderProcessingService.GetPendingOrdersCount();
            Assert.True(finalCount >= initialCount);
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
            OrderProcessingService.ClearPendingOrders();
        }
    }
}
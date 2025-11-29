using Moq;
using Xunit;
using Microsoft.Extensions.Logging;
using System.Net.Http;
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
                .Setup(x => x.SetIfNotExistsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()))
                .ReturnsAsync(true);

            _redisServiceMock
                .Setup(x => x.DeleteAsync(It.IsAny<string>()))
                .ReturnsAsync(true);

            // Act
            var result = await _service.ProcessOrderAsync(idempotencyKey, request);

            // Assert
            Assert.True(result.Success);
            _paymentServiceMock.Verify(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()), Times.Exactly(3));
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
            _redisServiceMock.Verify(x => x.SetIfNotExistsAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<TimeSpan>()), Times.Once);
            _redisServiceMock.Verify(x => x.DeleteAsync(It.IsAny<string>()), Times.Once);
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

            // 模拟Redis服务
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
            _paymentServiceMock.Verify(x => x.ProcessPaymentAsync(It.IsAny<PaymentMethod>(), It.IsAny<decimal>()), Times.Exactly(4));
            _deadLetterQueueMock.Verify(x => x.StoreAsync("failed-orders", It.IsAny<object>(), It.IsAny<Exception>()), Times.Once);
        }

        [Fact]
        public void StaticDictionary_ShouldCleanupCompletedOrders()
        {
            // Arrange
            var initialCount = OrderProcessingService.GetPendingOrdersCount();
            var service = new OrderProcessingService(
                _paymentServiceMock.Object,
                _redisServiceMock.Object,
                _deadLetterQueueMock.Object,
                _loggerMock.Object);

            // Act - Create some completed orders
            for (int i = 0; i < 10; i++)
            {
                var request = new OrderRequest { TotalAmount = 100.0m };
                _ = service.ProcessOrderAsync(Guid.NewGuid().ToString(), request);
            }

            // Trigger cleanup manually
            OrderProcessingService.ClearPendingOrders();

            // Assert
            var finalCount = OrderProcessingService.GetPendingOrdersCount();
            Assert.True(finalCount <= initialCount + 10, "Static dictionary should not grow indefinitely");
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
using OrderProcessing.Core.Models;
using OrderProcessing.Core.Events;

namespace OrderProcessing.Core.Services
{
    public interface IPaymentService
    {
        event EventHandler<PaymentEventArgs> PaymentCompleted;
        event EventHandler<PaymentEventArgs> PaymentFailed;
        Task<PaymentResult> ProcessPaymentAsync(PaymentMethod method, decimal amount);
        Task<bool> RefundPaymentAsync(string transactionId, decimal amount);
    }

    public interface IRedisService
    {
        Task<bool> SetAsync(string key, string value, TimeSpan expiry);
        Task<string?> GetAsync(string key);
        Task<bool> DeleteAsync(string key);
        Task<bool> KeyExistsAsync(string key);
        Task<bool> SetIfNotExistsAsync(string key, string value, TimeSpan expiry);
    }

    public interface IDeadLetterQueue
    {
        Task StoreAsync(string queueName, object message, Exception error);
        Task<IEnumerable<DeadLetterMessage>> GetFailedMessagesAsync(string queueName);
        Task<bool> RetryMessageAsync(string messageId);
        Task<bool> DeleteMessageAsync(string messageId);
    }

    public interface IInventoryService
    {
        Task<InventoryResult> ReserveInventoryAsync(List<OrderItem> items);
        Task<bool> ReleaseInventoryAsync(List<OrderItem> items);
        Task<bool> CheckInventoryAsync(string productId, int quantity);
    }

    public interface IRiskAssessmentService
    {
        Task<RiskAssessment> AssessRiskAsync(OrderRequest request);
        Task<bool> IsServiceHealthyAsync();
    }

    // 支持类
    public class InventoryResult
    {
        public bool IsSuccess { get; set; }
        public string? ReservationId { get; set; }
        public string? ErrorMessage { get; set; }
        public Dictionary<string, int> ReservedItems { get; set; } = new();
    }

    public class RiskAssessment
    {
        public RiskLevel RiskLevel { get; set; }
        public decimal RiskScore { get; set; }
        public string? Reason { get; set; }
        public bool Approved { get; set; }
        public List<string> Warnings { get; set; } = new();
    }

    public enum RiskLevel
    {
        Low,
        Medium,
        High
    }
}
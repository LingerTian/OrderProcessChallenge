using System.Text.Json.Serialization;

namespace OrderProcessing.Core.Models
{
    public enum PaymentMethod
    {
        CreditCard,
        DebitCard,
        PayPal,
        BankTransfer
    }

    public enum OrderStatus
    {
        Pending,
        Processing,
        Completed,
        Failed,
        Cancelled
    }

    public class OrderRequest
    {
        public string? UserId { get; set; }
        public PaymentMethod PaymentMethod { get; set; }
        public decimal TotalAmount { get; set; }
        public List<OrderItem>? Items { get; set; }
        public DateTime RequestedAt { get; set; } = DateTime.UtcNow;
    }

    public class OrderItem
    {
        public string? ProductId { get; set; }
        public string? ProductName { get; set; }
        public int Quantity { get; set; }
        public decimal UnitPrice { get; set; }
    }

    public class Order
    {
        public string? Id { get; set; }
        public OrderRequest? Request { get; set; }
        public OrderStatus Status { get; set; }
        public DateTime CreatedAt { get; set; }
        public DateTime? CompletedAt { get; set; }
        public DateTime? FailedAt { get; set; }
        public string? TransactionId { get; set; }
    }

    public class OrderResult
    {
        public bool Success { get; set; }
        public string? OrderId { get; set; }
        public string? ErrorMessage { get; set; }
        public DateTime ProcessedAt { get; set; }
        public string? TransactionId { get; set; }
    }

    public class PaymentResult
    {
        public bool Success { get; set; }
        public string? TransactionId { get; set; }
        public string? ErrorMessage { get; set; }
        public DateTime ProcessedAt { get; set; }
    }

    public class DeadLetterMessage
    {
        public string? Id { get; set; }
        public string? QueueName { get; set; }
        public object? Message { get; set; }
        public ExceptionInfo? Exception { get; set; }
        public DateTime CreatedAt { get; set; }
        public int RetryCount { get; set; }
    }

    public class ExceptionInfo
    {
        public string? Message { get; set; }
        public string? StackTrace { get; set; }
        public string? Type { get; set; }
        public DateTime OccurredAt { get; set; }
    }

    public class FailedOrderMessage
    {
        public string? IdempotencyKey { get; set; }
        public OrderRequest? OrderRequest { get; set; }
        public string? ExceptionMessage { get; set; }
        public string? StackTrace { get; set; }
        public DateTime Timestamp { get; set; }
    }
}
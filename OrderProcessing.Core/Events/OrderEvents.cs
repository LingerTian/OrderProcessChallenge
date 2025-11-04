namespace OrderProcessing.Core.Events
{
    public class OrderProcessedEventArgs : EventArgs
    {
        public string? OrderId { get; set; }
        public DateTime Timestamp { get; set; }
        public decimal Amount { get; set; }
    }

    public class OrderFailedEventArgs : EventArgs
    {
        public string? IdempotencyKey { get; set; }
        public string? OrderId { get; set; }
        public Exception? Exception { get; set; }
        public DateTime Timestamp { get; set; }
    }

    public class PaymentEventArgs : EventArgs
    {
        public string? OrderId { get; set; }
        public string? TransactionId { get; set; }
        public decimal Amount { get; set; }
        public bool Success { get; set; }
        public DateTime Timestamp { get; set; }
    }
}
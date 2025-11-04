namespace OrderProcessing.Core.Exceptions
{
    public class OrderProcessingException : Exception
    {
        public string ErrorCode { get; }
        public string? OrderId { get; }

        public OrderProcessingException(string message, string errorCode, string? orderId = null)
            : base(message)
        {
            ErrorCode = errorCode;
            OrderId = orderId;
        }

        public OrderProcessingException(string message, string errorCode, Exception innerException, string? orderId = null)
            : base(message, innerException)
        {
            ErrorCode = errorCode;
            OrderId = orderId;
        }
    }

    public class DistributedLockException : OrderProcessingException
    {
        public DistributedLockException(string lockKey)
            : base($"Failed to acquire distributed lock: {lockKey}", "DISTRIBUTED_LOCK_FAILED")
        {
        }
    }

    public class PaymentException : OrderProcessingException
    {
        public PaymentException(string message)
            : base(message, "PAYMENT_FAILED")
        {
        }

        public PaymentException(string message, Exception innerException)
            : base(message, "PAYMENT_FAILED", innerException)
        {
        }
    }

    public class InventoryException : OrderProcessingException
    {
        public InventoryException(string message)
            : base(message, "INVENTORY_ERROR")
        {
        }
    }

    public class RiskAssessmentException : OrderProcessingException
    {
        public RiskAssessmentException(string message)
            : base(message, "RISK_ASSESSMENT_FAILED")
        {
        }
    }
}
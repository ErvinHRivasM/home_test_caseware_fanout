package com.caseware.fanout.infrastructure.aws;

/**
 * Signals a permanent downstream error (e.g., HTTP 400/404/422) that should not be
 * retried or trip the circuit breaker, and should route straight to the DLQ.
 */
public class DownstreamNonRetryableException extends RuntimeException {
    private final int statusCode;

    public DownstreamNonRetryableException(int statusCode, String message) {
        super(message);
        this.statusCode = statusCode;
    }

    public int getStatusCode() {
        return statusCode;
    }
}
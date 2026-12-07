package com.caseware.fanout.domain;

public enum TaskStatus {
    IN_PROGRESS,
    COMPLETED,
    FAILED_RETRYABLE,
    DEAD_LETTERED
}
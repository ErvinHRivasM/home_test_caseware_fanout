package com.caseware.fanout.domain;

/**
 * Represents the lifecycle action emitted by the global Product Template repository.
 */
public enum PublishEventType {
    /** A new template version has been published and made available to firms. */
    PUBLISHED,
    /** A previously published version has been revoked due to regulatory or content defects. */
    WITHDRAWN
}
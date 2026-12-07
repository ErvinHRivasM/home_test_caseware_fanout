package com.caseware.fanout.domain;

/**
 * Enforces strict data residency boundaries across regional data planes.
 * Customer engagement data must never cross regional boundaries (e.g., EU, Canada).
 */
public enum DataRegion {
    US_EAST("us-east-1"),
    EU_CENTRAL("eu-central-1"),
    CANADA_CENTRAL("ca-central-1");

    private final String awsRegionCode;

    DataRegion(String awsRegionCode) {
        this.awsRegionCode = awsRegionCode;
    }

    public String getAwsRegionCode() {
        return awsRegionCode;
    }
}
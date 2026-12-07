package com.caseware.fanout.domain;

import java.util.Collections;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Encapsulates DAG version ancestry, decline pinning, and withdrawal evaluation rules
 * for non-linear product template histories across markets.
 */
public final class VersionDagResolver {

    public record EvaluationResult(
            String nextPendingVersion,
            String nextPendingSummaryId,
            boolean includesDeclinedChanges,
            Set<String> unseenAncestorsFromBase
    ) {}

    private VersionDagResolver() {}

    /**
     * Computes the pending update state for an engagement given an incoming publish or withdrawal event.
     *
     * @param baseVersion        Version currently applied in the engagement.
     * @param currentPending     Version currently marked as pending (may be null).
     * @param declinedVersions   Versions explicitly declined by the firm.
     * @param event            Incoming template lifecycle event.
     */
    public static EvaluationResult resolve(
            String baseVersion,
            String currentPending,
            Set<String> declinedVersions,
            TemplatePublishEvent event
    ) {
        Objects.requireNonNull(baseVersion, "baseVersion must not be null");
        Objects.requireNonNull(event, "event must not be null");
        Set<String> declined = declinedVersions == null ? Set.of() : declinedVersions;

        if (event.isWithdrawal()) {
            return resolveWithdrawal(baseVersion, currentPending, declined, event);
        }

        String target = event.targetVersion();
        if (baseVersion.equals(target) || declined.contains(target)) {
            return new EvaluationResult(null, null, false, Set.of());
        }

        // Candidate versions introduced along the path to targetVersion
        Set<String> unseen = new HashSet<>(event.ancestorVersions());
        unseen.add(target);
        unseen.remove(baseVersion);

        boolean touchesDeclined = unseen.stream().anyMatch(declined::contains);

        // Filter out already-declined versions to identify net new unreviewed versions
        Set<String> netNewUnseen = new HashSet<>(unseen);
        netNewUnseen.removeAll(declined);

        // If the target version transitively includes a declined version (e.g., v5 declined, now v7 offered),
        // we still surface v7 so the practitioner can review the accumulated delta, explicitly flagged.
        if (netNewUnseen.isEmpty() && !touchesDeclined) {
            return new EvaluationResult(null, null, false, Set.of());
        }

        return new EvaluationResult(
                target,
                event.globalSummaryId(),
                touchesDeclined,
                Collections.unmodifiableSet(netNewUnseen)
        );
    }

    private static EvaluationResult resolveWithdrawal(
            String baseVersion,
            String currentPending,
            Set<String> declined,
            TemplatePublishEvent event
    ) {
        if (!Objects.equals(currentPending, event.targetVersion())) {
            return new EvaluationResult(currentPending, null, false, Set.of());
        }

        String fallback = event.fallbackVersion();
        if (fallback == null || fallback.isBlank() || fallback.equals(baseVersion) || declined.contains(fallback)) {
            return new EvaluationResult(null, null, false, Set.of());
        }

        boolean touchesDeclined = event.ancestorVersions().stream().anyMatch(declined::contains);
        return new EvaluationResult(fallback, event.globalSummaryId(), touchesDeclined, Set.of(fallback));
    }
}
"""Go test stages. Select before running so every actual skip is an error."""
from pathlib import Path
import re

# These cases require specific fault states or separate listeners. The
# release and special stages must produce PASS for the exact package/name.
RELEASE = {
    "internal/acceptance": """
        TestColdStartOfflineAlarmWithoutEMQX TestColdStartIngestorWithoutKafka
        TestColdStartInboxRecoversAfterDeviceLock TestColdStartCoreWithoutKafka
        TestColdStartDeadLettersLeaveInboxAvailable TestColdStartDeadLettersReachKafkaAfterRestart
        TestColdStartWorkerWithoutTDengine TestPrepareRunningKafkaOutage
        TestMQTTDuringRunningKafkaOutage TestColdStartSinkRecovery TestCompensationWhileMQTTOffline
        TestE2ELoadMultiTenantMultiDevice TestE2ESchemeTelemetryCommandAck
        TestE2EDeviceReceiptsDistinguishRejectedSamples TestE2ETelemetryCompensation TestE2ECompensateLargePayloads""",
    "cmd/dlq-replay": "TestE2EBatchReplaySkipsPermanentRecords TestE2EAckReplayPostgres",
    "internal/pipeline": "TestVerifiedArchiveRetainsOnlyReceipt TestHistorySurvivesVerifiedRawEviction",
}
SECURE = {
    "internal/kafkaclient": "TestSecureBroker",
    "internal/pipeline": "TestKafkaAuthenticatedRoundTrip",
}
STORAGE = {"internal/objectstore": "TestLocalS3", "internal/console": "TestLargeFirmwareRegistration"}
REQUIRED = {
    "internal/console": "TestBatchedOTA",
    "internal/pipeline": """TestOTAPublishDeadlineBoundedByTarget TestOutageDefersEntireDurableBatch
        TestQueuedReceiptsShareOneSinkRequest TestProcessingCoordinatorLossReplaysOnlyUncommittedOffsets
        TestMQTTResultRecoveryAfterWorkerReplacement""",
    "internal/acceptance": "TestOTARolloutConsoleLimits",
}


def cases(*groups):
    return {("iot/" + pkg, name) for group in groups for pkg, names in group.items() for name in names.split()}


# Mixed files predate the *_integration_test.go convention.
EXTERNAL = set("""
TestProductionCredentialProjection TestFailedRuntimeStartupClosesPostgres
TestGrafanaSupplement TestPlatformAlertConversation TestQueueReadiness
TestAlertReadyAgeExcludesFutureLeases TestAlertQueueProgressWhileOneReportIsBlocked
TestCommandTraceAcrossDispatchDeliveryAckAndTimeout TestOversizeCommandRejectedBeforeAcceptance
TestNearLimitAcceptedCommandPublishesToRealKafka TestJSONBValidationMatchesStorageLimits
TestBridgeInboxSurvivesKafkaAndDLQFailure TestBridgeNormalReceiptBehindColdDeadLetters
TestMQTTDeadLetterPreservesReceiptAcrossDelayedFailure TestTelemetryExpansionIsRejectedBeforePersistence
TestPaginationHasByteBudgetAndNoSkippedCommands TestEscapedTelemetryPaginationFitsWireBudget
TestExpiryCommitsWhileRealPostgresPublisherIsBlocked TestOversizedHistoricalRowFailsExplicitly
TestPartialTDengineBatchLeavesReceiptsPending TestShadowReadChecksCurrentDeviceAccess TestPostgresBurstReuse
""".split())


def exclusions(unit):
    scheduled = cases(RELEASE, SECURE, STORAGE)
    names = {name for _, name in scheduled}
    if unit:
        names.update(EXTERNAL)
        files = [Path(p) for p in (
            "internal/ota/dispatch_test.go", "internal/pgstore/fleet_webhook_test.go",
            "internal/pgstore/mqtt_outbox_test.go", "internal/pgstore/postgres_dispatch_test.go",
            "internal/pipeline/postgres_cancellation_test.go", "internal/telemetry/tdengine/timezone_test.go",
            "scripts/loadtest/reconcile_test.go",
        )]
        for root in ("cmd", "internal", "scripts"):
            files.extend(Path(root).rglob("*_integration_test.go"))
        for path in files:
            names.update(re.findall(r"^func\s+(Test\w+)\s*\(", path.read_text(), re.M))
    return "^(" + "|".join(sorted(names)) + ")$"

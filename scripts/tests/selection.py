"""Go test stages. Select before running so every actual skip is an error."""
from collections import defaultdict
import json
from pathlib import Path
import re
import subprocess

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
    "internal/pgtest": "TestInitCoversAllServices TestInitConflictRollsBackAllServices TestInitSeparatesRuntimeRoles",
    "internal/console": "TestBatchedOTA",
    "internal/pipeline": """TestOTAPublishDeadlineBoundedByTarget TestOutageDefersEntireDurableBatch
        TestConsumerSurvivesRepeatedCoordinatorOutage TestColdSinkDefersOnlyVerifiedBatchesThenRecovers TestCompensationRestartAcrossPages
        TestQueuedReceiptsShareOneSinkRequest TestProcessingCoordinatorLossReplaysOnlyUncommittedOffsets
        TestMQTTResultRecoveryAfterWorkerReplacement TestWorkerRecoversAfterMissingCommandPUBACK TestConsumerLagTracksGroupCommit
        TestPartitionStallTracksIndependentCommits TestArchiveLeaseFencesLateWriters TestArchiveFlowAndMinuteBudget TestArchiveWhileTelemetryArrives
        TestArchiveIsolatesTenantFailures TestArchiveRetentionAcrossDST""",
    "internal/acceptance": "TestOTARolloutConsoleLimits",
}


def cases(*groups):
    return {("iot/" + pkg, name) for group in groups for pkg, names in group.items() for name in names.split()}


# Mixed files predate the *_integration_test.go convention.
EXTERNAL = cases({
    "internal/acceptance": "TestProductionCredentialProjection",
    "internal/core": "TestFailedRuntimeStartupClosesPostgres",
    "internal/runtimeconfig": "TestPostgresBurstReuse",
    "internal/opsagent": """TestGrafanaSupplement TestPlatformAlertConversation TestQueueReadiness
        TestAlertReadyAgeExcludesFutureLeases TestAlertQueueProgressWhileOneReportIsBlocked""",
    "internal/pipeline": """TestCommandTraceAcrossDispatchDeliveryAckAndTimeout TestOversizeCommandRejectedBeforeAcceptance
        TestNearLimitAcceptedCommandPublishesToRealKafka TestJSONBValidationMatchesStorageLimits
        TestBridgeInboxSurvivesKafkaAndDLQFailure TestBridgeNormalReceiptBehindColdDeadLetters
        TestMQTTDeadLetterPreservesReceiptAcrossDelayedFailure TestTelemetryExpansionIsRejectedBeforePersistence
        TestPaginationHasByteBudgetAndNoSkippedCommands TestEscapedTelemetryPaginationFitsWireBudget
        TestExpiryCommitsWhileRealPostgresPublisherIsBlocked TestOversizedHistoricalRowFailsExplicitly
        TestPartialTDengineBatchLeavesReceiptsPending TestShadowReadChecksCurrentDeviceAccess""",
})


def exclusions(unit):
    scheduled = cases(RELEASE, SECURE, STORAGE)
    if unit:
        scheduled.update(EXTERNAL)
        files = [Path(p) for p in (
            "internal/ota/dispatch_test.go", "internal/pgstore/fleet_webhook_test.go",
            "internal/pgstore/mqtt_outbox_test.go", "internal/pgstore/postgres_dispatch_test.go",
            "internal/pipeline/postgres_cancellation_test.go", "internal/telemetry/tdengine/timezone_test.go",
            "scripts/loadtest/reconcile_test.go",
        )]
        for root in ("cmd", "internal", "scripts"):
            files.extend(Path(root).rglob("*_integration_test.go"))
        for path in files:
            names = re.findall(r"^func\s+(Test\w+)\s*\(", path.read_text(), re.M)
            scheduled.update(("iot/" + str(path.parent), name) for name in names)
    return scheduled


def discover(args, env):
    # Use the Go toolchain's build constraints and include executable examples and fuzz seeds.
    result = subprocess.run(args + ["-list", "^(Test|Example|Fuzz)", "./..."], env=env,
                            stdout=subprocess.PIPE, text=True)
    if result.returncode:
        print(result.stdout[-4000:])
        raise RuntimeError("go test discovery failed")
    found = set()
    for line in result.stdout.splitlines():
        event = json.loads(line)
        name = event.get("Output", "").strip()
        if event["Action"] == "output" and re.fullmatch(r"(?:Test|Example|Fuzz)\w*", name):
            found.add((event["Package"], name))
    if not found:
        raise RuntimeError("empty Go test inventory")
    return found


def batches(found, excluded):
    # Go applies -skip to every package in an invocation. Split only when
    # a name selected in one package must be excluded in another.
    skipped = {name for _, name in found & excluded}
    shared = skipped & {name for _, name in found - excluded}
    if not shared:
        yield ["./..."], skipped
        return
    by_package = defaultdict(set)
    for pkg, name in found & excluded:
        if name in shared:
            by_package[pkg].add(name)
    groups = defaultdict(list)
    for pkg in sorted({pkg for pkg, _ in found}):
        groups[frozenset(by_package[pkg])].append(pkg)
    for names, packages in groups.items():
        yield packages, (skipped - shared) | names

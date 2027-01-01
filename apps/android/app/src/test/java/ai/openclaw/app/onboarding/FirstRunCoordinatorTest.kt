package ai.openclaw.app.onboarding

import ai.openclaw.app.GatewayConnectionDisplay
import ai.openclaw.app.GatewayConnectionProblem
import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class FirstRunCoordinatorTest {
  @Test
  fun failedHandoffRetryPublishesReplacementBeforeRestartingMonitor() =
    runTest {
      val events = mutableListOf<String>()

      retryBootstrapHandoff(
        republish = {
          events += "discarded"
          events += "published"
        },
        resetMonitor = { events += "monitor-reset" },
      )

      assertEquals(listOf("discarded", "published", "monitor-reset"), events)
    }

  @Test
  fun pairingStatusIgnoresStaleCachedSetupCodeUntilFreshPairingCompletes() {
    assertFalse(
      shouldAcceptPairingStatus(
        gatewayStartRequested = false,
        pairingCommandSequence = null,
        statusCommandSequence = 5,
      ),
    )
    assertFalse(
      shouldAcceptPairingStatus(
        gatewayStartRequested = true,
        pairingCommandSequence = 6,
        statusCommandSequence = 5,
      ),
    )
    assertTrue(
      shouldAcceptPairingStatus(
        gatewayStartRequested = true,
        pairingCommandSequence = 6,
        statusCommandSequence = 6,
      ),
    )
    assertTrue(
      shouldAcceptPairingStatus(
        gatewayStartRequested = true,
        pairingCommandSequence = null,
        statusCommandSequence = 6,
      ),
    )
  }

  @Test
  fun connectionFailureDetailExtractsProblemsAndGatewayErrors() {
    assertNull(formatGatewayConnectionFailureDetail(GatewayConnectionDisplay(false, "Connecting…", null)))
    assertNull(formatGatewayConnectionFailureDetail(GatewayConnectionDisplay(false, "Offline", null)))
    assertEquals(
      "Gateway error: SSLHandshakeException",
      formatGatewayConnectionFailureDetail(
        GatewayConnectionDisplay(false, "Gateway error: SSLHandshakeException", null),
      ),
    )
    assertEquals(
      "UNAUTHORIZED: bootstrap token expired",
      formatGatewayConnectionFailureDetail(
        GatewayConnectionDisplay(
          isConnected = false,
          statusText = "bootstrap token expired",
          problem =
            GatewayConnectionProblem(
              code = "UNAUTHORIZED",
              message = "bootstrap token expired",
              reason = null,
              requestId = null,
              recommendedNextStep = null,
              pauseReconnect = true,
              retryable = false,
            ),
        ),
      ),
    )
  }

  @Test
  fun pairingResponseTimeoutDetailReportsStageSequencesAndLockGuidance() {
    val detail =
      formatPairingResponseTimeoutDetail(
        stageName = "gateway_ready",
        lastCommandSequence = 5,
        expectedCommandSequence = 6,
      )

    assertTrue(detail.contains("stage=gateway_ready"))
    assertTrue(detail.contains("lastCommand=5"))
    assertTrue(detail.contains("expectedCommand=6"))
    assertTrue(detail.contains("supervisor.lock"))
    assertTrue(detail.contains("ollama serve"))
  }

  @Test
  fun resumePreservesActiveNonProbeSupervisorOperations() {
    assertFalse(ai.openclaw.app.supervisor.shouldPreserveActiveOperationOnResume(false, null))
    assertFalse(
      ai.openclaw.app.supervisor.shouldPreserveActiveOperationOnResume(
        isMonitoring = true,
        activeOperation = ai.openclaw.app.supervisor.SupervisorOperation.Probe,
      ),
    )
    assertTrue(
      ai.openclaw.app.supervisor.shouldPreserveActiveOperationOnResume(
        isMonitoring = true,
        activeOperation = ai.openclaw.app.supervisor.SupervisorOperation.RequestGatewayPairing,
      ),
    )
    assertTrue(
      ai.openclaw.app.supervisor.shouldPreserveActiveOperationOnResume(
        isMonitoring = true,
        activeOperation = ai.openclaw.app.supervisor.SupervisorOperation.ApplyCapabilities,
      ),
    )
  }
}

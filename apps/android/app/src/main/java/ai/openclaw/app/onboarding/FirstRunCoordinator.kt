package ai.openclaw.app.onboarding

import ai.openclaw.app.GatewayConnectionDisplay
import ai.openclaw.app.ai.AiSetupState
import ai.openclaw.app.bootstrap.BootstrapDeliveryController
import ai.openclaw.app.bootstrap.BootstrapDeliveryState
import ai.openclaw.app.bootstrap.BootstrapHandoffController
import ai.openclaw.app.bootstrap.BootstrapHandoffService
import ai.openclaw.app.bootstrap.BootstrapHandoffState
import ai.openclaw.app.eligibility.AndroidDeviceEligibilityController
import ai.openclaw.app.eligibility.DeviceEligibility
import ai.openclaw.app.eligibility.DeviceEligibilitySnapshot
import ai.openclaw.app.supervisor.SupervisorControlController
import ai.openclaw.app.supervisor.SupervisorControlRepository
import ai.openclaw.app.supervisor.SupervisorControlState
import ai.openclaw.app.supervisor.SupervisorOperation
import ai.openclaw.app.supervisor.SupervisorStatusStage
import android.content.Context
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharingStarted
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.filter
import kotlinx.coroutines.flow.stateIn
import kotlinx.coroutines.launch

private const val DEFAULT_GATEWAY_CONNECT_TIMEOUT_MS = 45_000L

internal fun formatGatewayConnectionFailureDetail(display: GatewayConnectionDisplay): String? {
  val problem = display.problem
  if (problem != null) {
    val message = problem.message.trim()
    val code = problem.code?.trim().orEmpty()
    return when {
      code.isNotEmpty() && message.isNotEmpty() -> "$code: $message"
      message.isNotEmpty() -> message
      code.isNotEmpty() -> code
      else -> null
    }
  }
  val status = display.statusText.trim()
  return status.takeIf {
    it.startsWith("Gateway error:") ||
      it.startsWith("Failed:") ||
      it == "Connected (operator offline)" ||
      it == "Reconnecting…"
  }
}

internal fun shouldAcceptPairingStatus(
  gatewayStartRequested: Boolean,
  pairingCommandSequence: Long?,
  statusCommandSequence: Long,
): Boolean {
  if (!gatewayStartRequested) return false
  val minSequence = pairingCommandSequence ?: return true
  return statusCommandSequence >= minSequence
}

internal class FirstRunCoordinator(
  context: Context,
  private val scope: CoroutineScope,
  private val deviceEligibility: AndroidDeviceEligibilityController,
  private val bootstrapDelivery: BootstrapDeliveryController,
  private val bootstrapHandoff: BootstrapHandoffController,
  private val supervisorRepository: SupervisorControlRepository,
  private val supervisorControl: SupervisorControlController,
  private val gatewayConnected: StateFlow<Boolean>,
  aiSetupState: StateFlow<AiSetupState>,
  onboardingReceipt: StateFlow<OnboardingReceipt?>,
  private val connectGateway: suspend (String) -> FirstRunGatewayConnectResult,
  private val completeOnboarding: (OnboardingReceipt) -> Unit,
  private val gatewayConnectionDisplay: StateFlow<GatewayConnectionDisplay>? = null,
  private val gatewayConnectTimeoutMs: Long = DEFAULT_GATEWAY_CONNECT_TIMEOUT_MS,
) {
  private val appContext = context.applicationContext
  private val supervisorPresent = MutableStateFlow(supervisorRepository.load() != null)
  private val gatewayFailure = MutableStateFlow<FirstRunFailure?>(null)
  @Volatile private var gatewayStartRequested = false
  @Volatile private var pairingCommandSequence: Long? = null
  @Volatile private var connectStartedForFreshPairing = false
  @Volatile private var lastGatewayErrorDetail: String? = null
  private var consumedSetupCode: String? = null
  private var clearedSetupCode: String? = null
  private var gatewayConnectWatchdog: Job? = null
  private val localState =
    combine(
      deviceEligibility.state,
      bootstrapDelivery.state,
      bootstrapHandoff.state,
      supervisorPresent,
      supervisorControl.state,
    ) { eligibility, delivery, handoff, present, supervisor ->
      LocalFirstRunState(eligibility, delivery, handoff, present, supervisor)
    }
  val state: StateFlow<FirstRunState> =
    combine(
      localState,
      combine(
        gatewayConnected,
        aiSetupState,
        onboardingReceipt,
        gatewayFailure,
      ) { connected, aiSetup, receipt, pairingFailure ->
        RemoteFirstRunState(connected, aiSetup, receipt, pairingFailure)
      },
    ) { local, remote ->
      resolveFirstRunState(
        FirstRunSnapshot(
          onboardingReceipt = remote.receipt,
          deviceEligibility = local.deviceEligibility.eligibility,
          bootstrapDelivery = local.delivery,
          bootstrapHandoff = local.handoff,
          supervisorPresent = local.supervisorPresent,
          supervisorId = supervisorRepository.load()?.supervisorId,
          supervisor = local.supervisor,
          gatewayConnected = remote.gatewayConnected,
          aiSetup = remote.aiSetup,
          gatewayFailure = remote.gatewayFailure,
        ),
      )
    }.stateIn(
      scope,
      SharingStarted.Eagerly,
      initialState(
        onboardingReceipt = onboardingReceipt.value,
        gatewayConnected = gatewayConnected.value,
        aiSetup = aiSetupState.value,
      ),
    )

  init {
    scope.launch {
      bootstrapHandoff.state.collect { handoff ->
        if (handoff is BootstrapHandoffState.Ready) {
          supervisorPresent.value = supervisorRepository.load() != null
          supervisorControl.resume()
        }
      }
    }
    scope.launch {
      combine(
        deviceEligibility.state,
        bootstrapDelivery.state,
        bootstrapHandoff.state,
        supervisorPresent,
        onboardingReceipt,
      ) { eligibility, delivery, handoff, present, receipt ->
        receipt == null &&
          eligibility.eligibility == DeviceEligibility.Ready &&
          !present &&
          delivery is BootstrapDeliveryState.Ready &&
          handoff == BootstrapHandoffState.Stopped
      }.distinctUntilChanged()
        .filter { it }
        .collect { BootstrapHandoffService.start(appContext) }
    }
    gatewayConnectionDisplay?.let { displayFlow ->
      scope.launch {
        displayFlow.collect { display ->
          if (!connectStartedForFreshPairing) return@collect
          if (display.isConnected) {
            lastGatewayErrorDetail = null
            return@collect
          }
          val detail = formatGatewayConnectionFailureDetail(display)
          if (detail != null) {
            lastGatewayErrorDetail = detail
          }
          val problem = display.problem
          if (problem != null && problem.pauseReconnect && !problem.canAutoRetry) {
            failGatewayConnect(detail = detail, timedOut = false)
          }
        }
      }
    }
    scope.launch {
      combine(supervisorControl.state, gatewayConnected) { supervisor, connected ->
        supervisor to connected
      }.collect { (supervisor, connected) ->
        if (
          supervisor is SupervisorControlState.Waiting &&
          supervisor.command.operation == SupervisorOperation.RequestGatewayPairing
        ) {
          pairingCommandSequence = maxOf(pairingCommandSequence ?: 0L, supervisor.sequence)
          return@collect
        }
        val status = (supervisor as? SupervisorControlState.Status)?.value ?: return@collect
        if (status.stage != SupervisorStatusStage.GatewayPairingReady) return@collect
        if (
          !shouldAcceptPairingStatus(
            gatewayStartRequested = gatewayStartRequested,
            pairingCommandSequence = pairingCommandSequence,
            statusCommandSequence = status.commandSequence,
          )
        ) {
          return@collect
        }
        val setupCode = status.setupCode
        if (setupCode == null) {
          failGatewayConnect(detail = null, timedOut = false)
        } else if (!connected && setupCode != consumedSetupCode) {
          lastGatewayErrorDetail = null
          when (connectGateway(setupCode)) {
            FirstRunGatewayConnectResult.Started -> {
              consumedSetupCode = setupCode
              connectStartedForFreshPairing = true
              gatewayFailure.value = null
              startGatewayConnectWatchdog()
            }
            FirstRunGatewayConnectResult.InvalidSetup ->
              failGatewayConnect(detail = null, timedOut = false)
            FirstRunGatewayConnectResult.PortForwardingRequired -> {
              cancelGatewayConnectWatchdog()
              connectStartedForFreshPairing = false
              gatewayFailure.value = FirstRunFailure.GatewayPortForwarding
            }
          }
        } else if (connected && setupCode != clearedSetupCode) {
          cancelGatewayConnectWatchdog()
          connectStartedForFreshPairing = false
          clearedSetupCode = setupCode
          supervisorControl.resume()
        }
      }
    }
    scope.launch {
      state.collect { current ->
        val waitingForGateway =
          current is FirstRunState.EnvironmentSetup &&
            current.step is EnvironmentSetupStep.ConnectingGateway &&
            !current.step.starting
        if (!waitingForGateway) {
          cancelGatewayConnectWatchdog()
        } else if (connectStartedForFreshPairing) {
          startGatewayConnectWatchdog()
        }
        when {
          current is FirstRunState.Finalizing -> completeOnboarding(OnboardingReceipt.create(current.evidence))
          waitingForGateway && !gatewayStartRequested -> requestFreshGatewayPairing()
        }
      }
    }
  }

  private fun requestFreshGatewayPairing() {
    val currentSeq = (supervisorControl.state.value as? SupervisorControlState.Status)?.value?.commandSequence
    cancelGatewayConnectWatchdog()
    gatewayFailure.value = null
    consumedSetupCode = null
    clearedSetupCode = null
    connectStartedForFreshPairing = false
    lastGatewayErrorDetail = null
    pairingCommandSequence = currentSeq?.plus(1L)
    gatewayStartRequested = true
    supervisorControl.requestGatewayPairing()
  }

  private fun startGatewayConnectWatchdog() {
    if (gatewayConnectWatchdog?.isActive == true) return
    gatewayConnectWatchdog =
      scope.launch {
        delay(gatewayConnectTimeoutMs)
        val latest = state.value
        if (
          latest is FirstRunState.EnvironmentSetup &&
          latest.step is EnvironmentSetupStep.ConnectingGateway &&
          !latest.step.starting &&
          connectStartedForFreshPairing
        ) {
          failGatewayConnect(detail = lastGatewayErrorDetail, timedOut = true)
        }
      }
  }

  private fun cancelGatewayConnectWatchdog() {
    gatewayConnectWatchdog?.cancel()
    gatewayConnectWatchdog = null
  }

  private fun failGatewayConnect(
    detail: String?,
    timedOut: Boolean,
  ) {
    cancelGatewayConnectWatchdog()
    gatewayStartRequested = false
    pairingCommandSequence = null
    connectStartedForFreshPairing = false
    consumedSetupCode = null
    clearedSetupCode = null
    gatewayFailure.value = FirstRunFailure.GatewayPairing(exitCode = null, timedOut = timedOut, detail = detail)
  }

  internal fun reportGatewayConnectFailure(detail: String) {
    val current = state.value
    if (current == FirstRunState.Completed) return
    if (
      current is FirstRunState.EnvironmentSetup &&
      current.step is EnvironmentSetupStep.ConnectingGateway
    ) {
      failGatewayConnect(detail = detail.trim().takeIf(String::isNotEmpty), timedOut = false)
    }
  }

  fun resume() {
    deviceEligibility.refresh()
    if (state.value == FirstRunState.Completed) return
    if (deviceEligibility.state.value.eligibility != DeviceEligibility.Ready) return
    supervisorPresent.value = supervisorRepository.load() != null
    if (supervisorPresent.value) {
      val environment = state.value as? FirstRunState.EnvironmentSetup
      if (environment?.step is EnvironmentSetupStep.ConnectingGateway) {
        if (!gatewayStartRequested) {
          consumedSetupCode = null
          clearedSetupCode = null
          pairingCommandSequence = null
          connectStartedForFreshPairing = false
          lastGatewayErrorDetail = null
          cancelGatewayConnectWatchdog()
          supervisorControl.resume()
        }
        return
      }
      supervisorControl.resume()
    } else {
      if (
        bootstrapDelivery.state.value is BootstrapDeliveryState.Ready &&
        bootstrapHandoff.state.value == BootstrapHandoffState.Stopped
      ) {
        BootstrapHandoffService.start(appContext)
      }
      scope.launch { bootstrapDelivery.prepare() }
    }
  }

  fun installEnvironment() {
    if (
      (state.value as? FirstRunState.EnvironmentSetup)?.step ==
      EnvironmentSetupStep.InstallReady
    ) {
      supervisorControl.applyCapabilities(emptySet())
    }
  }

  fun readyBootstrapCommand(): String? = (bootstrapDelivery.state.value as? BootstrapDeliveryState.Ready)?.command

  fun copyBootstrapCommand(): Boolean = bootstrapDelivery.copyReadyCommand()

  fun retry() {
    when (val current = state.value) {
      is FirstRunState.Failed ->
        when (current.failure) {
          is FirstRunFailure.BootstrapDelivery -> scope.launch { bootstrapDelivery.resetAndPrepare() }
          is FirstRunFailure.BootstrapHandoff ->
            scope.launch {
              retryBootstrapHandoff(
                republish = bootstrapDelivery::resetAndPrepare,
                resetMonitor = bootstrapHandoff::reset,
              )
            }
          is FirstRunFailure.Supervisor -> supervisorControl.resume()
          is FirstRunFailure.Setup -> supervisorControl.retryCapabilities(current.failure.planId)
          is FirstRunFailure.SetupPlanRejected -> supervisorControl.resume()
          is FirstRunFailure.GatewayPairing,
          FirstRunFailure.GatewayPortForwarding,
          -> requestFreshGatewayPairing()
        }
      else -> resume()
    }
  }

  private fun initialState(
    onboardingReceipt: OnboardingReceipt?,
    gatewayConnected: Boolean,
    aiSetup: AiSetupState,
  ): FirstRunState =
    resolveFirstRunState(
      FirstRunSnapshot(
        onboardingReceipt = onboardingReceipt,
        deviceEligibility = deviceEligibility.state.value.eligibility,
        bootstrapDelivery = bootstrapDelivery.state.value,
        bootstrapHandoff = bootstrapHandoff.state.value,
        supervisorPresent = supervisorPresent.value,
        supervisorId = supervisorRepository.load()?.supervisorId,
        supervisor = supervisorControl.state.value,
        gatewayConnected = gatewayConnected,
        aiSetup = aiSetup,
        gatewayFailure = gatewayFailure.value,
      ),
    )
}

internal suspend fun retryBootstrapHandoff(
  republish: suspend () -> Unit,
  resetMonitor: () -> Unit,
) {
  republish()
  resetMonitor()
}

private data class LocalFirstRunState(
  val deviceEligibility: DeviceEligibilitySnapshot,
  val delivery: BootstrapDeliveryState,
  val handoff: BootstrapHandoffState,
  val supervisorPresent: Boolean,
  val supervisor: SupervisorControlState,
)

private data class RemoteFirstRunState(
  val gatewayConnected: Boolean,
  val aiSetup: AiSetupState,
  val receipt: OnboardingReceipt?,
  val gatewayFailure: FirstRunFailure?,
)

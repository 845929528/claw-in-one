package ai.openclaw.app.ai

/**
 * Narrows Gateway-advertised authentication methods to flows that can be completed from an
 * Android-hosted browser. Gateway remains the authority for method availability and credentials.
 */
internal object AndroidAuthSurfacePolicy {
  private const val OPENAI_PROVIDER_ID = "openai"
  private const val GOOGLE_PROVIDER_ID = "google"
  private const val GOOGLE_AI_STUDIO_CHOICE_ID = "gemini-api-key"
  const val OLLAMA_PROVIDER_ID = "ollama"
  const val OLLAMA_CHOICE_ID = "ollama"
  private val unsupportedManualProviderIds =
    setOf("setup-token", "github-copilot", "llama-cpp-existing-server", "lmstudio")

  fun ollamaAuthOption(): AiSetupAuthOption =
    AiSetupAuthOption(
      id = OLLAMA_CHOICE_ID,
      brandId = OLLAMA_PROVIDER_ID,
      label = "Ollama",
      hint = null,
      groupLabel = "Ollama",
      iconUrl = null,
      websiteUrl = null,
      kind = AiSetupAuthKind.Custom,
      featured = true,
    )

  fun featuredApiKeyProvider(providers: List<AiManualProvider>): AiManualProvider? =
    providers.firstOrNull { it.id == GOOGLE_AI_STUDIO_CHOICE_ID }
      ?: providers.firstOrNull { it.brandId == GOOGLE_PROVIDER_ID }

  fun setupDetection(detection: AiSetupDetection): AiSetupDetection {
    val compatibleManualProviders =
      detection.manualProviders.filter { provider ->
        provider.id !in unsupportedManualProviderIds
      }
    val preferGoogleApiKey = featuredApiKeyProvider(compatibleManualProviders) != null
    val compatibleOptions =
      detection.authOptions
        .filter { it.kind == AiSetupAuthKind.OAuth || it.kind == AiSetupAuthKind.DeviceCode }
        .filterNot { option ->
          option.brandId == OPENAI_PROVIDER_ID && option.kind == AiSetupAuthKind.OAuth
        }
    val hasOpenAiDevicePairing =
      compatibleOptions.any { it.brandId == OPENAI_PROVIDER_ID && it.kind == AiSetupAuthKind.DeviceCode }
    val options =
      compatibleOptions.map { option ->
        when {
          preferGoogleApiKey -> option.copy(featured = false)
          hasOpenAiDevicePairing ->
            option.copy(featured = option.brandId == OPENAI_PROVIDER_ID && option.kind == AiSetupAuthKind.DeviceCode)
          else -> option
        }
      }
    return detection.copy(
      candidates = emptyList(),
      unavailableCandidates = emptyList(),
      authOptions = options,
      manualProviders = compatibleManualProviders,
    )
  }
}

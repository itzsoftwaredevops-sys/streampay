export * from "./generated.js";

export { StreamPayClient, signerFromKeypair } from "./client.js";
export type { BuildUnsignedOptions, ImportSignedOptions, Signer, StreamPayClientOptions, SubmitSignedOptions } from "./client.js";
export {
  AIRGAP_ENVELOPE_SCHEMA,
  AirGapError,
  createUnsignedEnvelope,
  decodeQrChunks,
  encodeQrChunks,
  exportUnsignedEnvelope,
  importSignedEnvelope,
  parseUnsignedEnvelope,
  verifySignedEnvelope,
} from "./airgap.js";
export type {
  AirGapEnvelopeExpectation,
  AirGapErrorCode,
  AirGapSignedEnvelope,
  AirGapUnsignedEnvelope,
  QrChunkOptions,
  SignedEnvelopeExpectation,
} from "./airgap.js";
export { StreamPayMethods, StreamAdminMethods } from "./methods.js";
export {
  classifyContractError,
  classifyError,
  CLI_EXIT_CODES,
  decodeError,
  ERROR_TAXONOMY,
  isRetryableError,
  StreamPayError,
  SYNTHETIC_ERROR_TAXONOMY,
} from "./errors.js";
export type {
  ContractFailure,
  ErrorCategory,
  ErrorTaxonomyEntry,
  FailureKind,
  StreamPayErrorOptions,
} from "./errors.js";
export { decodeEvent, decodeEventXdr, decodeEvents } from "./events.js";
export {
  DEFAULT_RETRY_POLICY,
  backoffCeiling,
  backoffDelay,
  isTransientError,
  resolveRetryPolicy,
  retryAfterMs,
} from "./retry.js";
export type {
  Clock,
  ResolvedRetryPolicy,
  RetryAttemptInfo,
  RetryStage,
  SubmitRetryPolicy,
} from "./retry.js";
export {
  MAX_CLAIM_ALL_CHUNK,
  collectPages,
  iterateRecipientStreams,
  planClaimAll,
} from "./pagination.js";
export type {
  DuplicateStreamPolicy,
  IndexRole,
  IterateRecipientStreamsOptions,
  PlanClaimAllOptions,
  RecipientStreamsPageSource,
} from "./pagination.js";
export {
  SDK_VERSION,
  Telemetry,
  createTelemetry,
  disableTelemetry,
  enableTelemetry,
  flushTelemetry,
  sdkTelemetry,
  telemetryEnabled,
} from "./telemetry.js";
export type {
  LatencyBucket,
  TelemetryCallInput,
  TelemetryEvent,
  TelemetryOptions,
  TelemetryTransport,
} from "./telemetry.js";
export { subscribeEvents } from "./subscription.js";
export type { StreamFeedEvent, SubscribeEventsOptions } from "./subscription.js";
export {
  FreighterWalletAdapter,
  StandardWalletAdapter,
  WalletCapabilityError,
  WalletRegistry,
  signerFromWalletRegistry,
} from "./wallet-standard.js";
export type {
  FreighterApi,
  SelectedWallet,
  StandardStellarWallet,
  WalletAccount,
  WalletCapabilities,
  WalletConnectOptions,
  WalletDescriptor,
  WalletFeature,
  WalletSelection,
  WalletSignAndSubmitResult,
  WalletStandardAdapter,
  WalletStandardRegistrySource,
  WalletTransactionOptions,
} from "./wallet-standard.js";

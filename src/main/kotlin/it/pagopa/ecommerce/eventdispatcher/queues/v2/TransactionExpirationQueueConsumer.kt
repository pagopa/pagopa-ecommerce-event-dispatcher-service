package it.pagopa.ecommerce.eventdispatcher.queues.v2

import com.azure.core.util.BinaryData
import com.azure.spring.messaging.checkpoint.Checkpointer
import com.azure.storage.queue.QueueAsyncClient
import io.vavr.control.Either
import it.pagopa.ecommerce.commons.documents.v2.*
import it.pagopa.ecommerce.commons.domain.v2.TransactionId
import it.pagopa.ecommerce.commons.mdcutilities.LogTracingUtils
import it.pagopa.ecommerce.commons.queues.QueueEvent
import it.pagopa.ecommerce.commons.queues.StrictJsonSerializerProvider
import it.pagopa.ecommerce.commons.queues.TracingUtils
import it.pagopa.ecommerce.commons.utils.v2.TransactionUtils
import it.pagopa.ecommerce.eventdispatcher.repositories.TransactionsEventStoreRepository
import it.pagopa.ecommerce.eventdispatcher.repositories.TransactionsViewRepository
import it.pagopa.ecommerce.eventdispatcher.services.v2.NpgService
import it.pagopa.ecommerce.eventdispatcher.utils.DeadLetterTracedQueueAsyncClient
import it.pagopa.ecommerce.eventdispatcher.utils.TransactionTracing
import java.time.Duration
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Value
import org.springframework.messaging.MessageHeaders
import org.springframework.stereotype.Service
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

/**
 * Event consumer for events related to transaction activation. This consumer's responsibilities are
 * to handle expiration of transactions and subsequent refund for transaction stuck in a
 * pending/transient state.
 */
@Service("TransactionExpirationQueueConsumerV2")
class TransactionExpirationQueueConsumer(
  @Autowired private val transactionsEventStoreRepository: TransactionsEventStoreRepository<Any>,
  @Autowired
  private val transactionsExpiredEventStoreRepository:
    TransactionsEventStoreRepository<TransactionExpiredData>,
  @Autowired
  private val transactionsRefundedEventStoreRepository:
    TransactionsEventStoreRepository<BaseTransactionRefundedData>,
  @Autowired private val transactionsViewRepository: TransactionsViewRepository,
  @Autowired private val transactionUtils: TransactionUtils,
  @Autowired
  private val refundRequestedAsyncClient: it.pagopa.ecommerce.commons.client.QueueAsyncClient,
  @Autowired private val deadLetterTracedQueueAsyncClient: DeadLetterTracedQueueAsyncClient,
  @Autowired private val expirationQueueAsyncClient: QueueAsyncClient,
  @Value("\${sendPaymentResult.timeoutSeconds}") private val sendPaymentResultTimeoutSeconds: Int,
  @Value("\${sendPaymentResult.expirationOffset}")
  private val sendPaymentResultTimeoutOffsetSeconds: Int,
  @Value("\${azurestorage.queues.transientQueues.ttlSeconds}")
  private val transientQueueTTLSeconds: Int,
  @Autowired private val tracingUtils: TracingUtils,
  @Autowired private val strictSerializerProviderV2: StrictJsonSerializerProvider,
  @Autowired private val npgService: NpgService,
  @Autowired private val transactionTracing: TransactionTracing
) {

  val logger: Logger = LoggerFactory.getLogger(TransactionExpirationQueueConsumer::class.java)

  fun messageReceiver(
    queueEvent: Either<QueueEvent<TransactionActivatedEvent>, QueueEvent<TransactionExpiredEvent>>,
    checkPointer: Checkpointer,
    headers: MessageHeaders
  ): Mono<Unit> {
    val event = queueEvent.fold({ it }, { it })
    val transactionId = queueEvent.fold({ it.event.transactionId }, { it.event.transactionId })
    val events =
      Flux.defer {
          transactionsEventStoreRepository
            .findByTransactionIdOrderByCreationDateAsc(transactionId)
            .map { it as TransactionEvent<Any> }
        }
        .doOnComplete {
          LogTracingUtils.loggerTracingUtils()
            .success()
            .dependency(LogTracingUtils.MONGO_DEPENDENCY)
            .logInfo(logger, "Successfully retrieved events for transaction expiration")
        }
        .cache()
    val baseTransaction = reduceEvents(events)
    val refundPipeline =
      baseTransaction
        .filter {
          val isTransient = transactionUtils.isTransientStatus(it.status)
          isTransient
        }
        .switchIfEmpty(
          Mono.fromRunnable {
            LogTracingUtils.loggerTracingUtils()
              .success()
              .details(mapOf("reason" to "Transaction status is not transient"))
              .logInfo(logger, "No further processing needed")
          })
        .filterWhen {
          val sendPaymentResultTimeLeft =
            timeLeftForSendPaymentResult(it, sendPaymentResultTimeoutSeconds, events)
          sendPaymentResultTimeLeft
            .flatMap { timeLeft ->
              val binaryData =
                BinaryData.fromObject(event, strictSerializerProviderV2.createInstance())
              val sendPaymentResultOffset =
                Duration.ofSeconds(sendPaymentResultTimeoutOffsetSeconds.toLong())
              val expired = timeLeft < sendPaymentResultOffset
              if (expired) {
                deadLetterTracedQueueAsyncClient
                  .sendAndTraceDeadLetterQueueEvent(
                    binaryData,
                    DeadLetterTracedQueueAsyncClient.ErrorContext(
                      transactionId = TransactionId(transactionId),
                      transactionEventCode = event.event.eventCode,
                      errorCategory =
                        DeadLetterTracedQueueAsyncClient.ErrorCategory
                          .SEND_PAYMENT_RESULT_RECEIVING_TIMEOUT),
                  )
                  .thenReturn(true)
              } else {
                expirationQueueAsyncClient
                  .sendMessageWithResponse(
                    binaryData,
                    timeLeft,
                    Duration.ofSeconds(transientQueueTTLSeconds.toLong()),
                  )
                  .doOnNext {
                    LogTracingUtils.loggerTracingUtils()
                      .details(
                        mapOf(
                          "binary_data" to binaryData.toString(),
                          "time_next_visible" to timeLeft.toString(),
                          "time_left" to timeLeft.toString(),
                          "queue_name" to expirationQueueAsyncClient.queueName,
                          "send_reason" to "waiting for sendPaymentResult outcome"))
                      .success()
                      .logInfo(logger, "Event successfully sent to queue")
                  }
                  .thenReturn(false)
              }
            }
            .switchIfEmpty(Mono.just(true))
        }
        .flatMap { tx ->
          val isTransactionExpired = isTransactionExpired(tx)
          if (!isTransactionExpired) {
            updateTransactionToExpired(
                tx, transactionsExpiredEventStoreRepository, transactionsViewRepository)
              .doOnNext {
                transactionTracing.addSpanAttributesExpiredFlowFromTransaction(it, events)
              }
          } else {
            Mono.just(tx)
          }
        }
        .filterWhen {
          val refundableCheckRequired = isRefundableCheckRequired(it)
          val refundableCheck = isTransactionRefundable(it)
          val refundReason = refundableCheck.second
          val refundable = refundableCheck.first
          val refundableWithoutCheck = refundable && !refundableCheckRequired
          LogTracingUtils.loggerTracingUtils()
            .success()
            .details(
              mapOf(
                "status" to it.status.toString(),
                "refundable" to refundable.toString(),
                "without_check" to refundableWithoutCheck.toString(),
                "refundable_reason" to refundReason))
            .logInfo(logger, "Transaction refund check completed")
          if (refundable && refundableCheckRequired) {
            val binaryData =
              BinaryData.fromObject(event, strictSerializerProviderV2.createInstance())
            deadLetterTracedQueueAsyncClient
              .sendAndTraceDeadLetterQueueEvent(
                binaryData,
                DeadLetterTracedQueueAsyncClient.ErrorContext(
                  transactionId = TransactionId(event.event.transactionId),
                  transactionEventCode = event.event.eventCode,
                  errorCategory =
                    DeadLetterTracedQueueAsyncClient.ErrorCategory.REFUND_MANUAL_CHECK_REQUIRED),
              )
              .map { false }
          } else {
            Mono.just(refundableWithoutCheck)
          }
        }
        .flatMap { tx ->
          val tracingInfo = queueEvent.fold({ it.tracingInfo }, { it.tracingInfo })
          val delayForRefund =
            computeRefundProcessingRequestDelay(
              tx = tx,
              events = events,
              timeToWaitFromAuthRequestMinutes = npgService.refundDelayFromAuthRequestMinutes)
          delayForRefund.flatMap { timeout ->
            val binaryData =
              BinaryData.fromObject(event, strictSerializerProviderV2.createInstance())
            if (timeout.isZero) {
              requestRefundTransaction(
                tx, // transaction
                transactionsRefundedEventStoreRepository,
                transactionsViewRepository,
                npgService,
                tracingInfo,
                refundRequestedAsyncClient,
                Duration.ofSeconds(transientQueueTTLSeconds.toLong()))
            } else {
              expirationQueueAsyncClient
                .sendMessageWithResponse(
                  binaryData,
                  timeout + Duration.ofSeconds(npgService.eventProcessingDelaySeconds),
                  Duration.ofSeconds(transientQueueTTLSeconds.toLong()),
                )
                .doOnNext {
                  LogTracingUtils.loggerTracingUtils()
                    .success()
                    .details(
                      mapOf(
                        "delay_seconds" to timeout.seconds.toString(),
                        "visibility_timeout" to
                          (timeout + Duration.ofSeconds(npgService.eventProcessingDelaySeconds))
                            .toString(),
                        "time_to_live" to transientQueueTTLSeconds.toString(),
                        "send_reason" to "refund processing postponed",
                        "queue_name" to expirationQueueAsyncClient.queueName))
                    .logInfo(logger, "Event successfully sent to queue")
                }
                .doOnError {
                  LogTracingUtils.loggerTracingUtils()
                    .failure()
                    .details(
                      mapOf(
                        "delay_seconds" to timeout.seconds.toString(),
                        "visibility_timeout" to
                          (timeout + Duration.ofSeconds(npgService.eventProcessingDelaySeconds))
                            .toString(),
                        "time_to_live" to transientQueueTTLSeconds.toString(),
                        "send_reason" to "refund processing postponed",
                        "queue_name" to expirationQueueAsyncClient.queueName))
                    .logErrorWithStackTrace(logger, it, "Error sending event to queue")
                }
                .thenReturn(false)
            }
          }
        }

    return runTracedPipelineWithDeadLetterQueue(
        checkPointer,
        refundPipeline,
        QueueEvent(event.event, event.tracingInfo),
        deadLetterTracedQueueAsyncClient,
        tracingUtils,
        this::class.simpleName!!,
        strictSerializerProviderV2)
      .contextWrite { context ->
        LogTracingUtils.enrichContextForEvent(
          mapOf(
            LogTracingUtils.AttributeKeys.CTX_TRANSACTION_ID to event.event.transactionId,
            LogTracingUtils.AttributeKeys.CTX_EVENT_CODE to event.event.eventCode,
            LogTracingUtils.AttributeKeys.CTX_EVENT_ID to event.event.id,
            LogTracingUtils.AttributeKeys.EVENT_ACTION to "EXPIRATION_QUEUE"),
          context)
      }
  }
}

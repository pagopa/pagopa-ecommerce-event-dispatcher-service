package it.pagopa.ecommerce.eventdispatcher.queues

import com.azure.core.util.BinaryData
import com.azure.core.util.serializer.TypeReference
import com.azure.spring.messaging.AzureHeaders
import com.azure.spring.messaging.checkpoint.Checkpointer
import it.pagopa.ecommerce.commons.documents.v2.TransactionAuthorizationRequestedEvent as TransactionAuthorizationRequestedEventV2
import it.pagopa.ecommerce.commons.mdcutilities.LogTracingUtils
import it.pagopa.ecommerce.commons.queues.QueueEvent
import it.pagopa.ecommerce.commons.queues.StrictJsonSerializerProvider
import it.pagopa.ecommerce.eventdispatcher.exceptions.InvalidEventException
import it.pagopa.ecommerce.eventdispatcher.utils.DeadLetterTracedQueueAsyncClient
import it.pagopa.ecommerce.eventdispatcher.warmup.annotations.WarmupFunction
import it.pagopa.ecommerce.payment.requests.warmup.utils.DummyCheckpointer
import it.pagopa.ecommerce.payment.requests.warmup.utils.WarmupRequests.getTransactionAuthorizationRequestedEvent
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.integration.annotation.ServiceActivator
import org.springframework.messaging.handler.annotation.Header
import org.springframework.messaging.handler.annotation.Payload
import org.springframework.stereotype.Service
import reactor.core.publisher.Mono

/**
 * Event consumer for transactions for which retrieve authorization outcome status. This consumer
 * will handle TransactionAuthorizationRequestedEvent V2 events and inquiry gateway in order to
 * retrieve authorization outcome
 */
@Service("TransactionAuthorizationRequestedQueueConsumer")
class TransactionAuthorizationRequestedQueueConsumer(
  @Autowired
  private val queueConsumerV2:
    it.pagopa.ecommerce.eventdispatcher.queues.v2.TransactionAuthorizationRequestedQueueConsumer,
  @Autowired private val deadLetterTracedQueueAsyncClient: DeadLetterTracedQueueAsyncClient,
  @Autowired private val strictSerializerProviderV2: StrictJsonSerializerProvider
) {

  var logger: Logger =
    LoggerFactory.getLogger(TransactionAuthorizationRequestedQueueConsumer::class.java)

  fun parseEvent(payload: ByteArray): Mono<QueueEvent<TransactionAuthorizationRequestedEventV2>> {
    val data = BinaryData.fromBytes(payload)
    val jsonSerializerV2 = strictSerializerProviderV2.createInstance()

    return data
      .toObjectAsync(
        object : TypeReference<QueueEvent<TransactionAuthorizationRequestedEventV2>>() {},
        jsonSerializerV2)
      .onErrorMap {
        logger.debug(ERROR_PARSING_EVENT_ERROR, it)
        InvalidEventException(data.toBytes(), it)
      }
  }

  @ServiceActivator(
    inputChannel = "transactionsauthorizationrequestedchannel", outputChannel = "nullChannel")
  fun messageReceiver(
    @Payload payload: ByteArray,
    @Header(AzureHeaders.CHECKPOINTER) checkPointer: Checkpointer
  ): Mono<Unit> {
    val eventWithTracingInfo = parseEvent(payload)

    return eventWithTracingInfo
      .flatMap { e ->
        when (e.event) {
          is TransactionAuthorizationRequestedEventV2 -> {
            if (logger.isDebugEnabled) {
              LogTracingUtils.loggerTracingUtils()
                .logDebug(
                  logger,
                  "Event ${e.event} with tracing info ${e.tracingInfo} dispatched to V2 handler")
            }
            queueConsumerV2.messageReceiver(e, checkPointer)
          }
          else -> {
            LogTracingUtils.loggerTracingUtils()
              .failure()
              .details(
                mapOf(
                  "event" to e.event.toString(),
                  "tracing_info" to e.tracingInfo.toString(),
                ))
              .logError(logger, null, "Event cannot be dispatched to any known handler")
            Mono.error(InvalidEventException(payload, null))
          }
        }
      }
      .onErrorResume(InvalidEventException::class.java) {
        LogTracingUtils.loggerTracingUtils().failure().logError(logger, it, "Invalid input event")
        writeEventToDeadLetterQueue(
          checkPointer,
          payload,
          it,
          deadLetterTracedQueueAsyncClient,
          DeadLetterTracedQueueAsyncClient.PARSING_EVENT_ERROR_CONTEXT)
      }
  }

  @WarmupFunction
  fun warmupService() {
    messageReceiver(getTransactionAuthorizationRequestedEvent(), DummyCheckpointer).block()
  }
}

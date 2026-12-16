package it.pagopa.ecommerce.eventdispatcher.config

import io.netty.channel.ChannelOption
import io.netty.handler.timeout.ReadTimeoutHandler
import java.util.concurrent.TimeUnit
import org.springframework.http.client.reactive.ReactorClientHttpConnector
import reactor.netty.http.client.HttpClient

internal object WebClientTransport {
  fun connector(readTimeout: Long, connectionTimeout: Int): ReactorClientHttpConnector =
    ReactorClientHttpConnector(
      HttpClient.create()
        .resolver { it.ndots(1) }
        .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, connectionTimeout)
        .doOnConnected { connection ->
          connection.addHandlerLast(ReadTimeoutHandler(readTimeout, TimeUnit.MILLISECONDS))
        })
}

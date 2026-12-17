package it.pagopa.ecommerce.eventdispatcher.config

import io.netty.handler.timeout.ReadTimeoutException
import java.time.Duration
import java.util.concurrent.TimeUnit
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.SocketPolicy
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import reactor.test.StepVerifier

class SecretConfigurationsTest {
  @ParameterizedTest
  @ValueSource(booleans = [false, true])
  fun `PDV sends its API key and times out when there is no response`(walletSession: Boolean) {
    MockWebServer().use { server ->
      server.start()
      server.enqueue(MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE))
      val configuration = SecretConfigurations()
      val basePath = "http://${server.hostName}:${server.port}/tokenizer/v1"
      val apiKey = if (walletSession) "wallet-session-test-key" else "ecommerce-test-key"
      val pdvApi =
        if (walletSession) {
          configuration.walletSessionPersonalDataVaultApiClient(apiKey, basePath, 500, 3000)
        } else {
          configuration.eCommercePersonalDataVaultApiClient(apiKey, basePath, 500, 3000)
        }

      StepVerifier.create(pdvApi.findPiiUsingGET("test-token"))
        .expectErrorSatisfies {
          assertThat(it).hasRootCauseInstanceOf(ReadTimeoutException::class.java)
        }
        .verify(Duration.ofSeconds(5))

      val request = requireNotNull(server.takeRequest(1, TimeUnit.SECONDS))
      assertThat(request.path).isEqualTo("/tokenizer/v1/tokens/test-token/pii")
      assertThat(request.getHeader("x-api-key")).isEqualTo(apiKey)
    }
  }
}

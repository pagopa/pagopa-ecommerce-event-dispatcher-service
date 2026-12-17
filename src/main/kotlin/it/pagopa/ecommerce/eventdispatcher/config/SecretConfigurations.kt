package it.pagopa.ecommerce.eventdispatcher.config

import it.pagopa.ecommerce.commons.client.WebClientTransport
import it.pagopa.ecommerce.commons.utils.ConfidentialDataManager
import it.pagopa.generated.pdv.v1.ApiClient
import it.pagopa.generated.pdv.v1.api.TokenApi
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class SecretConfigurations {
  @Bean("eCommercePersonalDataVaultApi")
  fun eCommercePersonalDataVaultApiClient(
    @Value("\${confidentialDataManager.personalDataVault.apiKey}") personalDataVaultApiKey: String,
    @Value("\${confidentialDataManager.personalDataVault.apiBasePath}") apiBasePath: String,
    @Value("\${confidentialDataManager.personalDataVault.readTimeout}") readTimeout: Int,
    @Value("\${confidentialDataManager.personalDataVault.connectionTimeout}") connectionTimeout: Int
  ): TokenApi =
    personalDataVaultApi(personalDataVaultApiKey, apiBasePath, readTimeout, connectionTimeout)

  @Bean("walletSessionPersonalDataVaultApi")
  fun walletSessionPersonalDataVaultApiClient(
    @Value("\${confidentialDataManager.walletSessionPersonalDataVault.apiKey}")
    personalDataVaultApiKey: String,
    @Value("\${confidentialDataManager.personalDataVault.apiBasePath}") apiBasePath: String,
    @Value("\${confidentialDataManager.personalDataVault.readTimeout}") readTimeout: Int,
    @Value("\${confidentialDataManager.personalDataVault.connectionTimeout}") connectionTimeout: Int
  ): TokenApi =
    personalDataVaultApi(personalDataVaultApiKey, apiBasePath, readTimeout, connectionTimeout)

  private fun personalDataVaultApi(
    apiKey: String,
    apiBasePath: String,
    readTimeout: Int,
    connectionTimeout: Int
  ): TokenApi {
    val webClient =
      ApiClient.buildWebClientBuilder()
        .clientConnector(WebClientTransport.connector(readTimeout, connectionTimeout))
        .build()
    val pdvApiClient = ApiClient(webClient)
    pdvApiClient.setApiKey(apiKey)
    pdvApiClient.setBasePath(apiBasePath)
    return TokenApi(pdvApiClient)
  }

  @Bean("eCommerceConfidentialDataManager")
  fun eCommerceConfidentialDataManager(
    @Qualifier("eCommercePersonalDataVaultApi") personalDataVaultApi: TokenApi
  ): ConfidentialDataManager {
    return ConfidentialDataManager(personalDataVaultApi)
  }

  @Bean("walletSessionConfidentialDataManager")
  fun walletSessionConfidentialDataManager(
    @Qualifier("walletSessionPersonalDataVaultApi") personalDataVaultApi: TokenApi
  ): ConfidentialDataManager {
    return ConfidentialDataManager(personalDataVaultApi)
  }
}

package com.snowflake.kafka.connector.internal;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.snowflake.kafka.connector.Constants.KafkaConnectorConfigParams;
import com.snowflake.kafka.connector.config.AuthenticatorType;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Integration test for OAuth authentication. Reads OAuth credentials from {@code profile.json}
 * (fields: {@code oauth_client_id}, {@code oauth_client_secret}, {@code oauth_refresh_token},
 * {@code oauth_token_endpoint}). Skipped when the profile does not contain OAuth credentials.
 */
class OAuthConnectionIT {

  private static final String OAUTH_CLIENT_ID = "oauth_client_id";
  private static final String OAUTH_CLIENT_SECRET = "oauth_client_secret";
  private static final String OAUTH_REFRESH_TOKEN = "oauth_refresh_token";
  private static final String OAUTH_TOKEN_ENDPOINT = "oauth_token_endpoint";

  private static String profileField(JsonNode profile, String field) {
    JsonNode node = profile.get(field);
    return (node != null && !node.asText().isEmpty()) ? node.asText() : null;
  }

  @Test
  void oauthConnection_shouldConnectAndQuerySnowflake() {
    JsonNode profile = TestUtils.getProfile();
    String clientId = profileField(profile, OAUTH_CLIENT_ID);
    String clientSecret = profileField(profile, OAUTH_CLIENT_SECRET);
    String tokenEndpoint = profileField(profile, OAUTH_TOKEN_ENDPOINT);
    String refreshToken = profileField(profile, OAUTH_REFRESH_TOKEN);

    assumeTrue(
        clientId != null && clientSecret != null && tokenEndpoint != null,
        "OAuth credentials not present in profile.json, skipping");

    Map<String, String> config = TestUtils.transformProfileFileToConnectorConfiguration(false);
    config.put(
        KafkaConnectorConfigParams.SNOWFLAKE_AUTHENTICATOR,
        AuthenticatorType.OAUTH.toConfigValue());
    config.put(KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_ID, clientId);
    config.put(KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_CLIENT_SECRET, clientSecret);
    config.put(KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_TOKEN_ENDPOINT, tokenEndpoint);
    if (refreshToken != null) {
      config.put(KafkaConnectorConfigParams.SNOWFLAKE_OAUTH_REFRESH_TOKEN, refreshToken);
    }
    config.remove(KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY);
    config.remove(KafkaConnectorConfigParams.SNOWFLAKE_PRIVATE_KEY_PASSPHRASE);

    SnowflakeConnectionService conn =
        SnowflakeConnectionServiceFactory.builder().setProperties(config).build();
    // databaseExists throws if it does not exist; no exception means success
    conn.databaseExists(config.get(KafkaConnectorConfigParams.SNOWFLAKE_DATABASE_NAME));
    conn.close();
  }
}

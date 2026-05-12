package com.snowflake.kafka.connector.internal.oauth;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.snowflake.kafka.connector.internal.SnowflakeKafkaConnectorException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OAuthAccessTokenFetcherTest {

  private HttpClient httpClient;
  private HttpResponse<String> httpResponse;
  private OAuthURL url;

  @SuppressWarnings("unchecked")
  @BeforeEach
  void setUp() throws Exception {
    httpClient = mock(HttpClient.class);
    httpResponse = mock(HttpResponse.class);
    when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(httpResponse);
    url = OAuthURL.from("https://oauth.example.com:443/oauth/token-request");
  }

  @Test
  void fetchAccessToken_refreshTokenGrant_returnsToken() {
    when(httpResponse.statusCode()).thenReturn(200);
    when(httpResponse.body()).thenReturn("{\"access_token\": \"my-access-token\"}");

    String token =
        OAuthAccessTokenFetcher.fetchAccessToken(
            url, "client_id", "client_secret", "my_refresh_token", httpClient);

    assertThat(token).isEqualTo("my-access-token");
  }

  @Test
  void fetchAccessToken_clientCredentialsGrant_returnsToken() {
    when(httpResponse.statusCode()).thenReturn(200);
    when(httpResponse.body()).thenReturn("{\"access_token\": \"cc-token\"}");

    String token =
        OAuthAccessTokenFetcher.fetchAccessToken(
            url, "client_id", "client_secret", null, httpClient);

    assertThat(token).isEqualTo("cc-token");
  }

  @Test
  void fetchAccessToken_emptyRefreshToken_usesClientCredentials() {
    when(httpResponse.statusCode()).thenReturn(200);
    when(httpResponse.body()).thenReturn("{\"access_token\": \"cc-token\"}");

    String token =
        OAuthAccessTokenFetcher.fetchAccessToken(url, "client_id", "client_secret", "", httpClient);

    assertThat(token).isEqualTo("cc-token");
  }

  @Test
  void fetchAccessToken_nonSuccessStatus_throwsError1004() {
    when(httpResponse.statusCode()).thenReturn(401);
    when(httpResponse.body()).thenReturn("Unauthorized");

    assertThatExceptionOfType(SnowflakeKafkaConnectorException.class)
        .isThrownBy(
            () ->
                OAuthAccessTokenFetcher.fetchAccessToken(
                    url, "client_id", "client_secret", "token", httpClient))
        .matches(exception -> exception.getCode().equals("1004"));
  }

  @Test
  void fetchAccessToken_missingAccessTokenInResponse_throwsError1004() {
    when(httpResponse.statusCode()).thenReturn(200);
    when(httpResponse.body()).thenReturn("{\"token_type\": \"bearer\"}");

    assertThatExceptionOfType(SnowflakeKafkaConnectorException.class)
        .isThrownBy(
            () ->
                OAuthAccessTokenFetcher.fetchAccessToken(
                    url, "client_id", "client_secret", "token", httpClient))
        .matches(exception -> exception.getCode().equals("1004"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void fetchAccessToken_httpClientThrows_throwsError1004() throws Exception {
    when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenThrow(new java.io.IOException("connection refused"));

    assertThatExceptionOfType(SnowflakeKafkaConnectorException.class)
        .isThrownBy(
            () ->
                OAuthAccessTokenFetcher.fetchAccessToken(
                    url, "client_id", "client_secret", "token", httpClient))
        .matches(exception -> exception.getCode().equals("1004"));
  }

  @Test
  @SuppressWarnings("unchecked")
  void fetchAccessToken_retriesOnFailureThenSucceeds() throws Exception {
    HttpResponse<String> failResponse = mock(HttpResponse.class);
    when(failResponse.statusCode()).thenReturn(503);
    when(failResponse.body()).thenReturn("Service Unavailable");

    HttpResponse<String> successResponse = mock(HttpResponse.class);
    when(successResponse.statusCode()).thenReturn(200);
    when(successResponse.body()).thenReturn("{\"access_token\": \"retry-token\"}");

    when(httpClient.send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class)))
        .thenReturn(failResponse)
        .thenReturn(successResponse);

    String token =
        OAuthAccessTokenFetcher.fetchAccessToken(
            url, "client_id", "client_secret", "token", httpClient);

    assertThat(token).isEqualTo("retry-token");
    verify(httpClient, times(2)).send(any(HttpRequest.class), any(HttpResponse.BodyHandler.class));
  }
}

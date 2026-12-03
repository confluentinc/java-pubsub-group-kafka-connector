/*
 * Copyright 2026 Google Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.pubsub.kafka.common;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link ConnectorCredentialsProvider}. */
@RunWith(JUnit4.class)
public class ConnectorCredentialsProviderTest {

  private static final String MALFORMED_KEY = "{\"private_key\": \"secret-fragment";

  /** Tests that the error for a malformed key names the setting and does not quote the key. */
  @Test
  public void testMalformedKeyErrorDoesNotQuoteKey() {
    IOException e =
        assertThrows(
            IOException.class,
            () -> ConnectorCredentialsProvider.fromJson(MALFORMED_KEY).getCredentials());
    assertEquals(
        "Could not read a valid Google Cloud key from gcp.credentials.json.", e.getMessage());
    assertNull(e.getCause());
  }

  /** Tests the same for a service account key. */
  @Test
  public void testMalformedServiceAccountKeyErrorDoesNotQuoteKey() {
    IOException e =
        assertThrows(
            IOException.class,
            () ->
                ConnectorCredentialsProvider.getServiceAccountFromJson(MALFORMED_KEY)
                    .getCredentials());
    assertEquals(
        "Could not read a valid Google Cloud key from gcp.sa.credentials.json.", e.getMessage());
    assertNull(e.getCause());
  }
}

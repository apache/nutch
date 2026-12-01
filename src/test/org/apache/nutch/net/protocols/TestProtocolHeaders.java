/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nutch.net.protocols;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.hadoop.conf.Configuration;
import org.apache.nutch.metadata.Metadata;
import org.junit.jupiter.api.Test;

public class TestProtocolHeaders {

  @Test
  public void testDefaultPrefix() {
    assertEquals("http.header.", new ProtocolHeaders(null).getPrefix());
    assertEquals("http.header.",
        new ProtocolHeaders(new Configuration(false)).getPrefix());
  }

  @Test
  public void testCustomAndEmptyPrefix() {
    Configuration conf = new Configuration(false);
    conf.set(ProtocolHeaders.PREFIX_PROPERTY, "remote.");
    assertEquals("remote.content-type",
        new ProtocolHeaders(conf).key("Content-Type"));

    conf.set(ProtocolHeaders.PREFIX_PROPERTY, "");
    assertEquals("content-type", new ProtocolHeaders(conf).key("Content-Type"));
  }

  @Test
  public void testKeyIsLowerCased() {
    ProtocolHeaders headers = new ProtocolHeaders(null);
    assertEquals("http.header.content-type", headers.key("content-type"));
    assertEquals("http.header.content-type", headers.key("Content-Type"));
    assertEquals("http.header.content-type", headers.key("CONTENT-TYPE"));
    assertEquals("http.header.etag", headers.key("ETag"));
    assertEquals("http.header.x-custom", headers.key("X-CUSTOM"));
    assertEquals("http.header._ip_", headers.key("_ip_"));
  }

  @Test
  public void testNoErrorTolerantMatching() {
    ProtocolHeaders headers = new ProtocolHeaders(null);
    assertEquals("http.header.loction", headers.key("Loction"));
    assertNotEquals(headers.key("Location"), headers.key("Loction"));
    assertNotEquals(headers.key("Content-Length"),
        headers.key("X-Content-Length"));
    assertEquals("http.header.x-content-length",
        headers.key("X-Content-Length"));
    assertNotEquals(headers.key("Location"), headers.key("X-Location"));
  }

  @Test
  public void testNullName() {
    assertThrows(NullPointerException.class,
        () -> new ProtocolHeaders(null).key(null));
  }

  @Test
  public void testRoundTripKeepsInternalKeysSeparate() {
    ProtocolHeaders headers = new ProtocolHeaders(null);
    Metadata md = new Metadata();
    md.set("_fst_", "33");

    headers.set(md, "_fst_", "1");
    headers.add(md, "Set-Cookie", "a=1");
    headers.add(md, "Set-Cookie", "b=2");
    headers.set(md, "content-type", "text/html");

    assertEquals("33", md.get("_fst_"));
    assertEquals("1", headers.get(md, "_fst_"));
    assertEquals("text/html", headers.get(md, "Content-Type"));
    assertArrayEquals(new String[] { "a=1", "b=2" },
        md.getValues(headers.key("Set-Cookie")));

    headers.remove(md, "Content-Type");
    assertNull(headers.get(md, "Content-Type"));
  }

  @Test
  public void testNamesReturnsOnlyHeaderNames() {
    ProtocolHeaders headers = new ProtocolHeaders(null);
    Metadata md = new Metadata();
    md.set("_ip_", "127.0.0.1");
    headers.set(md, "Server", "test");

    assertArrayEquals(new String[] { "server" }, headers.names(md));
  }
}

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
package org.apache.nutch.util;

import java.nio.charset.StandardCharsets;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.nutch.metadata.Metadata;
import org.apache.nutch.net.protocols.ProtocolHeaders;
import org.apache.nutch.net.protocols.Response;
import org.apache.nutch.protocol.Content;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class TestEncodingDetector {
  private static Configuration conf = NutchConfiguration.create();

  private static byte[] contentInOctets = "çñôöøДЛжҶ"
      .getBytes(StandardCharsets.UTF_8);

  @Test
  public void testGuessing() {
    // first disable auto detection
    conf.setInt(EncodingDetector.MIN_CONFIDENCE_KEY, -1);

    Metadata metadata = new Metadata();
    EncodingDetector detector;
    Content content;
    String encoding;

    content = new Content("http://www.example.com", "http://www.example.com/",
        contentInOctets, "text/plain", metadata, conf);
    detector = new EncodingDetector(conf);
    detector.autoDetectClues(content, true);
    encoding = detector.guessEncoding(content, "windows-1252");
    // no information is available, so it should return default encoding
    assertEquals("windows-1252", encoding.toLowerCase(Locale.ROOT));

    metadata.clear();
    new ProtocolHeaders(conf).set(metadata, Response.CONTENT_TYPE,
        "text/plain; charset=UTF-16");
    content = new Content("http://www.example.com", "http://www.example.com/",
        contentInOctets, "text/plain", metadata, conf);
    detector = new EncodingDetector(conf);
    detector.autoDetectClues(content, true);
    encoding = detector.guessEncoding(content, "windows-1252");
    assertEquals("utf-16", encoding.toLowerCase(Locale.ROOT));

    metadata.clear();
    content = new Content("http://www.example.com", "http://www.example.com/",
        contentInOctets, "text/plain", metadata, conf);
    detector = new EncodingDetector(conf);
    detector.autoDetectClues(content, true);
    detector.addClue("windows-1254", "sniffed");
    encoding = detector.guessEncoding(content, "windows-1252");
    assertEquals("windows-1254", encoding.toLowerCase(Locale.ROOT));

    // enable autodetection
    conf.setInt(EncodingDetector.MIN_CONFIDENCE_KEY, 50);
    metadata.clear();
    new ProtocolHeaders(conf).set(metadata, Response.CONTENT_TYPE,
        "text/plain; charset=UTF-16");
    content = new Content("http://www.example.com", "http://www.example.com/",
        contentInOctets, "text/plain", metadata, conf);
    detector = new EncodingDetector(conf);
    detector.autoDetectClues(content, true);
    detector.addClue("utf-32", "sniffed");
    encoding = detector.guessEncoding(content, "windows-1252");
    assertEquals("utf-8", encoding.toLowerCase(Locale.ROOT));
  }

  /**
   * With a custom header prefix, the charset is taken from the prefixed
   * (lower-cased) Content-Type header.
   */
  @Test
  public void testCustomHeaderPrefix() {
    Configuration customConf = new Configuration(conf);
    customConf.setInt(EncodingDetector.MIN_CONFIDENCE_KEY, -1);
    customConf.set(ProtocolHeaders.PREFIX_PROPERTY, "remote.");

    Metadata metadata = new Metadata();
    metadata.set("remote.content-type", "text/plain; charset=UTF-16");
    Content content = new Content("http://www.example.com",
        "http://www.example.com/", contentInOctets, "text/plain", metadata,
        customConf);
    EncodingDetector detector = new EncodingDetector(customConf);
    detector.autoDetectClues(content, true);
    assertEquals("utf-16", detector.guessEncoding(content, "windows-1252")
        .toLowerCase(Locale.ROOT));

    // the header is not found if the default prefix is configured
    Configuration defaultConf = new Configuration(customConf);
    defaultConf.unset(ProtocolHeaders.PREFIX_PROPERTY);
    detector = new EncodingDetector(defaultConf);
    detector.autoDetectClues(content, true);
    assertEquals("windows-1252", detector.guessEncoding(content, "windows-1252")
        .toLowerCase(Locale.ROOT));
  }

}

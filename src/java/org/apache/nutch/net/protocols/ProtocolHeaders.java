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

import java.util.Arrays;
import java.util.Locale;
import java.util.Objects;

import org.apache.hadoop.conf.Configuration;
import org.apache.nutch.metadata.Metadata;

/**
 * Naming policy for protocol response headers stored in content
 * {@link Metadata}.
 * <p>
 * Response headers are supplied by remote servers and therefore untrusted. They
 * share the content metadata with keys written by Nutch itself (e.g.
 * {@link Response#IP_ADDRESS} or {@link Response#FETCH_TIME}). To keep both
 * apart, every header is stored under the key <code>prefix + name</code>, where
 * the prefix is configured by {@value #PREFIX_PROPERTY} (default
 * {@value #DEFAULT_PREFIX}).
 * <p>
 * The header name is lower-cased (using {@link Locale#ROOT}), the same way as
 * StormCrawler does for its <code>protocol.md.prefix</code>. For example,
 * <code>Content-Type</code> and <code>CONTENT-TYPE</code> are both stored as
 * <code>protocol.header.content-type</code>, and a lookup using any spelling of
 * the case resolves to the same key. There is no error-tolerant matching of
 * header names: a misspelled name such as <code>Loction</code> is a different
 * header than <code>Location</code>, and <code>X-Content-Length</code> is a
 * different header than <code>Content-Length</code>. A name which is not a
 * standard header name, e.g. the internal <code>_ip_</code>, is stored under
 * the prefix as well, so a remote server cannot overwrite the internal key
 * <code>_ip_</code>.
 * <p>
 * Protocol implementations must write response headers, and components must
 * read them, only through this class.
 */
public final class ProtocolHeaders {

  /** Configuration property holding the header key prefix */
  public static final String PREFIX_PROPERTY = "protocol.header.prefix";

  /** Default header key prefix */
  public static final String DEFAULT_PREFIX = "protocol.header.";

  private final String prefix;

  /**
   * @param conf
   *          configuration to read {@value #PREFIX_PROPERTY} from, if null the
   *          {@value #DEFAULT_PREFIX} is used
   */
  public ProtocolHeaders(Configuration conf) {
    String configured = conf == null ? null : conf.get(PREFIX_PROPERTY);
    this.prefix = configured == null ? DEFAULT_PREFIX : configured;
  }

  /** @return the header key prefix */
  public String getPrefix() {
    return prefix;
  }

  /**
   * @param name
   *          header name as sent by the server
   * @return the metadata key used to store the header: the prefix followed by
   *         the lower-cased name
   * @throws NullPointerException
   *           if the name is null
   */
  public String key(String name) {
    Objects.requireNonNull(name, "name");
    return prefix + name.toLowerCase(Locale.ROOT);
  }

  /**
   * @param md
   *          content metadata
   * @param name
   *          header name
   * @return the (first) value of the header or null if not present
   */
  public String get(Metadata md, String name) {
    return md.get(key(name));
  }

  /**
   * Set a header, replacing previous values.
   *
   * @param md
   *          content metadata
   * @param name
   *          header name
   * @param value
   *          header value
   */
  public void set(Metadata md, String name, String value) {
    md.set(key(name), value);
  }

  /**
   * Add a value to a (possibly multi-valued) header.
   *
   * @param md
   *          content metadata
   * @param name
   *          header name
   * @param value
   *          header value
   */
  public void add(Metadata md, String name, String value) {
    md.add(key(name), value);
  }

  /**
   * @param md
   *          content metadata
   * @param name
   *          header name
   */
  public void remove(Metadata md, String name) {
    md.remove(key(name));
  }

  /**
   * @param md
   *          content metadata
   * @return the names of all headers stored in the metadata, without prefix.
   *         The names are lower-cased, see {@link #key(String)}. Note: if the
   *         prefix is empty, all keys are returned, including those not holding
   *         a response header (e.g., internal keys).
   */
  public String[] names(Metadata md) {
    return Arrays.stream(md.names()).filter(n -> n.startsWith(prefix))
        .map(n -> n.substring(prefix.length())).toArray(String[]::new);
  }
}

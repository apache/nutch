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
package org.apache.nutch.protocol;

import java.text.ParseException;

import org.apache.nutch.net.protocols.HttpDateFormat;
import org.apache.nutch.net.protocols.ProtocolHeaders;
import org.apache.nutch.net.protocols.Response;

/**
 * Simple aggregate to pass from protocol plugins both content and protocol
 * status.
 *
 */
public class ProtocolOutput {
  private Content content;
  private ProtocolStatus status;

  public ProtocolOutput(Content content, ProtocolStatus status) {
    this.content = content;
    this.status = status;
  }

  /**
   * @deprecated use {@link #ProtocolOutput(Content, ProtocolHeaders)} so that
   *             the configured header prefix is respected
   * @param content
   *          fetched content
   */
  @Deprecated
  public ProtocolOutput(Content content) {
    this(content, new ProtocolHeaders(null));
  }

  /**
   * Successful protocol output, the last-modified time is taken from the
   * response header <code>Last-Modified</code> if present.
   *
   * @param content
   *          fetched content
   * @param headers
   *          policy to look up response headers in the content metadata
   */
  public ProtocolOutput(Content content, ProtocolHeaders headers) {
    this.content = content;
    this.status = ProtocolStatus.STATUS_SUCCESS;
    String lastModifiedDate = headers.get(content.getMetadata(),
        Response.LAST_MODIFIED);
    if (lastModifiedDate != null) {
      try {
        long lastModified = HttpDateFormat.toLong(lastModifiedDate);
        // do not modify the shared STATUS_SUCCESS instance
        status = new ProtocolStatus(ProtocolStatus.SUCCESS);
        status.setLastModified(lastModified);
      } catch (ParseException e) {
        // last-modified still unset
      }
    }
  }

  public Content getContent() {
    return content;
  }

  public void setContent(Content content) {
    this.content = content;
  }

  public ProtocolStatus getStatus() {
    return status;
  }

  public void setStatus(ProtocolStatus status) {
    this.status = status;
  }
}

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
package org.apache.nutch.urlfilter.validator;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * JUnit test case which tests 1. that valid urls are not filtered while invalid
 * ones are filtered. 2. that Urls' scheme, authority, path and query are
 * validated.
 *
 *
 */

public class TestUrlValidator {

  /**
   * Test method for
   * {@link org.apache.nutch.urlfilter.validator.UrlValidator#filter(java.lang.String)}
   * .
   */
  @Test
  public void testFilter() {
    UrlValidator url_validator = new UrlValidator();
    assertNotNull(url_validator);

    assertNull(url_validator.filter(null),
        "Filtering on a null object should return null");
    assertNull(url_validator.filter("example.com/file[/].html"),
        "Invalid url: example.com/file[/].html");
    assertNull(url_validator.filter("http://www.example.com/space here.html"),
        "Invalid url: http://www.example.com/space here.html");
    assertNull(url_validator.filter("/main.html"),
        "Invalid url: /main.html");
    assertNull(url_validator.filter("www.example.com/main.html"),
        "Invalid url: www.example.com/main.html");
    assertNull(url_validator.filter("ftp:www.example.com/main.html"),
        "Invalid url: ftp:www.example.com/main.html");
    assertNull(
        url_validator.filter("http://999.000.456.32/nutch/trunk/README.txt"),
        "Invalid url: http://999.000.456.32/nutch/trunk/README.txt");
    assertNull(url_validator.filter(" http://www.example.com/ma|in\\toc.html"),
        "Invalid url: http://www.example.com/ma|in\\toc.html");

    assertNotNull(
        url_validator.filter("https://issues.apache.org/jira/NUTCH-1127"),
        "Valid url: https://issues.apache.org/jira/NUTCH-1127");
    assertNotNull(url_validator
                .filter("http://domain.tld/function.cgi?url=http://fonzi.com/&amp;name=Fonzi&amp;mood=happy&amp;coat=leather"),
        "Valid url: http://domain.tld/function.cgi?url=http://fonzi.com/&amp;name=Fonzi&amp;mood=happy&amp;coat=leather");
    assertNotNull(url_validator
                .filter("http://validator.w3.org/feed/check.cgi?url=http%3A%2F%2Ffeeds.feedburner.com%2Fperishablepress"),
        "Valid url: http://validator.w3.org/feed/check.cgi?url=http%3A%2F%2Ffeeds.feedburner.com%2Fperishablepress");
    assertNotNull(url_validator.filter("ftp://alfa.bravo.pi/mike/check/plan.pdf"),
        "Valid url: ftp://alfa.bravo.pi/foo/bar/plan.pdf");
    assertNotNull(url_validator.filter("http://192.0.2.1/"),
        "Valid url: http://192.0.2.1/");

  }

  /**
   * Test that URLs with an IPv6 address literal as host (RFC 2732, RFC 3986)
   * are accepted and that malformed IPv6 literals are rejected (NUTCH-2705).
   */
  @Test
  public void testFilterIPv6() {
    UrlValidator urlValidator = new UrlValidator();

    String[] validUrls = {
        "http://[2010:836B:4179::836B:4179]/",
        "http://[FEDC:BA98:7654:3210:FEDC:BA98:7654:3210]:80/index.html",
        "http://[1080:0:0:0:8:800:200C:417A]/index.html",
        "http://[3ffe:2a00:100:7031::1]",
        "http://[1080::8:800:200C:417A]/foo",
        "http://[::192.9.5.5]/ipng",
        "http://[::FFFF:129.144.52.38]:80/index.html",
        "http://[2010:836B:4179::836B:4179]",
        "http://[::1]:8080/path?q=1",
        "https://[2001:db8::1]/",
        "http://[::]/",
        "http://[2001:db8::]/",
        "http://[1:2:3:4:5:6:7::]/",
        "http://[::2:3:4:5:6:7:8]/",
        "http://[1:2:3:4:5:6:1.2.3.4]/",
        "http://[1:2:3:4:5::1.2.3.4]/"
    };
    for (String url : validUrls) {
      assertNotNull(urlValidator.filter(url), "Valid url: " + url);
    }

    String[] invalidUrls = {
        // missing brackets
        "http://2001:db8::1/",
        "http://::1/",
        // unclosed or misplaced brackets
        "http://[2001:db8::1/",
        "http://2001:db8::1]/",
        "http://[[2001:db8::1]]/",
        "http://[]/",
        // invalid hex groups
        "http://[2001:db8::g1]/",
        "http://[2001:db8::12345]/",
        "http://[2001:-db8::1]/",
        // too many or too few groups
        "http://[1:2:3:4:5:6:7:8:9]/",
        "http://[1:2:3:4:5:6:7::8]/",
        "http://[1:2:3:4:5:6:7]/",
        "http://[1:2:3:4:5:6:7:1.2.3.4]/",
        "http://[1:2:3:4:5:6::1.2.3.4]/",
        // more than one "::" or misplaced colons
        "http://[2001::db8::1]/",
        "http://[2001:db8:::1]/",
        "http://[:2001:db8::1]/",
        "http://[2001:db8::1:]/",
        "http://[1:2:3:4:5:6:7:8:]/",
        // invalid embedded IPv4 address
        "http://[::ffff:256.1.2.3]/",
        "http://[::ffff:1.2.3]/",
        "http://[::1.2.3.4:1]/",
        "http://[1.2.3.4]/",
        "http://[1:2:3:4:5:1.2.3.4::]/",
        // invalid port
        "http://[::1]:/",
        "http://[::1]:123456/",
        "http://[::1]:port/",
        "http://[::1]x/",
        // zone IDs (RFC 6874) and IPvFuture are not supported
        "http://[fe80::1%25eth0]/",
        "http://[v1.fe80::a+en1]/"
    };
    for (String url : invalidUrls) {
      assertNull(urlValidator.filter(url), "Invalid url: " + url);
    }
  }

  /**
   * A host name must consist of at least two dot-separated labels, so
   * <code>localhost</code> is rejected. A host name with many labels is
   * accepted; this also checks that the dots are counted correctly, because the
   * count determines the size of the array holding the labels.
   */
  @Test
  public void testHostnameLabels() {
    UrlValidator urlValidator = new UrlValidator();

    assertNull(urlValidator.filter("http://localhost/index.html"),
        "Invalid url: host name with a single label");
    assertNotNull(
        urlValidator.filter("http://a.b.c.d.e.f.example.org/index.html"),
        "Valid url: host name with many labels");
  }
}

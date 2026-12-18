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

import java.lang.invoke.MethodHandles;
import java.net.IDN;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.net.UnknownHostException;
import java.util.Locale;
import java.util.regex.Pattern;

import com.ibm.icu.text.IDNA;
import com.ibm.icu.util.ICUException;

import org.apache.nutch.crawl.URLPartitioner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import crawlercommons.domains.EffectiveTldFinder;

/** Utility class for URL analysis */
public class URLUtil {

  private static final Logger LOG = LoggerFactory
      .getLogger(MethodHandles.lookup().lookupClass());

  private static final IDNA idna = IDNA.getUTS46Instance(
      IDNA.NONTRANSITIONAL_TO_ASCII | IDNA.NONTRANSITIONAL_TO_UNICODE);

  /**
   * Resolve relative URLs as modern web browsers do, a replacement for
   * {@link URL#URL(URL, String)}.
   *
   * The method fix an error of the {@link URL} class when resolving relative
   * links which consist only of the query part (e.g., <code>?query=foo</code>).
   *
   * @param base
   *          base URL
   * @param target
   *          target URL string (can be relative)
   * @return resolved absolute URL.
   * @throws MalformedURLException
   *           if the input target URL string is malformed
   */
  public static URL resolveURL(URL base, String target)
      throws MalformedURLException {
    target = target.trim();

    /*
     * Handle the case that there is a target that is a pure query, for example
     *
     * http://careers3.accenture.com/Careers/ASPX/Search.aspx?co=0&sk=0
     *
     * It has URLs in the page of the form href="?co=0&sk=0&pg=1", and by
     * default URL constructs the base+target combo as
     * http://careers3.accenture.com/Careers/ASPX/?co=0&sk=0&pg=1, incorrectly
     * dropping the Search.aspx target.
     *
     * Browsers handle these just fine.
     */
    if (target.startsWith("?")) {
      return fixPureQueryTargets(base, target);
    }

    return new URL(base, target);
  }

  /** Handle the case in RFC3986 section 5.4.1 example 7, and similar. */
  static URL fixPureQueryTargets(URL base, String target)
      throws MalformedURLException {
    if (!target.startsWith("?"))
      return new URL(base, target);

    String basePath = base.getPath();
    String baseRightMost = "";
    int baseRightMostIdx = basePath.lastIndexOf("/");
    if (baseRightMostIdx != -1) {
      baseRightMost = basePath.substring(baseRightMostIdx + 1);
    }

    if (target.startsWith("?")) {
      target = "./" + baseRightMost + target;
    }

    return new URL(base, target);
  }

  private static Pattern IP_PATTERN = Pattern
      .compile("(\\d{1,3}\\.){3}(\\d{1,3})");

  /**
   * Get the domain name of the URL. The domain name of a URL is the substring
   * of the URL's hostname, w/o subdomain names. As an example <br>
   * <code>
   *  getDomainName(new URL("https://lucene.apache.org/"))
   *  </code><br>
   * will return <br>
   * <code>apache.org</code>
   *
   * Special cases:
   * <ul>
   * <li>if the hostname does not end in a valid domain suffix, the entire
   * hostname is returned.</li>
   * <li>for URLs without a hostname, an empty string is returned.</li>
   * </ul>
   *
   * Valid domain suffixes are taken from the
   * <a href= "https://publicsuffix.org/list/public_suffix_list.dat"
   * >https://publicsuffix.org/list/public_suffix_list.dat</a> and are compared
   * using <a href=
   * "https://crawler-commons.github.io/crawler-commons/1.6/crawlercommons/domains/EffectiveTldFinder.html">
   * crawler-commons' EffectiveTldFinder</a>. Only ICANN domain suffixes are
   * used. Because EffectiveTldFinder loads the public suffix list as file
   * "effective_tld_names.dat" from the Java classpath, it's possible to use the
   * a specific version of the public suffix list (e.g., the most recent one) by
   * placing the public suffix list with the name "effective_tld_names.dat" in
   * Nutch's <code>conf/</code> folder.
   *
   * The returned domain names are always normalized to lowercase.
   *
   * See {@link EffectiveTldFinder#getAssignedDomain(String, boolean, boolean)}
   *
   * @param url
   *          input {@link URL} to extract the domain from
   * @return the domain name string
   */
  public static String getDomainName(URL url) {
    String host = url.getHost();

    // strip trailing dot in host names
    if (host.length() > 0 && host.charAt(host.length() - 1) == '.') {
      host = host.substring(0, host.length() - 1);
    }
    return EffectiveTldFinder.getAssignedDomain(host, false, true);
  }

  /**
   * Returns the domain name of the URL. The domain name of a URL is the
   * substring of the URL's hostname, w/o subdomain names. As an example <br>
   * <code>
   *  getDomainName("https://lucene.apache.org/")
   *  </code><br>
   * will return <br>
   * <code>apache.org</code>
   *
   * See {@link #getDomainName(URL)} for more information.
   *
   * @param url
   *          input URL string to extract the domain from
   * @return the domain name
   * @throws MalformedURLException
   *           if the input URL is malformed
   */
  public static String getDomainName(String url) throws MalformedURLException {
    return getDomainName(new URL(url));
  }

  /**
   * Returns the top-level domain name of the URL. The top-level domain name of
   * a URL is the substring of the URL's hostname, w/o subdomain names. As an
   * example <br>
   * <code>
   *  getTopLevelDomainName(new URL("https://www.example.co.uk/"))
   *  </code><br>
   * will return <br>
   * <code>uk</code>
   *
   * In case of internationalized top-level domains, the ASCII representation is
   * returned.
   *
   * @param url
   *          input {@link URL} to extract the top-level domain name from
   * @return the top-level domain name or null if there is none
   */
  public static String getTopLevelDomainName(URL url) {
    String suffix = getDomainSuffix(url);
    if (suffix == null) {
      return null;
    }
    int idx = suffix.lastIndexOf(".");
    if (idx != -1) {
      return suffix.substring(idx + 1);
    } else {
      return suffix;
    }
  }

  /**
   * Returns the top-level domain name of the URL. The top-level domain name of
   * a URL is the substring of the URL's hostname, w/o subdomain names. As an
   * example <br>
   * <code>
   *  getTopLevelDomainName("https://www.example.co.uk/")
   *  </code><br>
   * will return <br>
   * <code>uk</code>
   *
   * In case of internationalized top-level domains, the ASCII representation is
   * returned.
   *
   * @param url
   *          input URL string to extract the top-level domain name from
   * @return the top-level domain name or null if there is none
   * @throws MalformedURLException
   *           if the input URL is malformed
   */
  public static String getTopLevelDomainName(String url)
      throws MalformedURLException {
    return getTopLevelDomainName(new URL(url));
  }

  /**
   * Returns whether the given URLs have the same domain name. As an example,
   * <br>
   * <code>isSameDomain(new URL("http://lucene.apache.org")
   * , new URL("http://people.apache.org/"))</code>
   * <br>will return true.
   *
   * @param url1
   *          first {@link URL} to compare domain name
   * @param url2
   *          second {@link URL} to compare domain name
   *
   * @return true if the domain names are equal
   */
  public static boolean isSameDomainName(URL url1, URL url2) {
    return getDomainName(url1).equalsIgnoreCase(getDomainName(url2));
  }

  /**
   * Returns whether the given URLs have the same domain name. As an example,
   * <br>
   * <code>isSameDomain("http://lucene.apache.org"
   * ,"http://people.apache.org/")</code>
   * <br>will return true.
   *
   * @param url1
   *          first URL string to compare domain name
   * @param url2
   *          second URL string to compare domain name
   * @return true if the domain names are equal
   * @throws MalformedURLException
   *           if any of the input URLs are malformed
   */
  public static boolean isSameDomainName(String url1, String url2)
      throws MalformedURLException {
    return isSameDomainName(new URL(url1), new URL(url2));
  }

  /**
   * Returns the public suffix corresponding to the last public part of the
   * hostname.
   *
   * In case of internationalized domain suffixes, the ASCII representation is
   * returned. For the URL <code>https://www.taiuru.māori.nz/</code> the suffix
   * <code>xn--mori-qsa.nz</code> is returned.
   *
   * @param url
   *          a {@link URL} to extract the domain suffix from
   * @return the domain suffix or null if there is none
   */
  public static String getDomainSuffix(URL url) {
    String host = url.getHost();

    // strip trailing dot in host names
    if (host.length() > 0 && host.charAt(host.length() - 1) == '.') {
      host = host.substring(0, host.length() - 1);
    }

    EffectiveTldFinder.EffectiveTLD suffix = EffectiveTldFinder.getEffectiveTLD(host, true);
    if (suffix != null) {
      return suffix.getSuffix();
    }

    return null;
  }

  /**
   * Returns the domain suffix corresponding to the last public part of the
   * hostname.
   *
   * In case of internationalized domain suffixes, the ASCII representation is
   * returned. For the URL <code>https://www.taiuru.māori.nz/</code> the suffix
   * <code>xn--mori-qsa.nz</code> is returned.
   *
   * @param url
   *          a {@link URL} to extract the domain suffix from
   * @return the domain suffix or null if there is none
   * @throws MalformedURLException
   *           if the input URL string is malformed
   */
  public static String getDomainSuffix(String url)
      throws MalformedURLException {
    return getDomainSuffix(new URL(url));
  }

  /**
   * Partitions of the hostname of the url by "."
   * @param url a {@link URL} to extract host segments from
   * @return a string array of host segments
   */
  public static String[] getHostSegments(URL url) {
    String host = url.getHost();
    // return whole hostname, if it is an ipv4
    // TODO : handle ipv6
    if (IP_PATTERN.matcher(host).matches())
      return new String[] { host };
    return host.split("\\.");
  }

  /**
   * Partitions of the hostname of the url by "."
   * @param url a url string to extract host segments from
   * @return a string array of host segments
   * @throws MalformedURLException if the input url string is malformed
   */
  public static String[] getHostSegments(String url)
      throws MalformedURLException {
    return getHostSegments(new URL(url));
  }

  /**
   * Given two urls, a src and a destination of a redirect, it returns the
   * representative url.
   * <p>
   * This method implements an extended version of the algorithm used by the
   * Yahoo! Slurp crawler described here:<br>
   * <a href="http://help.yahoo.com/l/nz/yahooxtra/search/webcrawler/slurp-11.html"> How
   * does the Yahoo! webcrawler handle redirects?</a> <br>
   * <br>
   * <ul>
   * <li>Choose target url if either url is malformed.</li>
   * <li>If different domains the keep the destination whether or not the
   * redirect is temp or perm</li>
   * <li>a.com -&gt; b.com*</li>
   * <li>If the redirect is permanent and the source is root, keep the source.</li>
   * <li>*a.com -&gt; a.com?y=1 || *a.com -&gt; a.com/xyz/index.html</li>
   * <li>If the redirect is permanent and the source is not root and the
   * destination is root, keep the destination</li>
   * <li>a.com/xyz/index.html -&gt; a.com*</li>
   * <li>If the redirect is permanent and neither the source nor the destination
   * is root, then keep the destination</li>
   * <li>a.com/xyz/index.html -&gt; a.com/abc/page.html*</li>
   * <li>If the redirect is temporary and source is root and destination is not
   * root, then keep the source</li>
   * <li>*a.com -&gt; a.com/xyz/index.html</li>
   * <li>If the redirect is temporary and source is not root and destination is
   * root, then keep the destination</li>
   * <li>a.com/xyz/index.html -&gt; a.com*</li>
   * <li>If the redirect is temporary and neither the source or the destination
   * is root, then keep the shortest url. First check for the shortest host, and
   * if both are equal then check by path. Path is first by length then by the
   * number of / path separators.</li>
   * <li>a.com/xyz/index.html -&gt; a.com/abc/page.html*</li>
   * <li>*www.a.com/xyz/index.html -&gt; www.news.a.com/xyz/index.html</li>
   * <li>If the redirect is temporary and both the source and the destination
   * are root, then keep the shortest sub-domain</li>
   * <li>*www.a.com -&gt; www.news.a.com</li>
   * </ul>
   * <br>
   * While not in this logic there is a further piece of representative url
   * logic that occurs during indexing and after scoring. During creation of the
   * basic fields before indexing, if a url has a representative url stored we
   * check both the url and its representative url (which should never be the
   * same) against their linkrank scores and the highest scoring one is kept as
   * the url and the lower scoring one is held as the orig url inside of the
   * index.
   *
   * @param src
   *          The source url.
   * @param dst
   *          The destination url.
   * @param temp
   *          Is the redirect a temporary redirect.
   *
   * @return String The representative url.
   */
  public static String chooseRepr(String src, String dst, boolean temp) {

    // validate both are well formed urls
    URL srcUrl;
    URL dstUrl;
    try {
      srcUrl = new URL(src);
      dstUrl = new URL(dst);
    } catch (MalformedURLException e) {
      return dst;
    }

    // get the source and destination domain, host, and page
    String srcDomain = URLUtil.getDomainName(srcUrl);
    String dstDomain = URLUtil.getDomainName(dstUrl);
    String srcHost = srcUrl.getHost();
    String dstHost = dstUrl.getHost();
    String srcFile = srcUrl.getFile();
    String dstFile = dstUrl.getFile();

    // are the source and destination the root path url.com/ or url.com
    boolean srcRoot = (srcFile.equals("/") || srcFile.length() == 0);
    boolean destRoot = (dstFile.equals("/") || dstFile.length() == 0);

    // 1) different domain them keep dest, temp or perm
    // a.com -> b.com*
    //
    // 2) permanent and root, keep src
    // *a.com -> a.com?y=1 || *a.com -> a.com/xyz/index.html
    //
    // 3) permanent and not root and dest root, keep dest
    // a.com/xyz/index.html -> a.com*
    //
    // 4) permanent and neither root keep dest
    // a.com/xyz/index.html -> a.com/abc/page.html*
    //
    // 5) temp and root and dest not root keep src
    // *a.com -> a.com/xyz/index.html
    //
    // 7) temp and not root and dest root keep dest
    // a.com/xyz/index.html -> a.com*
    //
    // 8) temp and neither root, keep shortest, if hosts equal by path else by
    // hosts. paths are first by length then by number of / separators
    // a.com/xyz/index.html -> a.com/abc/page.html*
    // *www.a.com/xyz/index.html -> www.news.a.com/xyz/index.html
    //
    // 9) temp and both root keep shortest sub domain
    // *www.a.com -> www.news.a.com

    // if we are dealing with a redirect from one domain to another keep the
    // destination
    if (!srcDomain.equals(dstDomain)) {
      return dst;
    }

    // if it is a permanent redirect
    if (!temp) {

      // if source is root return source, otherwise destination
      if (srcRoot) {
        return src;
      } else {
        return dst;
      }
    } else { // temporary redirect

      // source root and destination not root
      if (srcRoot && !destRoot) {
        return src;
      } else if (!srcRoot && destRoot) { // destination root and source not
        return dst;
      } else if (!srcRoot && !destRoot && (srcHost.equals(dstHost))) {

        // source and destination hosts are the same, check paths, host length
        int numSrcPaths = srcFile.split("/").length;
        int numDstPaths = dstFile.split("/").length;
        if (numSrcPaths != numDstPaths) {
          return (numDstPaths < numSrcPaths ? dst : src);
        } else {
          int srcPathLength = srcFile.length();
          int dstPathLength = dstFile.length();
          return (dstPathLength < srcPathLength ? dst : src);
        }
      } else {

        // different host names and both root take the shortest
        int numSrcSubs = srcHost.split("\\.").length;
        int numDstSubs = dstHost.split("\\.").length;
        return (numDstSubs < numSrcSubs ? dst : src);
      }
    }
  }

  /**
   * Returns the lowercased hostname for the URL or null if the URL is not well-formed.
   *
   * @param url
   *          The URL to check.
   * @return String the hostname for the URL.
   */
  public static String getHost(String url) {
    try {
      return getHost(new URL(url));
    } catch (MalformedURLException e) {
      return null;
    }
  }

  /**
   * Returns the lowercased hostname for the URL.
   *
   * @param url
   *          The URL to check.
   * @return String the hostname for the URL.
   */
  public static String getHost(URL url) {
    return url.getHost().toLowerCase(Locale.ROOT);
  }

  /**
   * Returns the URL root (host, domain, or IP) based on the specified partition mode.
   * This method centralizes the logic for extracting the appropriate URL component
   * for partitioning purposes.
   *
   * @param url
   *          The URL to extract the root from.
   * @param mode
   *          The partition mode: {@link URLPartitioner#PARTITION_MODE_HOST},
   *          {@link URLPartitioner#PARTITION_MODE_DOMAIN}, or
   *          {@link URLPartitioner#PARTITION_MODE_IP}.
   * @return The URL root based on the mode, or null if mode is unrecognized.
   * @throws UnknownHostException
   *           if mode is byIP and the host cannot be resolved.
   */
  public static String getUrlRootByMode(URL url, String mode)
      throws UnknownHostException {
    if (mode.equals(URLPartitioner.PARTITION_MODE_HOST)) {
      return url.getHost();
    } else if (mode.equals(URLPartitioner.PARTITION_MODE_DOMAIN)) {
      return URLUtil.getDomainName(url);
    } else if (mode.equals(URLPartitioner.PARTITION_MODE_IP)) {
      InetAddress address = InetAddress.getByName(url.getHost());
      return address.getHostAddress();
    }
    return null;
  }

  /**
   * Returns the page for the url. The page consists of the protocol, host, and
   * path, but does not include the query string. The host is lowercased but the
   * path is not.
   *
   * @param url
   *          The url to check.
   * @return String The page for the url.
   */
  public static String getPage(String url) {
    try {
      // get the full url, and replace the query string with and empty string
      url = url.toLowerCase(Locale.ROOT);
      String queryStr = new URL(url).getQuery();
      return (queryStr != null) ? url.replace("?" + queryStr, "") : url;
    } catch (MalformedURLException e) {
      return null;
    }
  }

  public static String getProtocol(String url) {
    try {
      return getProtocol(new URL(url));
    } catch (Exception e) {
      return null;
    }
  }

  public static String getProtocol(URL url) {
    return url.getProtocol();
  }

  public static boolean isAscii(String str) {
    char[] chars = str.toCharArray();
    for (char c : chars) {
      if (c > 127) {
        return false;
      }
    }
    return true;
  }

  /**
   * Convert URL with IDN host/domain name into the ASCII representation.
   *
   * @param url
   *          URL string to convert
   * @return URL string with ASCII host/domain name or null if conversion fails.
   */
  public static String toASCII(String url) {
    try {
      URL u = new URL(url);
      String host = u.getHost();
      String hostLowerCase = host.toLowerCase(Locale.ROOT);
      if (host == null || host.isEmpty()
          || (isAscii(host) && host.equals(hostLowerCase))) {
        // - no host name => no punycoded domain name
        // - also do not add additional slashes for file: URLs (NUTCH-1880)
        // - do nothing if host is already ASCII-only
        // - not already in lowercase => conversion also lowercases host name
        return url;
      }
      URI p = new URI(u.getProtocol(), u.getUserInfo(),
          convertIDNA2008(hostLowerCase, true), u.getPort(), u.getPath(),
          u.getQuery(), u.getRef());

      return p.toString();
    } catch (Exception e) {
      return null;
    }
  }

  /**
   * Convert URL with IDN host/domain name to the Unicode representation.
   *
   * @param url
   *          URL string to convert
   * @return URL string with Unicode host/domain name or null if conversion
   *         fails.
   */
  public static String toUNICODE(String url) {
    try {
      URL u = new URL(url);
      String host = u.getHost();
      String hostLowerCase = host.toLowerCase(Locale.ROOT);
      if (host == null || host.isEmpty()
          || (!hostLowerCase.contains("xn--") && host.equals(hostLowerCase))) {
        // - no host name => no punycoded domain name
        // - also do not add additional slashes for file: URLs (NUTCH-1880)
        // - contains 'xn--' => needs conversion
        // - not already in lowercase => conversion also lowercases host name
        return url;
      }
      StringBuilder sb = new StringBuilder();
      sb.append(u.getProtocol());
      sb.append("://");
      if (u.getUserInfo() != null) {
        sb.append(u.getUserInfo());
        sb.append('@');
      }
      sb.append(convertIDNA2008(hostLowerCase, false));
      if (u.getPort() != -1) {
        sb.append(':');
        sb.append(u.getPort());
      }
      sb.append(u.getFile()); // includes query
      if (u.getRef() != null) {
        sb.append('#');
        sb.append(u.getRef());
      }

      return sb.toString();
    } catch (Exception e) {
      return null;
    }
  }

  /**
   * Convert IDN host to ASCII or Unicode using Java's built-in {@link IDN}
   * class.
   *
   * The conversion supports only IDNA2003, it does not support IDNA2008.
   * However, unless the parameter <code>strictIDNA2003</code> is true, the
   * methods {@link IDN#toASCII(String, int)} resp.
   * {@link IDN#toUnicode(String, int)} are called passing the flag
   * {@link IDN#ALLOW_UNASSIGNED} to avoid that the conversion fails on
   * characters not in the repertoire of Unicode 3.2.
   *
   * @param host
   *          host name to be converted (lowercase expected)
   * @param toAscii
   *          if true convert to ASCII, otherwise to Unicode
   * @param strictIDNA2003
   *          if true, do
   * @return converted host name
   * @throws MalformedURLException
   *           if the conversion fails
   */
  public static String convertIDNA2003(String host, boolean toAscii,
      boolean strictIDNA2003) throws MalformedURLException {
    try {
      if (toAscii) {
        return IDN.toASCII(host, strictIDNA2003 ? 0 : IDN.ALLOW_UNASSIGNED);
      } else {
        return IDN.toUnicode(host, strictIDNA2003 ? 0 : IDN.ALLOW_UNASSIGNED);
      }
    } catch (IllegalArgumentException | IndexOutOfBoundsException e) {
      // IllegalArgumentException: thrown if the input string contains
      // non-convertible Unicode codepoints
      // IndexOutOfBoundsException: thrown (undocumented) if one "label"
      // (non-ASCII dot-separated segment) is longer than 256 characters,
      // cf. https://bugs.openjdk.java.net/browse/JDK-6806873
      throw (MalformedURLException) new MalformedURLException(
          "Invalid IDN " + host + ": " + e.getMessage()).initCause(e);
    }
  }

  /**
   * Convert IDN host to ASCII or Unicode using ICU's {@link IDNA} class.
   *
   * The conversion supports IDNA2008 names.
   *
   * @param host
   *          host name to be converted (lowercase expected)
   * @param toAscii
   *          if true convert to ASCII, otherwise to Unicode
   * @return converted host name
   * @throws MalformedURLException
   *           if the conversion fails
   */
  public static String convertIDNA2008(String host, boolean toAscii)
      throws MalformedURLException {
    final IDNA.Info idnaInfo = new IDNA.Info();
    final StringBuilder hostConverted = new StringBuilder();
    try {
      if (toAscii) {
        idna.nameToASCII(host, hostConverted, idnaInfo);
      } else {
        idna.nameToUnicode(host, hostConverted, idnaInfo);
      }
    } catch (ICUException | IllegalStateException  e) {
      // ICU's UTS46 + Punycode conversion throws these unchecked exceptions:
      // ICUException (incl. ICUInputTooLongException from Punycode.encode on an
      // over-long label), IllegalStateException (Punycode).
      // Convert to MalformedURLException so callers (e.g. BasicURLNormalizer)
      // reject the URL instead of crashing the task.
      throw (MalformedURLException) new MalformedURLException(
          "Invalid IDN host " + host + ": " + e.getMessage()).initCause(e);
    }

    if (idnaInfo.hasErrors()) {
      StringBuilder msg = new StringBuilder();
      for (IDNA.Error error : idnaInfo.getErrors()) {
        if (msg.length() == 0) {
          msg.append("Invalid IDNA2008 host").append(host).append(": ");
        } else {
          msg.append(", ");
        }
        msg.append(error.name());
      }
      String errorMsg = msg.toString();
      LOG.debug("Failed to convert IDN host {}: {}", host, errorMsg);
      throw new MalformedURLException(errorMsg);
    }
    return hostConverted.toString();
  }

  /**
   * Test whether a URL is the home page or root page of a host. This is the
   * case if the URL path is <code>/</code> and query, port, fragment, userinfo
   * are empty resp. not given. In other words the URL is:
   * <code>protocol://hostName/</code>
   *
   * @param url
   *          the URL to test
   * @param hostName
   *          the host name to test the URL on
   * @return true if the URL is the home or root page of the host
   */
  public static boolean isHomePageOf(URL url, String hostName) {
    return url.getPath().equals("/") //
        && url.getHost().equals(hostName) //
        && url.getQuery() == null //
        && url.getPort() == -1 //
        && url.getRef() == null //
        && url.getUserInfo() == null;
  }

  /**
   * For testing
   * @param args print with no args to get help
   */
  public static void main(String[] args) {

    if (args.length != 1) {
      System.err.println("Usage : URLUtil <url>");
      System.err.println("\nExtract and print pay-level domain names for the input URL");
      return;
    }

    String url = args[0];
    try {
      System.out.println(URLUtil.getDomainName(new URL(url)));
    } catch (MalformedURLException ex) {
      ex.printStackTrace();
    }
  }
}

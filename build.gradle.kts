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

// Gradle build for Apache Nutch, alongside the Ant build (build.xml).
// Run "./gradlew tasks" for the available tasks.

plugins {
    id("nutch.root")
}

// Core dependencies, the counterpart of ivy/ivy.xml. isTransitive = false is
// Ivy's conf="*->master".
//
// "api" is for libraries whose types appear in public or protected signatures of
// Nutch core, "implementation" for all others. Plugins can use both, see
// nutch.plugin.gradle.kts.
dependencies {
    implementation(libs.log4j.api) { isTransitive = false }
    implementation(libs.log4j.core) { isTransitive = false }
    implementation(libs.log4j.slf4j2.impl) { isTransitive = false }
    api(libs.slf4j.api) { isTransitive = false }

    implementation(libs.commons.lang3)
    implementation(libs.commons.text)
    implementation(libs.commons.collections4) { isTransitive = false }
    implementation(libs.httpclient) { isTransitive = false }
    // commons-httpclient is still required
    implementation(libs.commons.httpclient)
    implementation(libs.commons.codec)

    implementation(libs.commons.io)
    implementation(libs.commons.compress)
    api(libs.commons.jexl3)
    api(libs.t.digest)

    // Exception to "newest version wins": strictly Hadoop 3.5.0's 1.9.0, although
    // webarchive-commons asks for 1.11.0. Newer versions deprecate HelpFormatter
    // and Option.Builder.build(), and 1.9.0 has no Option.Builder.get().
    implementation(libs.commons.cli)

    val withoutLogging: ExternalModuleDependency.() -> Unit = {
        exclude(group = "ch.qos.reload4j")
        exclude(group = "org.slf4j")
    }
    api(libs.hadoop.common, withoutLogging)
    api(libs.hadoop.mapreduce.client.core, withoutLogging)
    implementation(libs.hadoop.hdfs, withoutLogging)
    implementation(libs.hadoop.mapreduce.client.jobclient, withoutLogging)

    implementation(libs.tika.core)
    api(libs.xerces)
    implementation(libs.icu4j)
    implementation(libs.guava)
    api(libs.crawler.commons)
    api(libs.gson)
    api(libs.warc.hadoop) {
        exclude(module = "hadoop-client")
    }

    api(libs.jackson.databind)
    implementation(libs.jackson.annotations)
    implementation(libs.jackson.dataformat.cbor)

    // WARC support
    api(libs.webarchive.commons) {
        exclude(module = "hadoop-core")
        exclude(group = "com.google.guava")
        exclude(group = "junit")
        // Incompatible license, see https://www.apache.org/legal/resolved.html#category-x
        exclude(group = "org.json")
        // Without these two, "bin/nutch commoncrawldump -warc" cannot write WARC
        // files. Remove the exclusions and rebuild to enable it.
        exclude(group = "it.unimi.dsi", module = "dsiutils") // LGPL 2.1
        exclude(group = "org.gnu.inet", module = "libidn") // LGPL 2.1
    }

    implementation(libs.jspecify)

    // Needed for the Elasticsearch JEST client
    implementation(libs.httpcore.nio)
    implementation(libs.httpcore)

    implementation(libs.asciitable)

    // Shared with the plugin tests.
    testFixturesApi(libs.hamcrest)
    testFixturesApi(libs.junit.jupiter.api)
    testFixturesApi(libs.junit.jupiter.params)
    testFixturesApi(libs.testcontainers)
    testFixturesApi(libs.testcontainers.junit.jupiter)
    testFixturesRuntimeOnly(libs.junit.jupiter.engine)
    testFixturesRuntimeOnly(libs.junit.platform.launcher)

    testImplementation(libs.mockito.core)
    testImplementation(libs.mockito.junit.jupiter)
    testImplementation(libs.wiremock)
    testImplementation(libs.mockftpserver)
    testImplementation(libs.mockserver.netty)
    testImplementation(libs.mockserver.client)
    testImplementation(libs.littleproxy)
}

// Tests compile and run against the versions that are shipped, even where a test
// library asks for a newer one (Testcontainers: jackson-annotations 2.20).
java.consistentResolution { useRuntimeClasspathVersions() }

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

// Settings shared by Nutch core and the plugins: compilation, tests, code checks
// and reports.

import de.thetaphi.forbiddenapis.gradle.CheckForbiddenApis
import org.gradle.api.tasks.testing.logging.TestExceptionFormat

plugins {
    `java-library`
    jacoco
    `project-report`
    id("de.thetaphi.forbiddenapis")
    id("com.github.spotbugs")
    id("com.github.jk1.dependency-license-report")
}

group = "org.apache.nutch"

// Everything is built below the root build/ directory, as Ant does.
if (project != rootProject) {
    layout.buildDirectory = rootProject.layout.buildDirectory.dir(project.name)
}

// The plugins are deployed to the root build/ directory, so its clean goes first.
tasks.configureEach {
    if (name != "clean") mustRunAfter(tasks.clean, rootProject.tasks.named("clean"))
}

java {
    val javaVersion = JavaVersion.toVersion(providers.gradleProperty("javac.version").get())
    sourceCompatibility = javaVersion
    targetCompatibility = javaVersion
}

tasks.withType<JavaCompile>().configureEach {
    options.encoding = "UTF-8"
    options.isDeprecation = true
}

jacoco {
    toolVersion = providers.gradleProperty("jacoco.version").get()
}

// --- tests: unit tests are Test*.class ----------------------------------------

tasks.test {
    include("**/Test*.class")
    providers.gradleProperty("test.exclude").orNull?.let { exclude("**/$it.class") }
    systemProperty("junit.platform.execution.failfast.enabled", providers.gradleProperty("test.failfast").get())
}

val configDirs = if (project == rootProject) listOf("conf", "src/test") else listOf("src/test", "conf")

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    setForkEvery(1)
    maxHeapSize = "1000m"
    workingDir = rootDir
    failOnNoDiscoveredTests = false
    // As in Ant. Elasticsearch 7.10.2 asserts Lucene 8.7.0 against Nutch's upgraded
    // Lucene 8.11.2 when assertions are enabled.
    enableAssertions = false
    systemProperty(
        "javax.xml.parsers.DocumentBuilderFactory",
        "com.sun.org.apache.xerces.internal.jaxp.DocumentBuilderFactoryImpl",
    )
    testLogging {
        events("failed")
        exceptionFormat = TestExceptionFormat.FULL
    }

    // As in Ant, conf/nutch-site.xml comes first for core and src/test/nutch-site.xml
    // for the plugins, where it has to precede the empty one in the Nutch JAR. Nutch
    // finds its plugins by looking up "plugins" on the classpath, so build/ has to
    // be on it too. It is added when the task runs: as an input, it would tie the
    // task to the outputs of every other task.
    val head = files(sourceSets.test.get().output, rootProject.files(configDirs))
    val tail = sourceSets.test.get().runtimeClasspath
    val pluginsRoot = files(rootProject.layout.buildDirectory)
    classpath = head + tail
    doFirst { classpath = head + pluginsRoot + tail }
    dependsOn(rootProject.subprojects.filter { it.path.startsWith(":plugin:") }.map { "${it.path}:deployPlugin" })
    inputs.files(rootProject.layout.buildDirectory.dir("plugins"))
        .withPropertyName("deployedPlugins").withPathSensitivity(PathSensitivity.RELATIVE)
}

// --- Forbidden APIs, part of "check" ------------------------------------------

// Set on the tasks, not the forbiddenApis extension (forbidden-apis issue #269).
tasks.withType<CheckForbiddenApis>().configureEach {
    bundledSignatures = setOf("jdk-unsafe", "jdk-deprecated", "jdk-non-portable")
    signaturesFiles = rootProject.files("src/testresources/forbidden-apis-signatures.txt")
}

// --- SpotBugs: reports findings without failing the build, as Ant does ---------

spotbugs {
    toolVersion = providers.gradleProperty("spotbugs.version").get()
    ignoreFailures = true
    runOnCheck = false
    maxHeapSize = "1536m"
}

tasks.withType<com.github.spotbugs.snom.SpotBugsTask>().configureEach {
    reports.create("html") { setStylesheet("fancy-hist.xsl") }
}

// --- license report: build/[<plugin>/]reports/dependency-license --------------

licenseReport {
    // One report per project; the default also walks all subprojects, which
    // Gradle 9 does not allow with parallel execution.
    projects = arrayOf(project)
    configurations = arrayOf("runtimeClasspath")
    outputDir = layout.buildDirectory.dir("reports/dependency-license").get().asFile.absolutePath
}

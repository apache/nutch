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

// Convention for a Nutch plugin, the counterpart of src/plugin/build-plugin.xml.
// api/implementation dependencies are deployed to build/plugins/<plugin>. Nutch
// core and other plugins are provided at runtime, so they are compileOnly.

plugins {
    id("nutch.java-common")
}

val rootBuild = rootProject.layout.buildDirectory
val testDataDir = layout.buildDirectory.dir("test/data")

sourceSets {
    main {
        java.setSrcDirs(listOf("src/java"))
        resources.setSrcDirs(listOf("src/java"))
        resources.exclude("**/*.java")
    }
    test {
        java.setSrcDirs(listOf("src/test"))
        resources.setSrcDirs(listOf("src/test", "src/test/conf"))
        resources.exclude("**/*.java")
    }
}

configurations.testImplementation { extendsFrom(configurations.compileOnly.get()) }

// The class loader of a plugin gives it access to all libraries of Nutch core, so
// compile against those too, not only against the ones in core's API.
listOf(configurations.compileClasspath, configurations.testCompileClasspath).forEach {
    it { attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME)) } }
}

dependencies {
    compileOnly(project(":"))
    testImplementation(testFixtures(project(":")))
}

// --- jar and deploy -----------------------------------------------------------

// The name that plugin.xml refers to.
tasks.jar { archiveFileName = "${project.name}.jar" }

val deployPlugin = tasks.register<Sync>("deployPlugin") {
    group = "build"
    description = "Assembles build/plugins/${project.name}."
    into(rootBuild.dir("plugins/${project.name}"))
    from("plugin.xml", tasks.jar, configurations.runtimeClasspath)
}

tasks.clean { delete(rootBuild.dir("plugins/${project.name}")) }

// Javadoc is generated once for all sources by the root javadoc task.
tasks.javadoc { enabled = false }

// --- tests --------------------------------------------------------------------

/* Limits how many test tasks run at once when org.gradle.parallel is on. */
abstract class TestSlots : BuildService<BuildServiceParameters.None>

fun testSlots(name: String, max: Int) =
    gradle.sharedServices.registerIfAbsent(name, TestSlots::class) { maxParallelUsages = max }

val preparePluginTestData = tasks.register<Copy>("preparePluginTestData") {
    from("data", "sample")
    into(testDataDir)
}

tasks.withType<Test>().configureEach {
    dependsOn(preparePluginTestData)
    // Some tests write to it, so it has to exist even without files to copy.
    val testData = testDataDir.get().asFile
    doFirst { testData.mkdirs() }
    systemProperty("test.data", testData.path)
    systemProperty("test.input", file("data").path)
    inputs.files("data", "sample").withPropertyName("testData").withPathSensitivity(PathSensitivity.RELATIVE)
}

tasks.test {
    mustRunAfter(":test")
    usesService(testSlots("nutchPluginTests", 2))
    extensions.configure<JacocoTaskExtension> {
        setDestinationFile(rootBuild.file("coverage/jacoco-plugin-${project.name}.exec").map { it.asFile })
    }
}

val pluginType = project.name.substringBefore('-')
if (pluginType in listOf("indexer", "protocol") && !fileTree("src/test") { include("**/*IT.java") }.isEmpty) {
    tasks.register<Test>("test-$pluginType-integration") {
        group = "verification"
        description = "Runs the $pluginType plugin integration tests (requires Docker)."
        testClassesDirs = sourceSets.test.get().output.classesDirs
        include("**/*IT.class")
        maxHeapSize = "2000m"
        usesService(testSlots("nutchIntegrationTests", 1))
        systemProperty("testcontainers.reuse.enable", "true")
        extensions.configure<JacocoTaskExtension> { isEnabled = false }
        // Results depend on the containers, so never treat them as up to date.
        outputs.upToDateWhen { false }
    }
}

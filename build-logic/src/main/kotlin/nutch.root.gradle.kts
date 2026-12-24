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

// Convention for the root project: Nutch core, the runtime, the distributions,
// Javadoc, publishing and the checks of the source tree as a whole. Dependencies
// are declared in the root build.gradle.kts.

import org.gradle.external.javadoc.StandardJavadocDocletOptions

plugins {
    id("nutch.java-common")
    `java-test-fixtures`
    `distribution-base`
    `maven-publish`
    signing
    id("org.nosphere.apache.rat")
}

val nutchName = providers.gradleProperty("nutch.name").get()
val rootBuild = layout.buildDirectory
val runtimeDir = layout.projectDirectory.dir("runtime")
val distDir = layout.projectDirectory.dir("dist")
val pluginProjects = subprojects.filter { it.path.startsWith(":plugin:") }
val deployedPlugins = files(rootBuild.dir("plugins")) {
    builtBy(pluginProjects.map { "${it.path}:deployPlugin" })
}

base.archivesName = nutchName

// --- core ---------------------------------------------------------------------

// Exclusions that ivy/ivy.xml applies to every core dependency.
configurations.configureEach {
    listOf("jmxtools", "jms", "jmxri", "slf4j-log4j12", "log4j").forEach { exclude(module = it) }
    exclude(group = "com.thoughtworks.xstream")
}

// Base classes that the plugin tests share with core.
val sharedTestClasses = listOf("**/Abstract*.java", "**/*IntegrationTest.java")

sourceSets {
    main {
        java.setSrcDirs(listOf("src/java"))
        resources.setSrcDirs(listOf("src/java"))
        resources.include("**/*.html", "**/*.css", "**/*.properties")
    }
    testFixtures {
        java.setSrcDirs(listOf("src/test"))
        java.include(sharedTestClasses)
    }
    test {
        java.setSrcDirs(listOf("src/test"))
        java.exclude(sharedTestClasses)
        resources.setSrcDirs(listOf("src/test"))
        resources.include("log4j.properties", "crawl-tests.xml", "host-protocol-mapping.txt", "filter-all.txt")
    }
}

java {
    withSourcesJar()
    withJavadocJar()
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.add("-Xlint:-path")
}

val initConf = tasks.register("initConf") {
    description = "Creates missing conf/ files from their *.template files."
    val templates = fileTree("conf") { include("*.template") }
    doLast {
        templates.forEach { template ->
            val target = template.resolveSibling(template.name.removeSuffix(".template"))
            if (!target.exists()) template.copyTo(target)
        }
    }
}
val conf = files("conf") { builtBy(initConf) }

tasks.jar {
    from(conf) { include("nutch-default.xml", "nutch-site.xml") }
}

// src/java is both a source and a resource directory.
tasks.named<Jar>("sourcesJar") { duplicatesStrategy = DuplicatesStrategy.EXCLUDE }

// Gradle resolves the empty unclassified netty-transport-native-epoll JAR along
// with its -linux-* native artifacts; Ivy only retrieves the classified ones.
val runtimeLibs = configurations.runtimeClasspath.get().filter {
    !it.name.startsWith("netty-transport-native-epoll-") || "-linux-" in it.name
}

val job = tasks.register<Jar>("job") {
    group = "build"
    description = "Makes the Hadoop job file."
    archiveExtension = "job"
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE
    from(sourceSets.main.get().output)
    from(conf) { exclude("*.template", "hadoop*.*") }
    from(runtimeLibs) {
        into("lib")
        exclude("hadoop-*.jar", "slf4j*.jar", "log4j*.jar")
    }
    from(deployedPlugins) { into("classes/plugins") }
}

// --- core tests ---------------------------------------------------------------

// A fresh copy of the test resources for every run.
val prepareCoreTestData = tasks.register<Sync>("prepareCoreTestData") {
    from("src/testresources")
    into(rootBuild.dir("test/data"))
}

tasks.test {
    dependsOn(initConf, prepareCoreTestData)
    inputs.dir("src/testresources").withPathSensitivity(PathSensitivity.RELATIVE)
    systemProperty("test.build.data", "./build/test/data")
    systemProperty("test.src.dir", "./src/test")
    providers.gradleProperty("test.include.slow").orNull?.let { systemProperty("test.include.slow", it) }
    extensions.configure<JacocoTaskExtension> {
        setDestinationFile(rootBuild.file("coverage/jacoco-core.exec").map { it.asFile })
    }
}

// --- javadoc of core and plugins: build/docs/api ------------------------------

tasks.javadoc {
    setDestinationDir(rootBuild.dir("docs/api").get().asFile)
    setSource((listOf(project) + pluginProjects.filter { it.name != "protocol-foo" }).map { it.fileTree("src/java") })
    include("**/*.java")
    classpath = sourceSets.main.get().output + configurations.runtimeClasspath.get() +
        deployedPlugins.asFileTree.matching { include("**/*.jar") }
    (options as StandardJavadocDocletOptions).apply {
        val hadoopVersion = project.the<VersionCatalogsExtension>().named("libs").findVersion("hadoop").get()
        encoding = "UTF-8"
        charSet = "UTF-8"
        docEncoding = "UTF-8"
        overview = file("src/java/overview.html").path
        isAuthor = true
        isVersion = true
        isUse = true
        windowTitle = "$nutchName $version API"
        docTitle = "$nutchName $version API"
        bottom = "Copyright &copy; ${providers.gradleProperty("nutch.year").get()} The Apache Software Foundation"
        links(
            providers.gradleProperty("javadoc.link.java").get(),
            "https://hadoop.apache.org/docs/r$hadoopVersion/api/",
        )
        addBooleanOption("-allow-script-in-comments", true)
        addBooleanOption("Xdoclint:all", true)
    }
    val docs = destinationDir!!
    val pluginDtd = file("src/plugin/plugin.dtd")
    val configFiles = files("conf/nutch-default.xml", "conf/configuration.xsl")
    inputs.files(pluginDtd, configFiles)
    doLast {
        pluginDtd.copyTo(docs.resolve("org/apache/nutch/plugin/doc-files/plugin.dtd"), overwrite = true)
        configFiles.forEach { it.copyTo(docs.resolve("resources/${it.name}"), overwrite = true) }
    }
}

// --- runtime/ and the source and binary distributions in dist/ -----------------

fun CopySpec.executables(dir: String, vararg names: String) = from(dir) {
    include(*names)
    into(dir)
    filePermissions { unix("0755") }
}

val nutchRuntime = copySpec {
    from("src/bin") {
        into("bin")
        filePermissions { unix("0755") }
    }
    from(conf) {
        into("conf")
        exclude("*.template")
    }
    from(files(tasks.jar, runtimeLibs)) { into("lib") }
    from("lib/native") { into("lib/native") }
    from(deployedPlugins) { into("plugins") }
}

distributions {
    create("runtimeDeploy") {
        contents {
            from(job)
            from("src/bin") {
                into("bin")
                filePermissions { unix("0755") }
            }
        }
    }
    create("runtimeLocal") {
        contents {
            with(nutchRuntime)
            // for "bin/nutch junit"
            from(sourceSets.test.get().output) { into("test/classes") }
        }
    }
    create("src") {
        distributionBaseName = nutchName
        distributionClassifier = "src"
        contents {
            filePermissions { unix("0664") }
            dirPermissions { unix("0755") }
            from(".") {
                include("*.txt", "build.xml", "default.properties", "LICENSE-binary", "NOTICE-binary", ".rat-excludes")
                include("settings.gradle.kts", "build.gradle.kts", "gradle.properties", "gradlew.bat")
            }
            from(".") {
                include("gradlew")
                filePermissions { unix("0755") }
            }
            from("lib") { into("lib") }
            from(conf) {
                into("conf")
                exclude("**/*.template")
            }
            from(tasks.javadoc) { into("docs/api") }
            from("licenses-binary") { into("licenses-binary") }
            from("src") {
                into("src")
                exclude("bin/*", "plugin/parse-ext/command", "test/run-bashunit.sh")
            }
            executables("src/bin", "*")
            executables("src/plugin/parse-ext", "command")
            executables("src/test", "run-bashunit.sh")
            from("ivy") {
                into("ivy")
                exclude("ivy*.jar", "jacoco-*/**", "spotbugs-*/**", "apache-rat-*/**")
            }
            // ASF source releases must not contain binaries.
            from("gradle") {
                into("gradle")
                exclude("wrapper/gradle-wrapper.jar")
            }
            from("build-logic") {
                into("build-logic")
                exclude("build/**", ".gradle/**", ".kotlin/**")
            }
        }
    }
    create("bin") {
        distributionBaseName = nutchName
        distributionClassifier = "bin"
        contents {
            filePermissions { unix("0664") }
            dirPermissions { unix("0755") }
            with(nutchRuntime)
            from(".") { include("*.txt", "LICENSE-binary", "NOTICE-binary") }
            from(tasks.javadoc) { into("docs/api") }
            from("licenses-binary") { into("licenses-binary") }
            from("src/plugin") {
                into("plugins")
                include("**/README.*")
            }
        }
    }
}

listOf("Deploy", "Local").forEach { mode ->
    tasks.named<Sync>("installRuntime${mode}Dist") {
        into(runtimeDir.dir(mode.lowercase()))
        // Users crawl in runtime/, so keep what is already there, as Ant does.
        preserve { include("**") }
        doNotTrackState("Accumulates into runtime/")
    }
}
tasks.register("runtime") {
    group = "distribution"
    description = "Assembles runtime/deploy and runtime/local (default Nutch runtime target)."
    dependsOn("installRuntimeDeployDist", "installRuntimeLocalDist")
}

listOf("Src", "Bin").forEach { dist ->
    tasks.named<Sync>("install${dist}Dist") { into(distDir.dir("$nutchName-$version-${dist.lowercase()}")) }
}
tasks.withType<AbstractArchiveTask>().matching { it.name.endsWith("DistTar") || it.name.endsWith("DistZip") }
    .configureEach { destinationDirectory = distDir }
tasks.withType<Tar>().configureEach {
    compression = Compression.GZIP
    archiveExtension = "tar.gz"
}

// Keep "./gradlew build" from building Javadoc and the release tarballs.
tasks.assemble { setDependsOn(listOf(tasks.jar)) }

tasks.clean { delete(distDir, runtimeDir) }

// --- publishing ---------------------------------------------------------------

(components["java"] as AdhocComponentWithVariants).apply {
    listOf("testFixturesApiElements", "testFixturesRuntimeElements").forEach {
        withVariantsFromConfiguration(configurations[it]) { skip() }
    }
}

// Publish a POM only, as Ant does.
tasks.withType<GenerateModuleMetadata>().configureEach { enabled = false }

publishing {
    publications {
        create<MavenPublication>("nutch") {
            from(components["java"])
            // The metadata of ivy/mvn.template, which Ant still uses.
            pom {
                name = "Apache Nutch"
                description = "Nutch is an open source web-search software. It builds on Hadoop, Tika and Solr, " +
                    "adding web-specifics, such as a crawler, a link-graph database etc."
                url = "https://nutch.apache.org/"
                licenses {
                    license {
                        name = "The Apache Software License, Version 2.0"
                        url = "http://www.apache.org/licenses/LICENSE-2.0.txt"
                        distribution = "repo"
                    }
                }
                scm {
                    connection = "scm:git:https://github.com/apache/nutch.git"
                    developerConnection = "scm:git:https://github.com/apache/nutch.git"
                    url = "https://github.com/apache/nutch.git"
                }
                // The team rather than people, so that there is no list to keep up to date.
                developers {
                    developer {
                        id = "nutch"
                        name = "Apache Nutch developers"
                        email = "dev@nutch.apache.org"
                        url = "https://nutch.apache.org/"
                    }
                }
            }
        }
    }
    repositories {
        maven {
            name = "apacheReleases"
            url = uri(
                providers.gradleProperty("mavenRepositoryUrl")
                    .getOrElse("https://repository.apache.org/service/local/staging/deploy/maven2"),
            )
            val user = providers.gradleProperty("mavenUsername").orNull ?: System.getenv("MAVEN_USERNAME")
            val pass = providers.gradleProperty("mavenPassword").orNull ?: System.getenv("MAVEN_PASSWORD")
            if (user != null && pass != null) {
                credentials {
                    username = user
                    password = pass
                }
            }
        }
    }
}

signing {
    useGpgCmd()
    sign(publishing.publications["nutch"])
}
// Sign releases only, not what goes to the local Maven repository.
tasks.withType<Sign>().configureEach {
    onlyIf { gradle.taskGraph.allTasks.any { it is PublishToMavenRepository } }
}

// --- license audit, coverage and shell tests ----------------------------------

tasks.rat {
    inputDir = layout.projectDirectory.dir("src")
    failOnError = true
    exclude(file(".rat-excludes").readLines().filter { it.isNotBlank() && !it.startsWith("#") })
}

tasks.register<JacocoReport>("jacoco-report") {
    group = "verification"
    description = "Generates build/coverage/jacoco.xml from build/coverage/*.exec."
    executionData.from(fileTree(rootBuild.dir("coverage")) { include("*.exec") })
    // Reports on whatever has already been built and tested; runs neither.
    (listOf(project) + pluginProjects).forEach {
        sourceDirectories.from(it.file("src/java"))
        classDirectories.from(it.layout.buildDirectory.dir("classes/java/main"))
        mustRunAfter(it.tasks.withType<JavaCompile>(), it.tasks.withType<Test>())
    }
    reports {
        xml.required = true
        xml.outputLocation = rootBuild.file("coverage/jacoco.xml")
        html.required = false
    }
}

tasks.register<Exec>("test-bash") {
    group = "verification"
    description = "Runs the shell tests in src/test/bin with bashunit."
    commandLine("bash", "src/test/run-bashunit.sh")
}

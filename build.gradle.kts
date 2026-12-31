plugins {
    id("java")
    id("application")
    id("jacoco")
    id("checkstyle")
    id("net.ltgt.errorprone") version "5.2.0"
    id("me.champeau.jmh") version "0.7.4"
}

group = "dev.j3rrryy"
version = "0.1.0"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(25)
    }
}

repositories {
    mavenCentral()
}

dependencies {
    implementation("io.netty:netty-handler:4.2.20.Final")
    implementation("io.netty:netty-codec-mqtt:4.2.20.Final")
    implementation("io.netty:netty-codec-http:4.2.20.Final")
    implementation("io.netty:netty-transport-classes-epoll:4.2.20.Final")
    implementation("io.netty:netty-transport-classes-kqueue:4.2.20.Final")
    runtimeOnly("io.netty:netty-transport-native-epoll:4.2.20.Final:linux-x86_64")
    runtimeOnly("io.netty:netty-transport-native-kqueue:4.2.20.Final:osx-x86_64")
    runtimeOnly("io.netty:netty-transport-native-kqueue:4.2.20.Final:osx-aarch_64")
    implementation("tools.jackson.core:jackson-databind:3.2.4")
    implementation("tools.jackson.dataformat:jackson-dataformat-yaml:3.2.4")
    implementation("com.password4j:password4j:1.8.4")
    implementation("org.slf4j:slf4j-api:2.0.20")
    runtimeOnly("ch.qos.logback:logback-classic:1.6.6")
    implementation("info.picocli:picocli:4.7.7")
    implementation("io.micrometer:micrometer-core:1.17.2")
    implementation("io.micrometer:micrometer-registry-prometheus:1.17.2")
    compileOnly("org.projectlombok:lombok:1.18.48")
    annotationProcessor("org.projectlombok:lombok:1.18.48")
    errorprone("com.google.errorprone:error_prone_core:2.52.0")
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testImplementation("com.hivemq:hivemq-mqtt-client:1.4.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    add("jmh", "org.openjdk.jmh:jmh-core:1.37")
    add("jmh", "org.openjdk.jmh:jmh-generator-annprocess:1.37")
    add("jmh", "ch.qos.logback:logback-classic:1.6.6")
}

application {
    mainClass = "dev.j3rrryy.loommq.Main"
    applicationDefaultJvmArgs = listOf(
        "--enable-native-access=ALL-UNNAMED",
        "-XX:+UseZGC",
        "-XX:MaxRAMPercentage=75.0",
        "-XX:+ExitOnOutOfMemoryError"
    )
}

jacoco {
    toolVersion = "0.8.16"
}

checkstyle {
    toolVersion = "14.4.0"
    configFile = file("config/checkstyle/checkstyle.xml")
    isIgnoreFailures = false
    maxWarnings = 0
}

jmh {
    if (project.hasProperty("jmhInclude")) {
        includes = listOf(project.property("jmhInclude").toString())
    }
    if (project.hasProperty("jmhSmoke")) {
        warmupIterations = 1
        iterations = 1
        fork = 1
        timeOnIteration = "500ms"
    }
}

tasks.test {
    useJUnitPlatform()
    finalizedBy(tasks.jacocoTestReport)
}

tasks.jacocoTestReport {
    dependsOn(tasks.test)
    reports {
        xml.required.set(true)
    }
}

tasks.withType<JavaCompile> {
    options.encoding = "UTF-8"
    options.compilerArgs.addAll(listOf("-Xlint:all", "-Xlint:-processing"))
}

tasks.register<JavaExec>("e2eLoad") {
    group = "verification"
    description = "Run end-to-end load test against a running broker"
    dependsOn("testClasses")
    classpath = sourceSets["test"].runtimeClasspath
    mainClass.set("dev.j3rrryy.loommq.e2e.BrokerE2ELoadTest")
}

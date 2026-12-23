plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.avro)
    application
}

group = "com.stitch80"
version = "1.0.0-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

dependencies {
    implementation(libs.okhttp)
    implementation(libs.kafka.clients)
    implementation(libs.avro)
    implementation(libs.confluent.avro.serializer)
    implementation(libs.jackson.kotlin)
    implementation(libs.jackson.databind)
    implementation(libs.logback)
    implementation(libs.kotlin.logging)
    implementation(libs.typesafe.config)
    implementation(libs.coroutines.core)
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.prometheus)

    testImplementation(libs.junit.api)
    testImplementation(libs.mockk)
    testImplementation(libs.okhttp.mockwebserver)
    testRuntimeOnly(libs.junit.engine)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("com.stitch80.MainKt")

    // 10 coins x 3 intervals of closed candles. Same shape as the Binance producer;
    // the 50-day REST warmup is the only burst.
    // Override without rebuilding: JAVA_OPTS="-Xmx512m" bin/hyperliquid-kafka-producer
    applicationDefaultJvmArgs = listOf(
        "-Xmx256m",
        "-XX:MaxMetaspaceSize=192m"
    )
}

tasks.withType<Test> {
    useJUnitPlatform()
}

avro {
    setCreateSetters(false)
    setFieldVisibility("PRIVATE")
}

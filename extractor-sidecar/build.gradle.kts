plugins {
    java
    application
    id("com.gradleup.shadow") version "8.3.5"
}

group = "newpipewin"
version = "0.1.0"

// Bump this version whenever TeamNewPipe/NewPipeExtractor releases a YouTube fix.
val newpipeExtractorVersion = "v0.27.3"

java {
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(17))
    }
}

repositories {
    mavenCentral()
    maven("https://jitpack.io")
}

dependencies {
    implementation("com.github.TeamNewPipe:NewPipeExtractor:$newpipeExtractorVersion")
    implementation("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("com.google.code.gson:gson:2.11.0")
}

application {
    mainClass.set("newpipewin.Main")
}

tasks.shadowJar {
    archiveBaseName.set("sidecar")
    archiveClassifier.set("")
    archiveVersion.set("")
}

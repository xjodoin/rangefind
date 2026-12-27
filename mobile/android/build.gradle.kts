plugins {
    id("com.android.library")
    id("org.jetbrains.kotlin.android")
}

android {
    namespace = "dev.rangefind.mobile"
    compileSdk = 35

    defaultConfig {
        minSdk = 24
        consumerProguardFiles("consumer-rules.pro")
    }

    sourceSets.getByName("main").jniLibs.srcDir("../artifacts/android")
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
    kotlinOptions { jvmTarget = "17" }
}

val libraries = listOf("arm64-v8a", "x86_64", "armeabi-v7a").map {
    layout.projectDirectory.file("../artifacts/android/$it/librangefind_mobile.so").asFile
}
val verifyNativeLibraries by tasks.registering {
    doLast {
        val missing = libraries.filterNot { it.isFile && it.length() > 0 }
        check(missing.isEmpty()) {
            "Run ./mobile/build.sh android in Rangefind before packaging. Missing: $missing"
        }
    }
}
tasks.matching { it.name.startsWith("merge") && it.name.endsWith("JniLibFolders") }
    .configureEach { dependsOn(verifyNativeLibraries) }

dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    testImplementation("junit:junit:4.13.2")
    testImplementation("org.json:json:20240303")
}

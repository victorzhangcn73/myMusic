pluginManagement {
    repositories {
        // ★只用阿里云镜像：google()/mavenCentral() 在本机 dl.google.com 超时会拖死构建
        maven { url = uri("https://maven.aliyun.com/repository/google") }
        maven { url = uri("https://maven.aliyun.com/repository/central") }
        maven { url = uri("https://maven.aliyun.com/repository/gradle-plugin") }
        maven { url = uri("https://maven.aliyun.com/repository/public") }
    }
}

dependencyResolutionManagement {
    repositoriesMode.set(RepositoriesMode.FAIL_ON_PROJECT_REPOS)
    repositories {
        maven { url = uri("https://maven.aliyun.com/repository/google") }
        maven { url = uri("https://maven.aliyun.com/repository/central") }
        maven { url = uri("https://maven.aliyun.com/repository/public") }
        google()
        mavenCentral()
        maven("https://jitpack.io")
    }
}

rootProject.name = "myMusic"
include(":app")
include(":baselineprofile")
include(":lib-decoder-flac")
include(":lib-separation")
include(":lib-decoder-ape")
include(":lib-decoder-ffmpeg")
include(":lib-runtime-lx")

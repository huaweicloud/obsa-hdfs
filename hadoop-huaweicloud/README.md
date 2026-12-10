# hadoop-huaweicloud（OBSA-HDFS）

基于华为云 OBS 服务实现的 Hadoop FileSystem 抽象（`org.apache.hadoop.fs.obs.OBSFileSystem`），支持 Hadoop 2.8.x 及以上版本。

## 环境要求

- JDK 8 及以上
- Maven 3.6.3 及以上
- 可访问 Maven 中央仓库（https://repo1.maven.org/maven2）

## 编译打包

推荐直接使用 build.sh（默认生成 fat jar）：

```bash
./build.sh
```

适配其他 Hadoop 版本（2.8.x 及以上），例如 2.8.3：

```bash
./build.sh -Dhadoop.version=2.8.3 -Dhadoop.plat.version=2.8.3
```

等价的手工命令：

```bash
mvn clean package -Pdist -Dhadoop.plat.version=3.1.1 -Dhadoop.version=3.1.1 -Dmaven.test.skip=true
```

**注意：必须带 `-Pdist` 才会执行 shade 生成 fat jar。**

- **fat jar**（带 `-Pdist`）：`target/hadoop-huaweicloud-<hadoop.plat.version>-hw-<obsa.version>.jar`，约 8~9 MB，内含 OBSA 自身类、OBS Java SDK（esdk-obs-java-bundle，okhttp/okio 已在 SDK 内 relocate）以及 relocate 后的 jackson，可直接部署。
- **瘦 jar**（不带 `-Pdist`）：target 下只有仅含 OBSA 自身类的瘦 jar（约几百 KB），依赖被单独拷贝到 `target/lib`；只部署瘦 jar 会报 `NoClassDefFoundError`（`com/obs/services/...`）。

参数说明：

| 参数 | 说明 |
|---|---|
| `-Pdist` | 激活 shade 打包：将 OBS Java SDK 与 jackson 合并进 jar 并 relocate，编译部署安装使用 |
| `-Dhadoop.version` | 依赖的 Hadoop 版本，默认 3.1.1，支持 2.8.x 及以上 |
| `-Dhadoop.plat.version` | jar 命名中的 Hadoop 版本，与 `-Dhadoop.version` 保持一致即可 |

jar 包命名规范：`hadoop-huaweicloud-x.x.x-hw-y.jar`，前三位 x.x.x 为配套的 Hadoop 版本，最后一位 y 为 hadoop-obs 版本。例如 `hadoop-huaweicloud-3.1.1-hw-45.jar`：3.1.1 是配套的 Hadoop 版本，45 是 hadoop-obs 的版本。

## 部署与使用

- 预编译 fat jar：仓库 [release/](../release/) 目录，按集群 Hadoop 版本选择配套 jar。
- 使用指南：[对象存储服务OBSA-HDFS使用指南.pdf](../release/doc/对象存储服务OBSA-HDFS使用指南.pdf)（部署步骤与 core-site.xml 配置说明）。

## 版本历史

见仓库根目录 [RELEASE-NOTES.md](../RELEASE-NOTES.md)。

-----

## Build

Requirements: JDK 8+, Maven 3.6.3+, access to Maven Central.

Recommended: run build.sh (produces the fat jar by default):

```bash
./build.sh
```

For other Hadoop versions (2.8.x and later), e.g. 2.8.3:

```bash
./build.sh -Dhadoop.version=2.8.3 -Dhadoop.plat.version=2.8.3
```

Equivalent manual command:

```bash
mvn clean package -Pdist -Dhadoop.plat.version=3.1.1 -Dhadoop.version=3.1.1 -Dmaven.test.skip=true
```

**NOTE: `-Pdist` is required to produce the fat jar.** With `-Pdist`, the artifact `target/hadoop-huaweicloud-<hadoop.plat.version>-hw-<obsa.version>.jar` (~8-9 MB) contains OBSA classes, the OBS Java SDK (esdk-obs-java-bundle, with okhttp/okio already relocated inside the SDK) and the relocated jackson, ready to deploy. Without `-Pdist`, target/ contains only a thin jar (OBSA classes only, a few hundred KB) and the dependencies are copied separately to `target/lib`; deploying the thin jar alone fails with `NoClassDefFoundError` (`com/obs/services/...`).

- `-Dhadoop.version`: the dependent Hadoop version, defaults to 3.1.1, supports 2.8.x and later.
- `-Dhadoop.plat.version`: the Hadoop version in the jar name; keep it the same as `-Dhadoop.version`.

Jar naming: `hadoop-huaweicloud-x.x.x-hw-y.jar`, where x.x.x is the matching Hadoop version and y is the hadoop-obs version, e.g. `hadoop-huaweicloud-3.1.1-hw-45.jar`.

Prebuilt fat jars: [release/](../release/). Usage guide: [OBSA-HDFS User Guide (PDF)](../release/doc/对象存储服务OBSA-HDFS使用指南.pdf). Version history: [RELEASE-NOTES.md](../RELEASE-NOTES.md).
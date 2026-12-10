### 概述

此仓库包含三个项目：

- **hadoop-obs（OBSA-HDFS）**：基于华为云 OBS 服务实现的 Hadoop 文件系统抽象，位于 master 分支 [hadoop-huaweicloud](hadoop-huaweicloud/) 目录，构建与使用说明见对应 [README.md](hadoop-huaweicloud/README.md)。
- **flink-obs**：基于华为云 OBS 服务实现的 Flink 文件系统抽象，位于 flink-obs 分支 flink-obs-fs-hadoop 目录，见对应 README.md。
- **ranger-obs**：在 Ranger 系统中管理 OBS 访问权限的功能，位于 ranger-obs 分支，见对应 README.md。

### 仓库结构（master 分支）

```
obsa-hdfs/
├── hadoop-huaweicloud/    OBSA-HDFS 源码、构建脚本与说明
├── release/               预编译 fat jar 与使用指南（doc/）
├── flink-release/         flink-obs 预编译 jar
├── CHANGELOG.md           OBSA-HDFS 版本历史
└── README.md
```

### 快速开始

- **方式一：直接使用预编译 jar。** 从 [release/](release/) 目录选择与集群 Hadoop 版本配套的 `hadoop-huaweicloud-x.x.x-hw-y.jar`，部署与配置方法见 [对象存储服务OBSA-HDFS使用指南.pdf](release/doc/对象存储服务OBSA-HDFS使用指南.pdf)。
- **方式二：自行构建 fat jar。** 进入 [hadoop-huaweicloud](hadoop-huaweicloud/) 目录执行 `./build.sh`，详见 [hadoop-huaweicloud/README.md](hadoop-huaweicloud/README.md)。

-----

### Overview

This repository contains three projects:

- **hadoop-obs (OBSA-HDFS)**: a Hadoop FileSystem implementation backed by Huawei Cloud OBS, in the [hadoop-huaweicloud](hadoop-huaweicloud/) directory of the master branch. See its [README.md](hadoop-huaweicloud/README.md) for build and usage instructions.
- **flink-obs**: a Flink FileSystem implementation backed by Huawei Cloud OBS, in the flink-obs-fs-hadoop directory of the flink-obs branch. See its README.md.
- **ranger-obs**: OBS access permission management for Apache Ranger, in the ranger-obs branch. See its README.md.

### Quick start

- **Use a prebuilt jar**: pick the `hadoop-huaweicloud-x.x.x-hw-y.jar` matching your cluster's Hadoop version from [release/](release/), and follow the [OBSA-HDFS User Guide (PDF)](release/doc/对象存储服务OBSA-HDFS使用指南.pdf) for deployment and configuration.
- **Build the fat jar yourself**: run `./build.sh` in the [hadoop-huaweicloud](hadoop-huaweicloud/) directory. See [hadoop-huaweicloud/README.md](hadoop-huaweicloud/README.md).
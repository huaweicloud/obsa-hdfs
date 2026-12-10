#!/bin/bash
# Build the OBSA fat jar (OBS SDK + jackson shaded into one jar).
# Default targets Hadoop 3.1.1. For other Hadoop versions (2.8.x+), e.g.:
#   ./build.sh -Dhadoop.version=2.8.3 -Dhadoop.plat.version=2.8.3
# NOTE: -Pdist is REQUIRED to produce the fat jar. Without it, maven only
#       builds a thin jar (OBSA classes only) and copies the dependencies
#       to target/lib; deploying that thin jar alone fails with
#       NoClassDefFoundError (com/obs/services/...).
basepath=$(cd `dirname $0`; pwd)
cd $basepath/
mvn clean package -Pdist -Dmaven.test.skip=true "$@"

#!/bin/bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
set -xeo pipefail

PLUGINS_ASSEMBLY_SKIP=$1

DIST_DIR="$(pwd)/target"
BIN_TAR_FILE="$DIST_DIR/dolphinscheduler-*-bin.tar.gz"
if [ ! -f $BIN_TAR_FILE ]; then
	echo "$BIN_TAR_FILE not found!!!"
	exit 1
fi

cd $DIST_DIR && tar -zxf dolphinscheduler-*-bin.tar.gz
cd $DIST_DIR/dolphinscheduler-*-bin
BIN_DIR=$(pwd)

# move *-plugins/target/*-plugin/target/*.jar to *-plugins/
PLUGINS_PATH=(
	alert-plugins
	datasource-plugins
	storage-plugins
	task-plugins
)

# 仅安装配置文件中指定的插件
plugin_dir=""
declare -A PLUGIN_MAP
while read line; do
	if [ -z "$line" ]; then
		continue
	fi
	start_char=$(echo "$line" | cut -c 1)
	if [ "$start_char" == "-" ]; then
		plugin_dir=$(echo ${line//--/})
		if [ "$plugin_dir" != "end" ]; then
			PLUGIN_MAP[$plugin_dir]="0"
		fi
	fi
	if [ "$start_char" != "-" ] && [ "$start_char" != "#" ]; then
		last_part=${line##*-}
		PLUGIN_MAP[$plugin_dir]+=$'|'"$last_part"
	fi
done <${BIN_DIR}/conf/plugins_config_default

if [ $PLUGINS_ASSEMBLY_SKIP == "true" ]; then
	rm -rf $BIN_DIR/plugins/*
else
	for plugin_path in ${PLUGINS_PATH[@]}; do
		cd $BIN_DIR/plugins/$plugin_path
		PLUGIN_TYPES=${PLUGIN_MAP[$plugin_path]}
		find ./* -regextype posix-extended -regex ".*-($PLUGIN_TYPES)-.*\.jar$" | xargs -I {} mv {} ./
		ls -d */ | xargs -I {} rm -rf {}
	done
fi

# move *-server/libs/*.jar to libs/ and create symbolic link in *-server/libs/
MODULES_PATH=(
	api-server
	master-server
	worker-server
	alert-server
	tools
)

SHARED_LIB_DIR="$BIN_DIR/libs"
mkdir -p $SHARED_LIB_DIR

for module in ${MODULES_PATH[@]}; do
	MODULE_LIB_DIR="$BIN_DIR/$module/libs"
	cd $MODULE_LIB_DIR
	for jar in $(find $MODULE_LIB_DIR/* -name "*.jar" -execdir echo {} ';'); do
		# move jar file to share lib directory
		mv $MODULE_LIB_DIR/$jar $SHARED_LIB_DIR/$jar

		# create a symbolic link in the subproject's lib directory
		ln -s ../../libs/$jar $jar
	done
	for jar in $(find $BIN_DIR/../../../3rd_soft/libs/* -name "*.jar" -execdir echo {} ';'); do
		ln -s ../../libs/$jar $jar
	done
done

# create symbolic link for standalone-server
cd $BIN_DIR/standalone-server && ln -s ../tools/sql/sql sql

# repack bin tar
BIN_TAR_FILE_NAME=$(basename $BIN_TAR_FILE)
cd $DIST_DIR && tar -zcf $BIN_TAR_FILE_NAME dolphinscheduler-*-bin

echo "assembly-plugins.sh done"

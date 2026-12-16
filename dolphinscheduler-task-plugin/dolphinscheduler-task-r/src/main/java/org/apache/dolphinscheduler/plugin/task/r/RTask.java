/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.dolphinscheduler.plugin.task.r;

import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.plugin.task.api.AbstractTask;
import org.apache.dolphinscheduler.plugin.task.api.ShellCommandExecutor;
import org.apache.dolphinscheduler.plugin.task.api.TaskCallBack;
import org.apache.dolphinscheduler.plugin.task.api.TaskConstants;
import org.apache.dolphinscheduler.plugin.task.api.TaskException;
import org.apache.dolphinscheduler.plugin.task.api.TaskExecutionContext;
import org.apache.dolphinscheduler.plugin.task.api.model.Property;
import org.apache.dolphinscheduler.plugin.task.api.model.TaskResponse;
import org.apache.dolphinscheduler.plugin.task.api.parameters.AbstractParameters;
import org.apache.dolphinscheduler.plugin.task.api.shell.IShellInterceptorBuilder;
import org.apache.dolphinscheduler.plugin.task.api.shell.ShellInterceptorBuilderFactory;
import org.apache.dolphinscheduler.plugin.task.api.utils.ParameterUtils;

import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Map;

import lombok.extern.slf4j.Slf4j;

import com.google.common.base.Preconditions;

@Slf4j
public class RTask extends AbstractTask {

    protected RParameters rParameters;

    private ShellCommandExecutor shellCommandExecutor;

    protected TaskExecutionContext taskRequest;

    protected static final String R_LAUNCHER = "R_LAUNCHER";

    /**
     * constructor
     *
     * @param taskRequest taskRequest
     */
    public RTask(TaskExecutionContext taskRequest) {
        super(taskRequest);
        this.taskRequest = taskRequest;

        this.shellCommandExecutor = new ShellCommandExecutor(this::logHandle, taskRequest);
    }

    @Override
    public void init() {

        rParameters = JSONUtils.parseObject(taskRequest.getTaskParams(), RParameters.class);

        log.info("Initialize r task params {}", JSONUtils.toPrettyJsonString(rParameters));
        if (rParameters == null || !rParameters.checkParameters()) {
            throw new TaskException("r task params is not valid");
        }
    }

    @SuppressWarnings("unchecked")
    @Override
    public void handle(TaskCallBack taskCallBack) throws TaskException {
        try {
            // generate the content of this r script
            String rScriptContent = buildRScriptContent();
            // generate the file path of this r script
            String rScriptFile = buildRCommandFilePath();

            // create this file
            createRCommandFileIfNotExists(rScriptContent, rScriptFile);

            IShellInterceptorBuilder<?, ?> shellActuatorBuilder = ShellInterceptorBuilderFactory.newBuilder()
                    .appendScript(buildRExecuteCommand(rScriptFile));

            TaskResponse taskResponse = shellCommandExecutor.run(shellActuatorBuilder, taskCallBack);
            setExitStatusCode(taskResponse.getExitStatusCode());
            setProcessId(taskResponse.getProcessId());
            setTaskOutputParams(shellCommandExecutor.getTaskOutputParams());
            rParameters.dealOutParam(shellCommandExecutor.getTaskOutputParams());
            taskRequest.setVarPool(rParameters.getVarPool());
        } catch (Exception e) {
            log.error("r task failure", e);
            setExitStatusCode(TaskConstants.EXIT_CODE_FAILURE);
            throw new TaskException("run r task error", e);
        }
    }

    @Override
    public void cancel() throws TaskException {
        // cancel process
        try {
            shellCommandExecutor.cancelApplication();
        } catch (Exception e) {
            throw new TaskException("cancel application error", e);
        }
    }

    @Override
    public AbstractParameters getParameters() {
        return rParameters;
    }

    /**
     * create r command file if not exists
     *
     * @param rScript     exec r script
     * @param rScriptFile r script file
     * @throws IOException io exception
     */
    protected void createRCommandFileIfNotExists(String rScript, String rScriptFile) throws IOException {
        log.info("tenantCode :{}, task dir:{}", taskRequest.getTenantCode(), taskRequest.getExecutePath());

        if (!Files.exists(Paths.get(rScriptFile))) {
            log.info("generate r script file:{}", rScriptFile);

            StringBuilder sb = new StringBuilder();
            sb.append("#-*- encoding=utf8 -*-").append(System.lineSeparator());

            sb.append(System.lineSeparator());
            sb.append(rScript);
            log.info(sb.toString());

            // write data to file
            FileUtils.writeStringToFile(new File(rScriptFile),
                    sb.toString(),
                    StandardCharsets.UTF_8);
        }
    }

    /**
     * build r command file path
     *
     * @return r command file path
     */
    protected String buildRCommandFilePath() {
        return String.format("%s/R_%s.R", taskRequest.getExecutePath(), taskRequest.getTaskAppId());
    }

    /**
     * build r script content
     *
     * @return raw r script
     */
    protected String buildRScriptContent() {
        log.info("raw r script : {}", rParameters.getRawScript());
        String rawRScript = rParameters.getRawScript().replaceAll("\\r\\n", System.lineSeparator());
        Map<String, Property> paramsMap = mergeParamsWithContext(rParameters);
        return ParameterUtils.convertParameterPlaceholders(rawRScript, ParameterUtils.convert(paramsMap));
    }

    protected Map<String, Property> mergeParamsWithContext(AbstractParameters parameters) {
        // replace placeholder
        return taskRequest.getPrepareParamsMap();
    }

    /**
     * Build the r task command.
     * If user have set the 'R_LAUNCHER' environment, we will use the 'R_LAUNCHER',
     * if not, we will default use r.
     *
     * @param rFile R file, cannot be empty.
     * @return R execute command, e.g. 'r test.R'.
     */
    protected String buildRExecuteCommand(String rFile) {
        Preconditions.checkNotNull(rFile, "R file cannot be null");

        String rHome = String.format("${%s}", R_LAUNCHER);

        return rHome + " " + rFile;
    }

}

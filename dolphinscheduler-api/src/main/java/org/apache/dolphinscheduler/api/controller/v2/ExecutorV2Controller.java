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

package org.apache.dolphinscheduler.api.controller.v2;

import static org.apache.dolphinscheduler.api.enums.Status.START_WORKFLOW_INSTANCE_ERROR;

import org.apache.dolphinscheduler.api.controller.BaseController;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowDefinitionDirectRunRequest;
import org.apache.dolphinscheduler.api.dto.workflow.WorkflowTriggerRequest;
import org.apache.dolphinscheduler.api.exceptions.ApiException;
import org.apache.dolphinscheduler.api.exceptions.ServiceException;
import org.apache.dolphinscheduler.api.service.ExecutorService;
import org.apache.dolphinscheduler.api.utils.Result;
import org.apache.dolphinscheduler.common.constants.Constants;
import org.apache.dolphinscheduler.common.enums.CommandType;
import org.apache.dolphinscheduler.common.enums.FailureStrategy;
import org.apache.dolphinscheduler.common.enums.Flag;
import org.apache.dolphinscheduler.common.enums.Priority;
import org.apache.dolphinscheduler.common.enums.TaskDependType;
import org.apache.dolphinscheduler.common.enums.WarningType;
import org.apache.dolphinscheduler.dao.entity.User;
import org.apache.dolphinscheduler.dao.repository.WorkflowDefinitionDao;

import java.util.Map;

import org.checkerframework.checker.nullness.qual.Nullable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.google.common.collect.Maps;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;

@Tag(name = "EXECUTOR_V2_TAG")
@RestController
@RequestMapping("/v2/executors")
public class ExecutorV2Controller extends BaseController {

    @Autowired
    private ExecutorService execService;

    @Autowired
    private WorkflowDefinitionDao workflowDefinitionDao;

    @Operation(summary = "directRunWorkflowDefinition", description = "DIRECT_RUN_WORKFLOW_DEFINITION_NOTES")
    @PostMapping(value = "/direct-run", consumes = {"application/json"})
    @ResponseStatus(HttpStatus.OK)
    @ApiException(START_WORKFLOW_INSTANCE_ERROR)
    public Result<Map<@Nullable String, @Nullable Object>> directRunWorkflowDefinition(@Parameter(hidden = true) @RequestAttribute(value = Constants.SESSION_USER) User loginUser,
                                                                                       @RequestBody WorkflowDefinitionDirectRunRequest request) {
        workflowDefinitionDao
                .queryByCode(request.getWorkflowDefinitionCode())
                .orElseThrow(
                        () -> new ServiceException("Cannot find the workflow: " + request.getWorkflowDefinitionCode()));

        final WorkflowTriggerRequest workflowTriggerRequest = WorkflowTriggerRequest.builder()
                .loginUser(loginUser)
                .workflowDefinitionCode(request.getWorkflowDefinitionCode())
                .startNodes(request.getStartNodeList())
                .failureStrategy(FailureStrategy.CONTINUE)
                .taskDependType(TaskDependType.TASK_POST)
                .execType(CommandType.START_PROCESS)
                .warningType(WarningType.NONE)
                .workflowInstancePriority(Priority.MEDIUM)
                .workerGroup(request.getWorkerGroup() == null ? "default" : request.getWorkerGroup())
                .tenantCode(request.getTenantCode() == null ? "default" : request.getTenantCode())
                .environmentCode(request.getEnvironmentCode() == null ? -1L : request.getEnvironmentCode())
                .startParamList(request.getStartParams())
                .dryRun(Flag.of(request.getDryRun() == null ? 0 : request.getDryRun()))
                .build();

        Integer workflowInstanceId = execService.triggerWorkflowDefinitionIgnoreRelease(workflowTriggerRequest);
        Map<@Nullable String, @Nullable Object> resultInstanceIdMap = Maps.newHashMap();
        resultInstanceIdMap.put("workflowInstanceId", workflowInstanceId);
        return Result.success(resultInstanceIdMap);
    }
}

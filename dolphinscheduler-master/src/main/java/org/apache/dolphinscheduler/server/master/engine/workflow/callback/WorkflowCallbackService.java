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

package org.apache.dolphinscheduler.server.master.engine.workflow.callback;

import org.apache.dolphinscheduler.dao.entity.WorkflowInstance;
import org.apache.dolphinscheduler.server.master.config.IntfdevCallbackProperties;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import lombok.extern.slf4j.Slf4j;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Send workflow state callback to intf-dev.
 */
@Slf4j
@Component
public class WorkflowCallbackService {

    private static final MediaType JSON = MediaType.parse("application/json; charset=utf-8");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Autowired
    private IntfdevCallbackProperties callbackProperties;

    private final OkHttpClient httpClient = new OkHttpClient.Builder()
            .connectTimeout(5, TimeUnit.SECONDS)
            .readTimeout(10, TimeUnit.SECONDS)
            .build();

    /**
     * Terminal / stop callbacks: asynchronous, must not block DS master flow.
     */
    public void sendWorkflowStateCallback(WorkflowInstance workflowInstance) {
        dispatchCallback(workflowInstance, WorkflowCallbackPhase.END);
    }

    /**
     * Workflow-start callback: may run synchronously when configured.
     */
    public void sendWorkflowStartCallback(WorkflowInstance workflowInstance) {
        dispatchCallback(workflowInstance, WorkflowCallbackPhase.START);
    }

    private void dispatchCallback(WorkflowInstance workflowInstance, WorkflowCallbackPhase phase) {
        if (!callbackProperties.isEnabled()) {
            return;
        }
        String url = callbackProperties.getUrl();
        if (url == null || url.isEmpty()) {
            log.warn("Workflow callback URL is not configured, skip {} callback for workflow: {}",
                    phase, workflowInstance.getWorkflowDefinitionCode());
            return;
        }

        Runnable sendTask = () -> {
            try {
                String json = OBJECT_MAPPER.writeValueAsString(buildCallbackBody(workflowInstance));
                doSendWithRetry(url, json, callbackProperties.getRetryTimes(), workflowInstance.getId(), phase);
            } catch (Exception e) {
                log.error("Failed to build workflow {} callback request, workflowCode: {}",
                        phase, workflowInstance.getWorkflowDefinitionCode(), e);
            }
        };

        boolean syncStart = phase == WorkflowCallbackPhase.START && callbackProperties.isStartCallbackSync();
        if (syncStart) {
            sendTask.run();
        } else {
            CompletableFuture.runAsync(sendTask);
        }
    }

    private Map<String, Object> buildCallbackBody(WorkflowInstance workflowInstance) {
        Map<String, Object> body = new HashMap<>();
        body.put("workflowDefinitionCode", workflowInstance.getWorkflowDefinitionCode());
        body.put("workflowInstanceState", workflowInstance.getState().name());
        body.put("workflowInstanceId", workflowInstance.getId());
        if (workflowInstance.getName() != null) {
            body.put("workflowInstanceName", workflowInstance.getName());
        }
        body.put("startTime", workflowInstance.getStartTime());
        body.put("endTime", workflowInstance.getEndTime());
        if (workflowInstance.getCommandType() != null) {
            body.put("commandType", workflowInstance.getCommandType().name());
        }
        return body;
    }

    private void doSendWithRetry(String url, String json, int retryTimes, Integer id, WorkflowCallbackPhase phase) {
        int maxAttempts = retryTimes + 1;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            if (attempt > 1) {
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    log.warn("Workflow {} callback retry interrupted, id: {}", phase, id);
                    return;
                }
            }
            try {
                RequestBody requestBody = RequestBody.create(JSON, json);
                Request request = new Request.Builder()
                        .url(url)
                        .post(requestBody)
                        .addHeader("Content-Type", "application/json")
                        .build();

                try (Response response = httpClient.newCall(request).execute()) {
                    if (response.isSuccessful()) {
                        log.info("Workflow {} callback succeeded, id: {}, attempt: {}/{}",
                                phase, id, attempt, maxAttempts);
                        return;
                    }
                    log.warn("Workflow {} callback failed (HTTP {}), id: {}, attempt: {}/{}",
                            phase, response.code(), id, attempt, maxAttempts);
                }
            } catch (Exception e) {
                log.warn("Workflow {} callback exception, id: {}, attempt: {}/{}, error: {}",
                        phase, id, attempt, maxAttempts, e.getMessage());
            }
        }
        log.error("Workflow {} callback all attempts failed, id: {}, url: {}", phase, id, url);
    }
}

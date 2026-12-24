/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package io.milvus.integration.v2.service.vector;

import com.google.protobuf.ByteString;
import io.milvus.grpc.RunAnalyzerRequest;
import io.milvus.grpc.RunAnalyzerResponse;
import io.milvus.grpc.Status;
import io.milvus.support.v2.BaseTest;
import io.milvus.v2.service.vector.request.RunAnalyzerReq;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@Tag("integration")
class VectorRunAnalyzerTest extends BaseTest {
    @Test
    void runAnalyzerEncodesEachPlaceholderAsUtf8() {
        when(blockingStub.runAnalyzer(any(RunAnalyzerRequest.class))).thenReturn(
                RunAnalyzerResponse.newBuilder().setStatus(Status.getDefaultInstance()).build());
        List<String> texts = Arrays.asList("中文分词", "café 🌍");

        client_v2.runAnalyzer(RunAnalyzerReq.builder()
                .texts(texts)
                .analyzerParams(Collections.singletonMap("type", "chinese"))
                .build());

        ArgumentCaptor<RunAnalyzerRequest> captor = ArgumentCaptor.forClass(RunAnalyzerRequest.class);
        verify(blockingStub).runAnalyzer(captor.capture());
        assertEquals(Arrays.asList(ByteString.copyFromUtf8(texts.get(0)), ByteString.copyFromUtf8(texts.get(1))),
                captor.getValue().getPlaceholderList());
    }
}

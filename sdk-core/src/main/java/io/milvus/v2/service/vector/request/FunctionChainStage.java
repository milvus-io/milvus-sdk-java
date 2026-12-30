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

package io.milvus.v2.service.vector.request;

/**
 * Execution stage where a {@link FunctionChain} runs.
 */


public enum FunctionChainStage {
    /**
     * The stage is unspecified or not applicable.
     */
    UNSPECIFIED(io.milvus.grpc.FunctionChainStage.FunctionChainStageUnspecified),
    /**
     * The ingestion stage, where the chain runs while data is ingested.
     */
    INGESTION(io.milvus.grpc.FunctionChainStage.FunctionChainStageIngestion),
    /**
     * The pre-process stage, which runs before the search/rerank pipeline.
     */
    PRE_PROCESS(io.milvus.grpc.FunctionChainStage.FunctionChainStagePreProcess),
    /**
     * The level-0 rerank stage.
     */
    L0_RERANK(io.milvus.grpc.FunctionChainStage.FunctionChainStageL0Rerank),
    /**
     * The level-1 rerank stage.
     */
    L1_RERANK(io.milvus.grpc.FunctionChainStage.FunctionChainStageL1Rerank),
    /**
     * The level-2 rerank stage.
     */
    L2_RERANK(io.milvus.grpc.FunctionChainStage.FunctionChainStageL2Rerank),
    /**
     * The post-process stage, which runs after the search/rerank pipeline.
     */
    POST_PROCESS(io.milvus.grpc.FunctionChainStage.FunctionChainStagePostProcess),
    /**
     * The query-scan stage, which runs over query candidates before final pagination
     * and projection (used by the {@code grep} operation).
     */
    QUERY_SCAN(io.milvus.grpc.FunctionChainStage.FunctionChainStageQueryScan);

    private final io.milvus.grpc.FunctionChainStage grpcStage;

    FunctionChainStage(io.milvus.grpc.FunctionChainStage grpcStage) {
        this.grpcStage = grpcStage;
    }

    /**
     * Returns the corresponding gRPC function-chain stage.
     *
     * @return the gRPC stage
     */


    public io.milvus.grpc.FunctionChainStage toGrpc() {
        return grpcStage;
    }
}

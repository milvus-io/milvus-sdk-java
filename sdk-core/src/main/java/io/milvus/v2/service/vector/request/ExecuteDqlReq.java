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

import io.milvus.v2.exception.ErrorCode;
import io.milvus.v2.exception.MilvusClientException;

import java.util.ArrayList;
import java.util.List;

/**
 * Request parameters for the {@code executeDql} API.
 *
 * <p>Executes an ordered batch of independent read-only {@link SearchReq} requests in a
 * single RPC. Each request may target a different database (via its own
 * {@code databaseName}) and collection. Results are returned in the same positional
 * order as the requests.</p>
 */


public class ExecuteDqlReq {
    // Max non-negative execution budget in milliseconds supported by Go time.Duration
    // (math.MaxInt64 / time.Millisecond); matches pymilvus's cap.
    private static final long MAX_TIMEOUT_MS = 9_223_372_036_854L;

    private List<SearchReq> searchReqs;
    private Integer maxConcurrency;
    private Long timeoutMs;

    private ExecuteDqlReq(ExecuteDqlReqBuilder builder) {
        this.searchReqs = builder.searchReqs;
        setMaxConcurrency(builder.maxConcurrency);
        setTimeoutMs(builder.timeoutMs);
    }

    /**
     * Creates a new {@code ExecuteDqlReq} builder.
     */


    public static ExecuteDqlReqBuilder builder() {
        return new ExecuteDqlReqBuilder();
    }

    /**
     * Returns the ordered list of search requests to execute.
     *
     * @return the search requests
     */


    public List<SearchReq> getSearchReqs() {
        return searchReqs;
    }

    /**
     * Sets the ordered list of search requests to execute.
     *
     * @param searchReqs the search requests
     */


    public void setSearchReqs(List<SearchReq> searchReqs) {
        this.searchReqs = searchReqs;
    }

    /**
     * Returns the maximum number of concurrent sub-requests executed on the server.
     *
     * @return the max concurrency, or {@code null} to use the server default
     */


    public Integer getMaxConcurrency() {
        return maxConcurrency;
    }

    /**
     * Sets the maximum number of concurrent sub-requests executed on the server.
     *
     * @param maxConcurrency the max concurrency, {@code 0} to use the server default
     */


    public void setMaxConcurrency(Integer maxConcurrency) {
        if (maxConcurrency != null && maxConcurrency < 0) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "executeDql maxConcurrency must be non-negative");
        }
        this.maxConcurrency = maxConcurrency;
    }

    /**
     * Returns the shared execution budget in milliseconds, measured from batch receipt.
     *
     * @return the execution budget in milliseconds, or {@code null} to omit it
     */


    public Long getTimeoutMs() {
        return timeoutMs;
    }

    /**
     * Sets the shared execution budget in milliseconds, measured from batch receipt.
     * This is a server-side budget, not a gRPC transport deadline. A value of {@code 0}
     * exhausts the budget immediately; use {@code null} to omit the budget. The upper
     * bound matches pymilvus's cap (Go {@code time.Duration} max in ms).
     *
     * @param timeoutMs the execution budget in milliseconds, or {@code null} to omit it
     */


    public void setTimeoutMs(Long timeoutMs) {
        if (timeoutMs != null && timeoutMs < 0) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "executeDql timeoutMs must be non-negative");
        }
        if (timeoutMs != null && timeoutMs > MAX_TIMEOUT_MS) {
            throw new MilvusClientException(ErrorCode.INVALID_PARAMS,
                    "executeDql timeoutMs must not exceed " + MAX_TIMEOUT_MS);
        }
        this.timeoutMs = timeoutMs;
    }

    /**
     * Builder for {@link ExecuteDqlReq}.
     */


    public static class ExecuteDqlReqBuilder {
        private List<SearchReq> searchReqs = new ArrayList<>();
        private Integer maxConcurrency;
        private Long timeoutMs;

        private ExecuteDqlReqBuilder() {
        }

        /**
         * Sets the ordered list of search requests to execute.
         *
         * @param searchReqs the search requests
         * @return this builder
         */


        public ExecuteDqlReqBuilder searchReqs(List<SearchReq> searchReqs) {
            this.searchReqs = searchReqs;
            return this;
        }

        /**
         * Adds a search request to the batch.
         *
         * @param searchReq the search request
         * @return this builder
         */


        public ExecuteDqlReqBuilder addSearchReq(SearchReq searchReq) {
            this.searchReqs.add(searchReq);
            return this;
        }

        /**
         * Sets the maximum number of concurrent sub-requests executed on the server.
         *
         * @param maxConcurrency the max concurrency, {@code 0} to use the server default
         * @return this builder
         */


        public ExecuteDqlReqBuilder maxConcurrency(Integer maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        /**
         * Sets the shared execution budget in milliseconds, measured from batch receipt.
         * This is a server-side budget, not a gRPC transport deadline. A value of {@code 0}
         * exhausts the budget immediately; use {@code null} to omit the budget. The upper
         * bound matches pymilvus's cap (Go {@code time.Duration} max in ms).
         *
         * @param timeoutMs the execution budget in milliseconds, or {@code null} to omit it
         * @return this builder
         */


        public ExecuteDqlReqBuilder timeoutMs(Long timeoutMs) {
            this.timeoutMs = timeoutMs;
            return this;
        }

        /**
         * Builds the {@link ExecuteDqlReq}.
         *
         * @return the request
         * @throws io.milvus.v2.exception.MilvusClientException if a negative
         *                               {@code maxConcurrency} or {@code timeoutMs} was set
         */


        public ExecuteDqlReq build() {
            return new ExecuteDqlReq(this);
        }
    }
}

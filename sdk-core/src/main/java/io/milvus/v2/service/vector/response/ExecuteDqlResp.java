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

package io.milvus.v2.service.vector.response;

import io.milvus.v2.exception.MilvusClientException;

import java.util.ArrayList;
import java.util.List;

/**
 * Response returned by the {@code executeDql} API.
 *
 * <p>Each result is positionally aligned with the input requests. A per-item server
 * failure is captured in {@link DqlResult#getError()} rather than aborting the whole
 * batch.</p>
 */


public class ExecuteDqlResp {
    private List<DqlResult> results;

    private ExecuteDqlResp(ExecuteDqlRespBuilder builder) {
        this.results = builder.results;
    }

    /**
     * Returns the ordered per-item results, aligned with the input requests.
     *
     * @return the per-item results
     */


    public List<DqlResult> getResults() {
        return results;
    }

    /**
     * Sets the ordered per-item results.
     *
     * @param results the per-item results
     */


    public void setResults(List<DqlResult> results) {
        this.results = results;
    }

    @Override
    public String toString() {
        return "ExecuteDqlResp{" +
                "results=" + results +
                '}';
    }

    /**
     * Creates a new {@code ExecuteDqlResp} builder.
     *
     * @return the builder
     */


    public static ExecuteDqlRespBuilder builder() {
        return new ExecuteDqlRespBuilder();
    }

    /**
     * Builder for {@link ExecuteDqlResp}.
     */


    public static class ExecuteDqlRespBuilder {
        private List<DqlResult> results = new ArrayList<>();

        private ExecuteDqlRespBuilder() {
        }

        /**
         * Sets the ordered per-item results.
         *
         * @param results the per-item results
         * @return this builder
         */


        public ExecuteDqlRespBuilder results(List<DqlResult> results) {
            this.results = results;
            return this;
        }

        /**
         * Adds a per-item result.
         *
         * @param result the per-item result
         * @return this builder
         */


        public ExecuteDqlRespBuilder addResult(DqlResult result) {
            this.results.add(result);
            return this;
        }

        /**
         * Builds the {@link ExecuteDqlResp}.
         *
         * @return the response
         */


        public ExecuteDqlResp build() {
            return new ExecuteDqlResp(this);
        }
    }

    /**
     * The result or error of one item in an {@link ExecuteDqlResp} batch.
     */


    public static class DqlResult {
        private final SearchResp searchResp;
        private final MilvusClientException error;

        private DqlResult(SearchResp searchResp, MilvusClientException error) {
            this.searchResp = searchResp;
            this.error = error;
        }

        /**
         * Creates a successful per-item result.
         *
         * @param searchResp the search response
         * @return the per-item result
         * @throws NullPointerException if {@code searchResp} is {@code null}
         */


        public static DqlResult of(SearchResp searchResp) {
            if (searchResp == null) {
                throw new NullPointerException("searchResp must not be null");
            }
            return new DqlResult(searchResp, null);
        }

        /**
         * Creates a failed per-item result.
         *
         * @param error the error
         * @return the per-item result
         * @throws NullPointerException if {@code error} is {@code null}
         */


        public static DqlResult of(MilvusClientException error) {
            if (error == null) {
                throw new NullPointerException("error must not be null");
            }
            return new DqlResult(null, error);
        }

        /**
         * Returns the search response of this item.
         *
         * @return the search response, or {@code null} if this item failed
         */


        public SearchResp getSearchResp() {
            return searchResp;
        }

        /**
         * Returns the error of this item, if any.
         *
         * @return the error, or {@code null} if this item succeeded
         */


        public MilvusClientException getError() {
            return error;
        }

        /**
         * Returns whether this item completed successfully.
         *
         * @return {@code true} if this item succeeded
         */


        public boolean isOk() {
            return error == null;
        }

        @Override
        public String toString() {
            return "DqlResult{" +
                    "searchResp=" + searchResp +
                    ", error=" + error +
                    '}';
        }
    }
}

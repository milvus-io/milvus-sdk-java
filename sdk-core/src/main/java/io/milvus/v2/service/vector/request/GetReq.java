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

import io.milvus.v2.common.ConsistencyLevel;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Request parameters for the {@code get} API.
 */


public class GetReq {
    private String databaseName;
    private String collectionName;
    /**
     * @deprecated Request-level cluster routing is no longer used. {@code clusterId} is passed via
     * {@code MilvusClientV2Session}.
     */
    @Deprecated
    private String clusterId;
    private String partitionName = "";
    private List<String> partitionNames;
    private List<Object> ids;
    private List<String> outputFields;
    private ConsistencyLevel consistencyLevel;
    // Extra parameters for the underlying query, timezone, time_fields, etc.
    // Make sure the value can be converted to String by String.valueOf().
    // For example: {"timezone": "America/Chicago"}
    private Map<String, Object> queryParams = new HashMap<>();
    private String rlsPrincipal;
    private Boolean skipRls;

    private GetReq(GetReqBuilder builder) {
        this.databaseName = builder.databaseName;
        this.collectionName = builder.collectionName;
        this.clusterId = builder.clusterId;
        this.partitionName = builder.partitionName;
        this.partitionNames = builder.partitionNames;
        this.ids = builder.ids;
        this.outputFields = builder.outputFields;
        this.consistencyLevel = builder.consistencyLevel;
        this.queryParams = builder.queryParams;
        this.rlsPrincipal = builder.rlsPrincipal;
        this.skipRls = builder.skipRls;
    }

    /**
     * Creates a new {@code GetReq} builder.
     *
     * @return the builder
     */


    public static GetReqBuilder builder() {
        return new GetReqBuilder();
    }

    /**
     * Returns the database name.
     *
     * @return the database name
     */


    public String getDatabaseName() {
        return databaseName;
    }

    /**
     * Sets the database name.
     *
     * @param databaseName the database name
     */


    public void setDatabaseName(String databaseName) {
        this.databaseName = databaseName;
    }

    /**
     * Returns the collection name.
     *
     * @return the collection name
     */


    public String getCollectionName() {
        return collectionName;
    }

    /**
     * Sets the collection name.
     *
     * @param collectionName the collection name
     */


    public void setCollectionName(String collectionName) {
        this.collectionName = collectionName;
    }

    /**
     * @deprecated Request-level cluster routing is no longer used. {@code clusterId} is passed via
     * {@code MilvusClientV2Session}.
     * @return the cluster ID
     */
    @Deprecated
    public String getClusterId() {
        return clusterId;
    }

    /**
     * @deprecated Request-level cluster routing is no longer used. {@code clusterId} is passed via
     * {@code MilvusClientV2Session}.
     * @param clusterId the cluster ID
     */
    @Deprecated
    public void setClusterId(String clusterId) {
        this.clusterId = clusterId;
    }

    /**
     * Returns the partition name to get from.
     *
     * @return the partition name
     */


    public String getPartitionName() {
        return partitionName;
    }

    /**
     * Sets the partition name to get from.
     *
     * @param partitionName the partition name
     */


    public void setPartitionName(String partitionName) {
        this.partitionName = partitionName;
    }

    /**
     * Returns the partition names to get from.
     *
     * @return the partition names
     */


    public List<String> getPartitionNames() {
        return partitionNames;
    }

    /**
     * Sets the partition names to get from.
     *
     * @param partitionNames the partition names
     */


    public void setPartitionNames(List<String> partitionNames) {
        this.partitionNames = partitionNames;
    }

    /**
     * Returns the primary key values of the entities to get.
     *
     * @return the primary key values
     */


    public List<Object> getIds() {
        return ids;
    }

    /**
     * Sets the primary key values of the entities to get.
     *
     * @param ids the primary key values
     */


    public void setIds(List<Object> ids) {
        this.ids = ids;
    }

    /**
     * Returns the fields to return for each retrieved entity.
     *
     * @return the output fields
     */


    public List<String> getOutputFields() {
        return outputFields;
    }

    /**
     * Sets the fields to return for each retrieved entity.
     *
     * @param outputFields the output fields
     */


    public void setOutputFields(List<String> outputFields) {
        this.outputFields = outputFields;
    }

    /**
     * Returns the consistency level for the get operation.
     *
     * @return the consistency level
     */


    public ConsistencyLevel getConsistencyLevel() {
        return consistencyLevel;
    }

    /**
     * Sets the consistency level for the get operation.
     *
     * @param consistencyLevel the consistency level
     */


    public void setConsistencyLevel(ConsistencyLevel consistencyLevel) {
        this.consistencyLevel = consistencyLevel;
    }

    /**
     * Returns the extra parameters for the underlying query, such as timezone, time_fields, etc.
     *
     * @return the query parameters
     */


    public Map<String, Object> getQueryParams() {
        return queryParams;
    }

    /**
     * Sets the extra parameters for the underlying query, such as timezone, time_fields, etc.
     *
     * @param queryParams the query parameters
     */


    public void setQueryParams(Map<String, Object> queryParams) {
        this.queryParams = queryParams;
    }

    /**
     * Returns the row-level security (RLS) principal for the get operation.
     *
     * @return the RLS principal
     */


    public String getRlsPrincipal() {
        return rlsPrincipal;
    }

    /**
     * Sets the row-level security (RLS) principal for the get operation.
     *
     * @param rlsPrincipal the RLS principal
     */


    public void setRlsPrincipal(String rlsPrincipal) {
        this.rlsPrincipal = rlsPrincipal;
    }

    /**
     * Returns whether the get operation should skip row-level security (RLS) enforcement.
     *
     * @return {@code true} to skip RLS, {@code null} for the server default
     */


    public Boolean getSkipRls() {
        return skipRls;
    }

    /**
     * Sets whether the get operation should skip row-level security (RLS) enforcement.
     *
     * @param skipRls {@code true} to skip RLS, {@code null} for the server default
     */


    public void setSkipRls(Boolean skipRls) {
        this.skipRls = skipRls;
    }

    @Override
    public String toString() {
        return "GetReq{" +
                "databaseName='" + databaseName + '\'' +
                ", collectionName='" + collectionName + '\'' +
                ", clusterId='" + clusterId + '\'' +
                ", partitionName='" + partitionName + '\'' +
                ", partitionNames=" + partitionNames +
                ", ids=" + ids +
                ", outputFields=" + outputFields +
                ", consistencyLevel=" + consistencyLevel +
                ", queryParams=" + queryParams +
                ", rlsPrincipal='" + rlsPrincipal + '\'' +
                ", skipRls=" + skipRls +
                '}';
    }

    /**
     * Builder for {@link GetReq} class.
     */


    public static class GetReqBuilder {
        private String databaseName;
        private String collectionName;
        private String clusterId;
        private String partitionName = "";
        private List<String> partitionNames;
        private List<Object> ids;
        private List<String> outputFields;
        private ConsistencyLevel consistencyLevel;
        private Map<String, Object> queryParams = new HashMap<>();
        private String rlsPrincipal;
        private Boolean skipRls;

        /**
         * Sets the database name.
         *
         * @param databaseName the database name
         * @return this builder
         */


        public GetReqBuilder databaseName(String databaseName) {
            this.databaseName = databaseName;
            return this;
        }

        /**
         * Sets the collection name.
         *
         * @param collectionName the collection name
         * @return this builder
         */


        public GetReqBuilder collectionName(String collectionName) {
            this.collectionName = collectionName;
            return this;
        }

        /**
         * @deprecated Request-level cluster routing is no longer used. {@code clusterId} is passed via
         * {@code MilvusClientV2Session}.
         * @param clusterId the cluster ID
         * @return this builder
         */
        @Deprecated
        public GetReqBuilder clusterId(String clusterId) {
            this.clusterId = clusterId;
            return this;
        }

        /**
         * Sets the partition name to get from.
         *
         * @param partitionName the partition name
         * @return this builder
         */


        public GetReqBuilder partitionName(String partitionName) {
            this.partitionName = partitionName;
            return this;
        }

        /**
         * Sets the partition names to get from.
         *
         * @param partitionNames the partition names
         * @return this builder
         */


        public GetReqBuilder partitionNames(List<String> partitionNames) {
            this.partitionNames = partitionNames;
            return this;
        }

        /**
         * Sets the primary key values of the entities to get.
         *
         * @param ids the primary key values
         * @return this builder
         */


        public GetReqBuilder ids(List<Object> ids) {
            this.ids = ids;
            return this;
        }

        /**
         * Sets the fields to return for each retrieved entity.
         *
         * @param outputFields the output fields
         * @return this builder
         */


        public GetReqBuilder outputFields(List<String> outputFields) {
            this.outputFields = outputFields;
            return this;
        }

        /**
         * Sets the consistency level for the get operation.
         *
         * @param consistencyLevel the consistency level
         * @return this builder
         */


        public GetReqBuilder consistencyLevel(ConsistencyLevel consistencyLevel) {
            this.consistencyLevel = consistencyLevel;
            return this;
        }

        /**
         * Sets the extra parameters for the underlying query, such as timezone, time_fields, etc.
         *
         * @param queryParams the query parameters
         * @return this builder
         */


        public GetReqBuilder queryParams(Map<String, Object> queryParams) {
            this.queryParams = queryParams;
            return this;
        }

        /**
         * Sets the row-level security (RLS) principal for the get operation.
         *
         * @param rlsPrincipal the RLS principal
         * @return this builder
         */


        public GetReqBuilder rlsPrincipal(String rlsPrincipal) {
            this.rlsPrincipal = rlsPrincipal;
            return this;
        }

        /**
         * Sets whether the get operation should skip row-level security (RLS) enforcement.
         *
         * @param skipRls {@code true} to skip RLS, {@code null} for the server default
         * @return this builder
         */


        public GetReqBuilder skipRls(Boolean skipRls) {
            this.skipRls = skipRls;
            return this;
        }

        /**
         * Builds the {@link GetReq}.
         *
         * @return the request
         */


        public GetReq build() {
            return new GetReq(this);
        }
    }
}

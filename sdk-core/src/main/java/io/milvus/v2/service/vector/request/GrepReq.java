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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Request parameters for the {@code grep} API.
 *
 * <p>Grep matches a VarChar/Text field using a QueryScan function chain with rg-style
 * arguments and returns the query rows plus a {@code matchField} column carrying the
 * matching-line details.</p>
 */


public class GrepReq {
    private String collectionName;
    private String databaseName;
    private String textField;
    private String args;
    private String filter = "";
    private List<String> outputFields = Collections.singletonList("*");
    private long limit = 100;
    private long offset = 0;
    private List<String> partitionNames = new ArrayList<>();
    private String matchField = "matches";
    private boolean ignoreGrowing;
    private ConsistencyLevel consistencyLevel;
    private String timezone;
    private Map<String, Object> filterTemplateValues;
    private Map<String, Object> queryParams = new HashMap<>();
    private String rlsPrincipal;
    private Boolean skipRls;

    private GrepReq(GrepReqBuilder builder) {
        this.collectionName = builder.collectionName;
        this.databaseName = builder.databaseName;
        this.textField = builder.textField;
        this.args = builder.args;
        this.filter = builder.filter;
        this.outputFields = builder.outputFields;
        this.limit = builder.limit;
        this.offset = builder.offset;
        this.partitionNames = builder.partitionNames;
        this.matchField = builder.matchField;
        this.ignoreGrowing = builder.ignoreGrowing;
        this.consistencyLevel = builder.consistencyLevel;
        this.timezone = builder.timezone;
        this.filterTemplateValues = builder.filterTemplateValues;
        this.queryParams = builder.queryParams;
        this.rlsPrincipal = builder.rlsPrincipal;
        this.skipRls = builder.skipRls;
    }

    /**
     * Creates a new {@code GrepReq} builder.
     *
     * @return the builder
     */


    public static GrepReqBuilder builder() {
        return new GrepReqBuilder();
    }

    /**
     * Returns the collection name to grep.
     *
     * @return the collection name
     */


    public String getCollectionName() {
        return collectionName;
    }

    /**
     * Sets the collection name to grep.
     *
     * @param collectionName the collection name
     */


    public void setCollectionName(String collectionName) {
        this.collectionName = collectionName;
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
     * Returns the VarChar/Text field to match.
     *
     * @return the text field
     */


    public String getTextField() {
        return textField;
    }

    /**
     * Sets the VarChar/Text field to match.
     *
     * @param textField the text field
     */


    public void setTextField(String textField) {
        this.textField = textField;
    }

    /**
     * Returns the rg-style arguments, for example {@code "-i -e 'timeout'"}.
     *
     * @return the rg-style arguments
     */


    public String getArgs() {
        return args;
    }

    /**
     * Sets the rg-style arguments. Forwarded unchanged; the server validates flags and patterns.
     *
     * @param args the rg-style arguments
     */


    public void setArgs(String args) {
        this.args = args;
    }

    /**
     * Returns the query expression selecting candidate documents.
     *
     * @return the filter expression
     */


    public String getFilter() {
        return filter;
    }

    /**
     * Sets the query expression selecting candidate documents.
     *
     * @param filter the filter expression
     */


    public void setFilter(String filter) {
        this.filter = filter;
    }

    /**
     * Returns the ordinary fields to return.
     *
     * @return the output fields
     */


    public List<String> getOutputFields() {
        return outputFields;
    }

    /**
     * Sets the ordinary fields to return.
     *
     * @param outputFields the output fields
     */


    public void setOutputFields(List<String> outputFields) {
        this.outputFields = outputFields;
    }

    /**
     * Returns the maximum number of matching documents to return.
     *
     * @return the document limit
     */


    public long getLimit() {
        return limit;
    }

    /**
     * Sets the maximum number of matching documents to return.
     *
     * @param limit the document limit
     */


    public void setLimit(long limit) {
        this.limit = limit;
    }

    /**
     * Returns the number of matching documents to skip.
     *
     * @return the offset
     */


    public long getOffset() {
        return offset;
    }

    /**
     * Sets the number of matching documents to skip.
     *
     * @param offset the offset
     */


    public void setOffset(long offset) {
        this.offset = offset;
    }

    /**
     * Returns the partitions to grep.
     *
     * @return the partition names
     */


    public List<String> getPartitionNames() {
        return partitionNames;
    }

    /**
     * Sets the partitions to grep.
     *
     * @param partitionNames the partition names
     */


    public void setPartitionNames(List<String> partitionNames) {
        this.partitionNames = partitionNames;
    }

    /**
     * Returns the result column for matching-line details.
     *
     * @return the match field
     */


    public String getMatchField() {
        return matchField;
    }

    /**
     * Sets the result column for matching-line details. Must not collide with a
     * collection or system field.
     *
     * @param matchField the match field
     */


    public void setMatchField(String matchField) {
        this.matchField = matchField;
    }

    /**
     * Returns whether growing segments should be ignored.
     *
     * @return {@code true} if growing segments are ignored
     */


    public boolean isIgnoreGrowing() {
        return ignoreGrowing;
    }

    /**
     * Sets whether growing segments should be ignored.
     *
     * @param ignoreGrowing {@code true} if growing segments are ignored
     */


    public void setIgnoreGrowing(boolean ignoreGrowing) {
        this.ignoreGrowing = ignoreGrowing;
    }

    /**
     * Returns the consistency level.
     *
     * @return the consistency level
     */


    public ConsistencyLevel getConsistencyLevel() {
        return consistencyLevel;
    }

    /**
     * Sets the consistency level.
     *
     * @param consistencyLevel the consistency level
     */


    public void setConsistencyLevel(ConsistencyLevel consistencyLevel) {
        this.consistencyLevel = consistencyLevel;
    }

    /**
     * Returns the timezone used for timestamp fields in the filter expression.
     *
     * @return the timezone
     */


    public String getTimezone() {
        return timezone;
    }

    /**
     * Sets the timezone used for timestamp fields in the filter expression.
     *
     * @param timezone the timezone
     */


    public void setTimezone(String timezone) {
        this.timezone = timezone;
    }

    /**
     * Returns the filter template values.
     *
     * @return the filter template values
     */


    public Map<String, Object> getFilterTemplateValues() {
        return filterTemplateValues;
    }

    /**
     * Sets the filter template values.
     *
     * @param filterTemplateValues the filter template values
     */


    public void setFilterTemplateValues(Map<String, Object> filterTemplateValues) {
        this.filterTemplateValues = filterTemplateValues;
    }

    /**
     * Returns the extra query parameters forwarded to the server.
     *
     * @return the query parameters
     */


    public Map<String, Object> getQueryParams() {
        return queryParams;
    }

    /**
     * Sets the extra query parameters forwarded to the server.
     *
     * @param queryParams the query parameters
     */


    public void setQueryParams(Map<String, Object> queryParams) {
        this.queryParams = queryParams;
    }

    /**
     * Returns the row-level security (RLS) principal for the operation.
     *
     * @return the RLS principal
     */


    public String getRlsPrincipal() {
        return rlsPrincipal;
    }

    /**
     * Sets the row-level security (RLS) principal for the operation.
     *
     * @param rlsPrincipal the RLS principal
     */


    public void setRlsPrincipal(String rlsPrincipal) {
        this.rlsPrincipal = rlsPrincipal;
    }

    /**
     * Returns whether the operation should skip row-level security (RLS) enforcement.
     *
     * @return {@code true} to skip RLS, {@code null} for the server default
     */


    public Boolean getSkipRls() {
        return skipRls;
    }

    /**
     * Sets whether the operation should skip row-level security (RLS) enforcement.
     *
     * @param skipRls {@code true} to skip RLS, {@code null} for the server default
     */


    public void setSkipRls(Boolean skipRls) {
        this.skipRls = skipRls;
    }

    @Override
    public String toString() {
        return "GrepReq{" +
                "collectionName='" + collectionName + '\'' +
                ", databaseName='" + databaseName + '\'' +
                ", textField='" + textField + '\'' +
                ", args='" + args + '\'' +
                ", filter='" + filter + '\'' +
                ", outputFields=" + outputFields +
                ", limit=" + limit +
                ", offset=" + offset +
                ", partitionNames=" + partitionNames +
                ", matchField='" + matchField + '\'' +
                ", ignoreGrowing=" + ignoreGrowing +
                ", consistencyLevel=" + consistencyLevel +
                ", timezone='" + timezone + '\'' +
                ", filterTemplateValues=" + filterTemplateValues +
                ", queryParams=" + queryParams +
                ", rlsPrincipal='" + rlsPrincipal + '\'' +
                ", skipRls=" + skipRls +
                '}';
    }

    /**
     * Builder for {@link GrepReq}.
     */


    public static class GrepReqBuilder {
        private String collectionName;
        private String databaseName;
        private String textField;
        private String args;
        private String filter = "";
        private List<String> outputFields = Collections.singletonList("*");
        private long limit = 100;
        private long offset = 0;
        private List<String> partitionNames = new ArrayList<>();
        private String matchField = "matches";
        private boolean ignoreGrowing;
        private ConsistencyLevel consistencyLevel;
        private String timezone;
        private Map<String, Object> filterTemplateValues = new HashMap<>();
        private Map<String, Object> queryParams = new HashMap<>();
        private String rlsPrincipal;
        private Boolean skipRls;

        private GrepReqBuilder() {
        }

        /**
         * Sets the collection name to grep.
         *
         * @param collectionName the collection name
         * @return this builder
         */


        public GrepReqBuilder collectionName(String collectionName) {
            this.collectionName = collectionName;
            return this;
        }

        /**
         * Sets the database name.
         *
         * @param databaseName the database name
         * @return this builder
         */


        public GrepReqBuilder databaseName(String databaseName) {
            this.databaseName = databaseName;
            return this;
        }

        /**
         * Sets the VarChar/Text field to match.
         *
         * @param textField the text field
         * @return this builder
         */


        public GrepReqBuilder textField(String textField) {
            this.textField = textField;
            return this;
        }

        /**
         * Sets the rg-style arguments, for example {@code "-i -e 'timeout'"}.
         *
         * @param args the rg-style arguments
         * @return this builder
         */


        public GrepReqBuilder args(String args) {
            this.args = args;
            return this;
        }

        /**
         * Sets the query expression selecting candidate documents.
         *
         * @param filter the filter expression
         * @return this builder
         */


        public GrepReqBuilder filter(String filter) {
            this.filter = filter;
            return this;
        }

        /**
         * Sets the ordinary fields to return.
         *
         * @param outputFields the output fields
         * @return this builder
         */


        public GrepReqBuilder outputFields(List<String> outputFields) {
            this.outputFields = outputFields;
            return this;
        }

        /**
         * Sets the maximum number of matching documents to return.
         *
         * @param limit the document limit
         * @return this builder
         */


        public GrepReqBuilder limit(long limit) {
            this.limit = limit;
            return this;
        }

        /**
         * Sets the number of matching documents to skip.
         *
         * @param offset the offset
         * @return this builder
         */


        public GrepReqBuilder offset(long offset) {
            this.offset = offset;
            return this;
        }

        /**
         * Sets the partitions to grep.
         *
         * @param partitionNames the partition names
         * @return this builder
         */


        public GrepReqBuilder partitionNames(List<String> partitionNames) {
            this.partitionNames = partitionNames;
            return this;
        }

        /**
         * Sets the result column for matching-line details.
         *
         * @param matchField the match field
         * @return this builder
         */


        public GrepReqBuilder matchField(String matchField) {
            this.matchField = matchField;
            return this;
        }

        /**
         * Sets whether growing segments should be ignored.
         *
         * @param ignoreGrowing {@code true} if growing segments are ignored
         * @return this builder
         */


        public GrepReqBuilder ignoreGrowing(boolean ignoreGrowing) {
            this.ignoreGrowing = ignoreGrowing;
            return this;
        }

        /**
         * Sets the consistency level.
         *
         * @param consistencyLevel the consistency level
         * @return this builder
         */


        public GrepReqBuilder consistencyLevel(ConsistencyLevel consistencyLevel) {
            this.consistencyLevel = consistencyLevel;
            return this;
        }

        /**
         * Sets the timezone used for timestamp fields in the filter expression.
         *
         * @param timezone the timezone
         * @return this builder
         */


        public GrepReqBuilder timezone(String timezone) {
            this.timezone = timezone;
            return this;
        }

        /**
         * Sets the filter template values.
         *
         * @param filterTemplateValues the filter template values
         * @return this builder
         */


        public GrepReqBuilder filterTemplateValues(Map<String, Object> filterTemplateValues) {
            this.filterTemplateValues = filterTemplateValues;
            return this;
        }

        /**
         * Sets the extra query parameters forwarded to the server.
         *
         * @param queryParams the query parameters
         * @return this builder
         */


        public GrepReqBuilder queryParams(Map<String, Object> queryParams) {
            this.queryParams = queryParams;
            return this;
        }

        /**
         * Sets the row-level security (RLS) principal for the operation.
         *
         * @param rlsPrincipal the RLS principal
         * @return this builder
         */


        public GrepReqBuilder rlsPrincipal(String rlsPrincipal) {
            this.rlsPrincipal = rlsPrincipal;
            return this;
        }

        /**
         * Sets whether the operation should skip row-level security (RLS) enforcement.
         *
         * @param skipRls {@code true} to skip RLS, {@code null} for the server default
         * @return this builder
         */


        public GrepReqBuilder skipRls(Boolean skipRls) {
            this.skipRls = skipRls;
            return this;
        }

        /**
         * Builds the {@link GrepReq}.
         *
         * @return the request
         */


        public GrepReq build() {
            return new GrepReq(this);
        }
    }
}

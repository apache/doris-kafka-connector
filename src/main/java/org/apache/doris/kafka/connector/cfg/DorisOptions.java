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

package org.apache.doris.kafka.connector.cfg;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.commons.lang3.StringUtils;
import org.apache.doris.kafka.connector.converter.ConverterMode;
import org.apache.doris.kafka.connector.converter.schema.SchemaEvolutionMode;
import org.apache.doris.kafka.connector.model.BehaviorOnNullValues;
import org.apache.doris.kafka.connector.utils.ConfigCheckUtils;
import org.apache.doris.kafka.connector.writer.DeliveryGuarantee;
import org.apache.doris.kafka.connector.writer.load.LoadModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DorisOptions {
    private static final Logger LOG = LoggerFactory.getLogger(DorisOptions.class);
    private final String name;
    private final String urls;
    private final int queryPort;
    private final int httpPort;
    private final String user;
    private final String password;
    private final String database;
    private final Map<String, String> topicMap;
    private final String tableNameField;
    private final int fileSize;
    private final int recordNum;
    private final long flushTime;
    private final boolean enableCustomJMX;
    private final int taskId;
    private final boolean enableDelete;
    private boolean enable2PC = true;
    private boolean force2PC;
    private boolean autoRedirect = true;
    private int requestReadTimeoutMs;
    private int requestConnectTimeoutMs;
    private boolean enableGroupCommit;
    /** Properties for the StreamLoad. */
    private final Properties streamLoadProp;

    @Deprecated private String labelPrefix;
    private final String databaseTimeZone;
    private final LoadModel loadModel;
    private final DeliveryGuarantee deliveryGuarantee;
    private final ConverterMode converterMode;
    private final SchemaEvolutionMode schemaEvolutionMode;
    private final int maxRetries;
    private final int retryIntervalMs;
    private final BehaviorOnNullValues behaviorOnNullValues;
    private final boolean enableCombineFlush;
    private final DorisTlsOptions tlsOptions;
    private final S3TvfOptions s3TvfOptions;
    private final List<String> tvfColumns;
    private final Map<String, String> sessionVariables;

    public DorisOptions(Map<String, String> config) {
        this.name = config.get(DorisSinkConnectorConfig.NAME);
        this.urls = config.get(DorisSinkConnectorConfig.DORIS_URLS);
        this.queryPort = Integer.parseInt(config.get(DorisSinkConnectorConfig.DORIS_QUERY_PORT));
        this.httpPort = Integer.parseInt(config.get(DorisSinkConnectorConfig.DORIS_HTTP_PORT));
        this.user = config.get(DorisSinkConnectorConfig.DORIS_USER);
        this.password = config.get(DorisSinkConnectorConfig.DORIS_PASSWORD);
        this.database = config.get(DorisSinkConnectorConfig.DORIS_DATABASE);
        this.taskId = Integer.parseInt(config.get(ConfigCheckUtils.TASK_ID));
        this.databaseTimeZone = config.get(DorisSinkConnectorConfig.DATABASE_TIME_ZONE);
        this.loadModel = LoadModel.of(config.get(DorisSinkConnectorConfig.LOAD_MODEL));
        this.deliveryGuarantee =
                DeliveryGuarantee.of(config.get(DorisSinkConnectorConfig.DELIVERY_GUARANTEE));
        this.enableCombineFlush =
                Boolean.valueOf(config.get(DorisSinkConnectorConfig.ENABLE_COMBINE_FLUSH));
        this.converterMode = ConverterMode.of(config.get(DorisSinkConnectorConfig.CONVERTER_MODE));
        this.schemaEvolutionMode =
                SchemaEvolutionMode.of(
                        config.get(DorisSinkConnectorConfig.DEBEZIUM_SCHEMA_EVOLUTION));
        this.fileSize = Integer.parseInt(config.get(DorisSinkConnectorConfig.BUFFER_SIZE_BYTES));
        this.recordNum =
                Integer.parseInt(config.get(DorisSinkConnectorConfig.BUFFER_COUNT_RECORDS));

        this.flushTime = Long.parseLong(config.get(DorisSinkConnectorConfig.BUFFER_FLUSH_TIME_SEC));
        this.topicMap =
                ConfigCheckUtils.parseTopicToTableMap(
                        config.get(DorisSinkConnectorConfig.TOPICS_TABLES_MAP));
        this.tableNameField = config.get(DorisSinkConnectorConfig.RECORD_TABLE_NAME_FIELD);

        if (enableCombineFlush) {
            LOG.info("Enable combine flush, set 2pc to false.");
            this.enable2PC = false;
            this.force2PC = false;
        } else {
            if (config.containsKey(DorisSinkConnectorConfig.ENABLE_2PC)) {
                if (Boolean.parseBoolean(config.get(DorisSinkConnectorConfig.ENABLE_2PC))) {
                    this.enable2PC = true;
                    this.force2PC = true;
                } else {
                    this.enable2PC = false;
                }
            }
        }

        this.enableCustomJMX = Boolean.parseBoolean(config.get(DorisSinkConnectorConfig.JMX_OPT));
        this.enableDelete =
                Boolean.parseBoolean(config.get(DorisSinkConnectorConfig.ENABLE_DELETE));
        this.requestConnectTimeoutMs =
                DorisSinkConnectorConfig.DORIS_REQUEST_CONNECT_TIMEOUT_MS_DEFAULT;
        this.requestReadTimeoutMs = DorisSinkConnectorConfig.DORIS_REQUEST_READ_TIMEOUT_MS_DEFAULT;
        this.labelPrefix = config.get(DorisSinkConnectorConfig.NAME);
        if (config.containsKey(DorisSinkConnectorConfig.LABEL_PREFIX)) {
            this.labelPrefix = config.get(DorisSinkConnectorConfig.LABEL_PREFIX);
        }
        if (config.containsKey(DorisSinkConnectorConfig.AUTO_REDIRECT)) {
            this.autoRedirect =
                    Boolean.parseBoolean(config.get(DorisSinkConnectorConfig.AUTO_REDIRECT));
        }
        if (config.containsKey(DorisSinkConnectorConfig.REQUEST_CONNECT_TIMEOUT_MS)) {
            this.requestConnectTimeoutMs =
                    Integer.parseInt(
                            config.get(DorisSinkConnectorConfig.REQUEST_CONNECT_TIMEOUT_MS));
        }
        if (config.containsKey(DorisSinkConnectorConfig.REQUEST_READ_TIMEOUT_MS)) {
            this.requestReadTimeoutMs =
                    Integer.parseInt(config.get(DorisSinkConnectorConfig.REQUEST_READ_TIMEOUT_MS));
        }
        this.streamLoadProp = getStreamLoadPropFromConfig(config);
        this.s3TvfOptions = buildS3TvfOptions(config);
        this.tvfColumns = resolveTvfColumns();
        this.sessionVariables = getSessionVariablesFromConfig(config);
        this.enableGroupCommit =
                LoadModel.TVF.equals(loadModel)
                        ? false
                        : ConfigCheckUtils.validateGroupCommitMode(this);
        this.maxRetries =
                Integer.parseInt(
                        config.getOrDefault(
                                DorisSinkConnectorConfig.MAX_RETRIES,
                                String.valueOf(DorisSinkConnectorConfig.MAX_RETRIES_DEFAULT)));
        this.retryIntervalMs =
                Integer.parseInt(
                        config.getOrDefault(
                                DorisSinkConnectorConfig.RETRY_INTERVAL_MS,
                                String.valueOf(
                                        DorisSinkConnectorConfig.RETRY_INTERVAL_MS_DEFAULT)));
        this.behaviorOnNullValues =
                BehaviorOnNullValues.of(
                        config.get(DorisSinkConnectorConfig.BEHAVIOR_ON_NULL_VALUES));
        this.tlsOptions =
                DorisTlsOptions.builder()
                        .setEnabled(
                                Boolean.parseBoolean(
                                        config.getOrDefault(
                                                DorisSinkConnectorConfig.DORIS_ENABLE_TLS,
                                                String.valueOf(
                                                        DorisSinkConnectorConfig
                                                                .DORIS_ENABLE_TLS_DEFAULT))))
                        .setCaCertificatePath(
                                config.getOrDefault(
                                        DorisSinkConnectorConfig.DORIS_TLS_CA_CERTIFICATE_PATH,
                                        DorisSinkConnectorConfig
                                                .DORIS_TLS_CA_CERTIFICATE_PATH_DEFAULT))
                        .setSkipHostnameVerification(
                                Boolean.parseBoolean(
                                        config.getOrDefault(
                                                DorisSinkConnectorConfig
                                                        .DORIS_TLS_SKIP_HOSTNAME_VERIFICATION,
                                                String.valueOf(
                                                        DorisSinkConnectorConfig
                                                                .DORIS_TLS_SKIP_HOSTNAME_VERIFICATION_DEFAULT))))
                        .setExcludedProtocols(
                                config.getOrDefault(
                                        DorisSinkConnectorConfig.DORIS_TLS_EXCLUDED_PROTOCOLS,
                                        DorisSinkConnectorConfig
                                                .DORIS_TLS_EXCLUDED_PROTOCOLS_DEFAULT))
                        .build();
    }

    private Properties getStreamLoadPropFromConfig(Map<String, String> config) {
        Properties properties = new Properties();
        properties.putAll(getStreamLoadDefaultValues());
        for (Map.Entry<String, String> entry : config.entrySet()) {
            if (entry.getKey().startsWith(DorisSinkConnectorConfig.STREAM_LOAD_PROP_PREFIX)) {
                String subKey =
                        entry.getKey()
                                .substring(
                                        DorisSinkConnectorConfig.STREAM_LOAD_PROP_PREFIX.length());
                properties.put(subKey, entry.getValue());
            }
        }
        return properties;
    }

    private Properties getStreamLoadDefaultValues() {
        Properties properties = new Properties();
        properties.setProperty("format", "json");
        properties.setProperty("read_json_by_line", "true");
        properties.setProperty("compress_type", "gz");
        return properties;
    }

    private S3TvfOptions buildS3TvfOptions(Map<String, String> config) {
        if (!LoadModel.TVF.equals(loadModel)) {
            return null;
        }
        return S3TvfOptions.builder()
                .setEndpoint(config.get(DorisSinkConnectorConfig.SINK_S3_ENDPOINT))
                .setRegion(config.get(DorisSinkConnectorConfig.SINK_S3_REGION))
                .setBucket(config.get(DorisSinkConnectorConfig.SINK_S3_BUCKET))
                .setPrefix(config.get(DorisSinkConnectorConfig.SINK_S3_PREFIX))
                .setAccessKey(config.get(DorisSinkConnectorConfig.SINK_S3_ACCESS_KEY))
                .setSecretKey(config.get(DorisSinkConnectorConfig.SINK_S3_SECRET_KEY))
                .setRoleArn(config.get(DorisSinkConnectorConfig.SINK_S3_ROLE_ARN))
                .setExternalId(config.get(DorisSinkConnectorConfig.SINK_S3_EXTERNAL_ID))
                .setPathStyleAccess(
                        Boolean.parseBoolean(
                                config.getOrDefault(
                                        DorisSinkConnectorConfig.SINK_S3_PATH_STYLE_ACCESS,
                                        String.valueOf(
                                                DorisSinkConnectorConfig
                                                        .SINK_S3_PATH_STYLE_ACCESS_DEFAULT))))
                .build();
    }

    private List<String> resolveTvfColumns() {
        if (!LoadModel.TVF.equals(loadModel)) {
            return Collections.emptyList();
        }
        return TvfColumnUtils.resolveColumns(streamLoadProp.getProperty("columns"));
    }

    private Map<String, String> getSessionVariablesFromConfig(Map<String, String> config) {
        if (!LoadModel.TVF.equals(loadModel)) {
            return Collections.emptyMap();
        }
        Set<String> transportProperties =
                new HashSet<>(
                        Arrays.asList(
                                "format",
                                "read_json_by_line",
                                "compress_type",
                                "columns",
                                "partial_columns"));
        Map<String, String> variables = new HashMap<>();
        for (Map.Entry<String, String> entry : config.entrySet()) {
            if (!entry.getKey().startsWith(DorisSinkConnectorConfig.STREAM_LOAD_PROP_PREFIX)) {
                continue;
            }
            String name =
                    entry.getKey()
                            .substring(DorisSinkConnectorConfig.STREAM_LOAD_PROP_PREFIX.length());
            if (!transportProperties.contains(name)) {
                variables.put(name, entry.getValue());
            }
        }
        String partialColumns =
                config.get(DorisSinkConnectorConfig.STREAM_LOAD_PROP_PREFIX + "partial_columns");
        if (partialColumns != null) {
            variables.put("enable_unique_key_partial_update", partialColumns);
        }
        return Collections.unmodifiableMap(variables);
    }

    public String getName() {
        return name;
    }

    public String getUrls() {
        return urls;
    }

    public int getQueryPort() {
        return queryPort;
    }

    public int getHttpPort() {
        return httpPort;
    }

    public String getUser() {
        return user;
    }

    public String getPassword() {
        return password;
    }

    public String getDatabase() {
        return database;
    }

    public int getFileSize() {
        return fileSize;
    }

    public int getRecordNum() {
        return recordNum;
    }

    public long getFlushTime() {
        return flushTime;
    }

    public String getTopicMapTable(String topic) {
        if (topicMap.get(topic) == null) {
            LOG.warn(
                    "The config 'doris.topic2table.map' is not set, use the topic [{}] as table",
                    topic);
            return topic;
        }
        return topicMap.get(topic);
    }

    /**
     * Database of a table from doris.topic2table.map, which is `db.table` without doris.database.
     */
    public String resolveDatabase(String table) {
        return StringUtils.isNotEmpty(database) ? database : table.split("\\.")[0];
    }

    /** Table name without the `db.` prefix that is used when doris.database is empty. */
    public String resolveTable(String table) {
        return StringUtils.isNotEmpty(database) || !table.contains(".")
                ? table
                : table.split("\\.")[1];
    }

    public String getTableNameField() {
        return tableNameField;
    }

    public boolean enable2PC() {
        return enable2PC;
    }

    public boolean force2PC() {
        return force2PC;
    }

    public void setEnable2PC(boolean enable2PC) {
        this.enable2PC = enable2PC;
    }

    public boolean enableGroupCommit() {
        return enableGroupCommit;
    }

    public Map<String, String> getTopicMap() {
        return topicMap;
    }

    public String getQueryUrl() {
        List<String> queryUrls = getQueryUrls();
        return queryUrls.get(0);
    }

    public String getHttpUrl() {
        List<String> httpUrls = getHttpUrls();
        return httpUrls.get(0);
    }

    public List<String> getQueryUrls() {
        List<String> queryUrls = new ArrayList<>();
        if (urls.contains(",")) {
            queryUrls =
                    Arrays.stream(urls.split(","))
                            .map(
                                    url -> {
                                        return url.trim() + ":" + queryPort;
                                    })
                            .collect(Collectors.toList());
            Collections.shuffle(queryUrls);
            return queryUrls;
        }
        queryUrls.add(urls + ":" + queryPort);
        return queryUrls;
    }

    public List<String> getHttpUrls() {
        List<String> httpUrls = new ArrayList<>();
        if (urls.contains(",")) {
            httpUrls =
                    Arrays.stream(urls.split(","))
                            .map(
                                    url -> {
                                        return url.trim() + ":" + httpPort;
                                    })
                            .collect(Collectors.toList());
            Collections.shuffle(httpUrls);
            return httpUrls;
        }
        httpUrls.add(urls + ":" + httpPort);
        return httpUrls;
    }

    public Integer getRequestReadTimeoutMs() {
        return this.requestReadTimeoutMs;
    }

    public Integer getRequestConnectTimeoutMs() {
        return this.requestConnectTimeoutMs;
    }

    public Properties getStreamLoadProp() {
        return streamLoadProp;
    }

    public boolean isGzipCompressionEnabled() {
        return "gz".equalsIgnoreCase(streamLoadProp.getProperty("compress_type", "gz").trim());
    }

    public String getLabelPrefix() {
        return this.labelPrefix;
    }

    public boolean isEnableCustomJMX() {
        return enableCustomJMX;
    }

    public int getTaskId() {
        return taskId;
    }

    public LoadModel getLoadModel() {
        return loadModel;
    }

    public DeliveryGuarantee getDeliveryGuarantee() {
        return this.deliveryGuarantee;
    }

    public ConverterMode getConverterMode() {
        return this.converterMode;
    }

    public SchemaEvolutionMode getSchemaEvolutionMode() {
        return this.schemaEvolutionMode;
    }

    public boolean isAutoRedirect() {
        return autoRedirect;
    }

    public String getDatabaseTimeZone() {
        return databaseTimeZone;
    }

    public boolean isEnableDelete() {
        return enableDelete;
    }

    public int getMaxRetries() {
        return maxRetries;
    }

    public int getRetryIntervalMs() {
        return retryIntervalMs;
    }

    public DorisTlsOptions getTlsOptions() {
        return tlsOptions;
    }

    public S3TvfOptions getS3TvfOptions() {
        return s3TvfOptions;
    }

    public List<String> getTvfColumns() {
        return tvfColumns;
    }

    public Map<String, String> getSessionVariables() {
        return sessionVariables;
    }

    public BehaviorOnNullValues getBehaviorOnNullValues() {
        return behaviorOnNullValues;
    }

    public boolean isEnableCombineFlush() {
        return enableCombineFlush;
    }
}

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

package org.apache.doris.kafka.connector.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.doris.kafka.connector.cfg.DorisOptions;
import org.apache.doris.kafka.connector.cfg.DorisSinkConnectorConfig;
import org.apache.doris.kafka.connector.connection.ConnectionProvider;
import org.apache.doris.kafka.connector.connection.DorisHttpClientFactory;
import org.apache.doris.kafka.connector.metrics.DorisConnectMonitor;
import org.apache.doris.kafka.connector.testutil.RecordingHttpClient;
import org.apache.doris.kafka.connector.utils.BackendUtils;
import org.apache.doris.kafka.connector.utils.ConfigCheckUtils;
import org.apache.doris.kafka.connector.utils.HttpUtils;
import org.apache.doris.kafka.connector.writer.StreamLoadWriter;
import org.apache.doris.kafka.connector.writer.TestRecordBuffer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkTaskContext;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

/** Without doris.database, each writer uses the database from its doris.topic2table.map entry. */
public class TestMultiDatabaseRouting {
    private MockedStatic<RestService> restService;
    private MockedStatic<BackendUtils> backendUtils;

    @Before
    public void init() {
        restService = mockStatic(RestService.class);
        BackendUtils backends = mock(BackendUtils.class);
        when(backends.getAvailableBackend()).thenReturn("be:8040");
        backendUtils = mockStatic(BackendUtils.class);
        backendUtils.when(() -> BackendUtils.getInstance(any(), any())).thenReturn(backends);
    }

    @After
    public void close() {
        backendUtils.close();
        restService.close();
    }

    private static Map<String, String> config(String database, String topicMap) {
        Map<String, String> config = new HashMap<>();
        config.put(DorisSinkConnectorConfig.NAME, "multi-database-test");
        config.put(DorisSinkConnectorConfig.DORIS_URLS, "fe");
        config.put(DorisSinkConnectorConfig.DORIS_QUERY_PORT, "9030");
        config.put(DorisSinkConnectorConfig.DORIS_HTTP_PORT, "8030");
        config.put(DorisSinkConnectorConfig.DORIS_USER, "root");
        config.put(DorisSinkConnectorConfig.DORIS_PASSWORD, "");
        config.put(DorisSinkConnectorConfig.TOPICS_TABLES_MAP, topicMap);
        config.put(ConfigCheckUtils.TASK_ID, "0");
        if (database != null) {
            config.put(DorisSinkConnectorConfig.DORIS_DATABASE, database);
        }
        DorisSinkConnectorConfig.setDefaultValues(config);
        config.put(DorisSinkConnectorConfig.JMX_OPT, "false");
        return config;
    }

    /** Starts the writer of a topic and returns the client that receives its stream loads. */
    private static RecordingHttpClient startTask(DorisSinkService service, String topic) {
        RecordingHttpClient client = new RecordingHttpClient();
        client.addResponse(200, "{\"TxnId\":1,\"Status\":\"Success\",\"Message\":\"OK\"}");
        try (MockedConstruction<HttpUtils> ignored =
                mockConstruction(
                        HttpUtils.class,
                        (http, context) -> when(http.getHttpClient()).thenReturn(client))) {
            service.startTask(new TopicPartition(topic, 0));
        }
        return client;
    }

    private static void assertLoads(
            String database, String topicMap, String targetOfA, String targetOfB) {
        for (boolean combineFlush : new boolean[] {false, true}) {
            Map<String, String> config = config(database, topicMap);
            config.put(DorisSinkConnectorConfig.BUFFER_COUNT_RECORDS, "1");
            config.put(DorisSinkConnectorConfig.ENABLE_COMBINE_FLUSH, String.valueOf(combineFlush));
            DorisSinkService service =
                    DorisSinkServiceFactory.getDorisSinkService(
                            config, mock(SinkTaskContext.class), new DorisOptions(config));
            RecordingHttpClient clientA = startTask(service, "a");
            RecordingHttpClient clientB = startTask(service, "b");

            service.insert(TestRecordBuffer.newSinkRecord("a", "{}", 1, Schema.STRING_SCHEMA));
            service.insert(TestRecordBuffer.newSinkRecord("b", "{}", 1, Schema.STRING_SCHEMA));
            // waits for the asynchronous loads of combine flush
            service.commit(Collections.emptyMap());

            String mode = "database=" + database + ", combineFlush=" + combineFlush;
            Assert.assertEquals(
                    mode,
                    "http://be:8040/api/" + targetOfA + "/_stream_load",
                    clientA.getLastRequestUri());
            Assert.assertEquals(
                    mode,
                    "http://be:8040/api/" + targetOfB + "/_stream_load",
                    clientB.getLastRequestUri());
            service.close();
        }
    }

    @Test
    public void oneTaskLoadsEachTopicIntoItsDatabase() {
        assertLoads(null, "a:db1.t,b:db2.t", "db1/t", "db2/t");
        assertLoads("", "a:db1.t,b:db2.t", "db1/t", "db2/t");
        assertLoads("db", "a:t1,b:t2", "db/t1", "db/t2");

        // the unique-key check of the non-combined writers also asks for the right database
        restService.verify(
                () -> RestService.isUniqueKeyType(any(), eq("db1"), eq("t"), any()), times(2));
        restService.verify(
                () -> RestService.isUniqueKeyType(any(), eq("db2"), eq("t"), any()), times(2));
    }

    @Test
    public void offsetQueryUsesDatabaseFromTopicMap() throws Exception {
        PreparedStatement statement = mock(PreparedStatement.class);
        when(statement.executeQuery()).thenReturn(mock(ResultSet.class));
        Connection connection = mock(Connection.class);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        ConnectionProvider provider = mock(ConnectionProvider.class);
        when(provider.getOrEstablishConnection()).thenReturn(connection);

        newWriter(config(null, "a:db1.t"), provider, mock(DorisSystemService.class)).fetchOffset();

        verify(connection).prepareStatement(contains("SHOW TRANSACTION FROM db1 WHERE"));
    }

    @Test
    public void schemaEvolutionUsesDatabaseFromTopicMap() throws Exception {
        Map<String, String> config = config(null, "a:db1.t");
        config.put(DorisSinkConnectorConfig.CONVERTER_MODE, "debezium_ingestion");
        config.put(DorisSinkConnectorConfig.DEBEZIUM_SCHEMA_EVOLUTION, "basic");
        org.apache.doris.kafka.connector.model.doris.Schema dorisSchema =
                new ObjectMapper()
                        .readValue(
                                "{\"properties\":[{\"name\":\"id\",\"type\":\"INT\"}]}",
                                org.apache.doris.kafka.connector.model.doris.Schema.class);
        restService
                .when(() -> RestService.getSchema(any(), eq("db1"), eq("t"), any()))
                .thenReturn(dorisSchema);
        DorisSystemService systemService = mock(DorisSystemService.class);
        when(systemService.tableExists("db1", "t")).thenReturn(true);
        Schema schema =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("name", Schema.STRING_SCHEMA)
                        .build();
        Struct value = new Struct(schema).put("id", 1).put("name", "x");
        StreamLoadWriter writer = newWriter(config, mock(ConnectionProvider.class), systemService);
        RecordingHttpClient client = new RecordingHttpClient();
        client.addResponse(200, "{\"code\":0}");

        try (MockedStatic<DorisHttpClientFactory> factory =
                mockStatic(DorisHttpClientFactory.class)) {
            factory.when(() -> DorisHttpClientFactory.create(any())).thenReturn(client);
            writer.insert(TestRecordBuffer.newSinkRecord("a", value, 1, schema));
        }

        verify(systemService).isColumnExist("db1", "t", "name");
        Assert.assertEquals(
                "http://fe:8030/api/query/default_cluster/db1", client.getLastRequestUri());
    }

    private static StreamLoadWriter newWriter(
            Map<String, String> config,
            ConnectionProvider provider,
            DorisSystemService systemService) {
        return new StreamLoadWriter(
                "db1.t",
                "a",
                0,
                new DorisOptions(config),
                provider,
                systemService,
                mock(DorisConnectMonitor.class));
    }
}

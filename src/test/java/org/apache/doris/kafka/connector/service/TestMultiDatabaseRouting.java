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
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Field;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import org.apache.doris.kafka.connector.cfg.DorisOptions;
import org.apache.doris.kafka.connector.cfg.DorisSinkConnectorConfig;
import org.apache.doris.kafka.connector.connection.ConnectionProvider;
import org.apache.doris.kafka.connector.converter.RecordService;
import org.apache.doris.kafka.connector.converter.schema.SchemaChangeManager;
import org.apache.doris.kafka.connector.metrics.DorisConnectMonitor;
import org.apache.doris.kafka.connector.testutil.RecordingHttpClient;
import org.apache.doris.kafka.connector.utils.BackendUtils;
import org.apache.doris.kafka.connector.utils.ConfigCheckUtils;
import org.apache.doris.kafka.connector.writer.DorisWriter;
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
import org.mockito.MockedStatic;

/** Without doris.database, each writer uses the database from its doris.topic2table.map entry. */
public class TestMultiDatabaseRouting {
    private static final String LOAD_RESULT =
            "{\"TxnId\":1,\"Status\":\"Success\",\"Message\":\"OK\",\"TwoPhaseCommit\":\"true\"}";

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

    private static Map<String, String> config(String database) {
        Map<String, String> config = new HashMap<>();
        config.put(DorisSinkConnectorConfig.NAME, "multi-database-test");
        config.put(DorisSinkConnectorConfig.DORIS_URLS, "fe");
        config.put(DorisSinkConnectorConfig.DORIS_QUERY_PORT, "9030");
        config.put(DorisSinkConnectorConfig.DORIS_HTTP_PORT, "8030");
        config.put(DorisSinkConnectorConfig.DORIS_USER, "root");
        config.put(DorisSinkConnectorConfig.DORIS_PASSWORD, "");
        config.put(DorisSinkConnectorConfig.TOPICS_TABLES_MAP, "a:db1.t,b:db2.t");
        config.put(DorisSinkConnectorConfig.CONVERTER_MODE, "debezium_ingestion");
        config.put(DorisSinkConnectorConfig.DEBEZIUM_SCHEMA_EVOLUTION, "basic");
        config.put(ConfigCheckUtils.TASK_ID, "0");
        if (database != null) {
            config.put(DorisSinkConnectorConfig.DORIS_DATABASE, database);
        }
        DorisSinkConnectorConfig.setDefaultValues(config);
        config.put(DorisSinkConnectorConfig.JMX_OPT, "false");
        config.put(DorisSinkConnectorConfig.ENABLE_COMBINE_FLUSH, "false");
        return config;
    }

    private static RecordingHttpClient injectClient(DorisWriter writer) throws Exception {
        Field loadField = writer.getClass().getDeclaredField("dorisStreamLoad");
        loadField.setAccessible(true);
        Object streamLoad = loadField.get(writer);
        RecordingHttpClient client = new RecordingHttpClient();
        client.addResponse(200, LOAD_RESULT);
        Field clientField = streamLoad.getClass().getDeclaredField("httpClient");
        clientField.setAccessible(true);
        clientField.set(streamLoad, client);
        return client;
    }

    @Test
    public void oneTaskLoadsEachTopicIntoItsDatabase() throws Exception {
        TopicPartition topicA = new TopicPartition("a", 0);
        TopicPartition topicB = new TopicPartition("b", 0);
        SinkTaskContext context = mock(SinkTaskContext.class);
        when(context.assignment()).thenReturn(new HashSet<>(Arrays.asList(topicA, topicB)));

        for (String database : new String[] {null, ""}) {
            for (boolean combineFlush : new boolean[] {false, true}) {
                Map<String, String> config = config(database);
                config.put(DorisSinkConnectorConfig.CONVERTER_MODE, "normal");
                config.put(DorisSinkConnectorConfig.BUFFER_COUNT_RECORDS, "1");
                DorisDefaultSinkService service =
                        combineFlush
                                ? new DorisCombinedSinkService(config, context)
                                : new DorisDefaultSinkService(config, context);
                service.startTask(topicA);
                service.startTask(topicB);
                Map<String, RecordingHttpClient> clients = new HashMap<>();
                for (Map.Entry<DorisDefaultSinkService.WriterKey, DorisWriter> entry :
                        service.writer.entrySet()) {
                    clients.put(
                            entry.getKey().isFor("a", combineFlush ? -1 : 0) ? "a" : "b",
                            injectClient(entry.getValue()));
                }

                service.insert(
                        Arrays.asList(
                                TestRecordBuffer.newSinkRecord(
                                        "a", "{\"id\":1}", 1, Schema.STRING_SCHEMA),
                                TestRecordBuffer.newSinkRecord(
                                        "b", "{\"id\":2}", 1, Schema.STRING_SCHEMA)));
                if (combineFlush) {
                    // waits for the asynchronous loads
                    service.commit(Collections.emptyMap());
                }

                String mode = "database=" + database + ", combineFlush=" + combineFlush;
                Assert.assertEquals(
                        mode,
                        "http://be:8040/api/db1/t/_stream_load",
                        clients.get("a").getLastRequestUri());
                Assert.assertEquals(
                        mode,
                        "http://be:8040/api/db2/t/_stream_load",
                        clients.get("b").getLastRequestUri());
                service.close();
            }
        }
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
        StreamLoadWriter writer =
                new StreamLoadWriter(
                        "db1.t",
                        "a",
                        0,
                        new DorisOptions(config(null)),
                        provider,
                        mock(DorisSystemService.class),
                        mock(DorisConnectMonitor.class));

        writer.fetchOffset();

        verify(connection).prepareStatement(contains("SHOW TRANSACTION FROM db1 WHERE"));
        writer.close();
    }

    @Test
    public void schemaEvolutionUsesDatabaseFromTopicMap() throws Exception {
        String dorisSchema =
                "{\"keysType\":\"DUP_KEYS\",\"properties\":[{\"name\":\"id\",\"type\":\"INT\"}],\"status\":200}";
        restService
                .when(() -> RestService.getSchema(any(), eq("db1"), eq("t"), any()))
                .thenReturn(
                        new ObjectMapper()
                                .readValue(
                                        dorisSchema,
                                        org.apache.doris.kafka.connector.model.doris.Schema.class));
        DorisSystemService systemService = mock(DorisSystemService.class);
        when(systemService.tableExists("db1", "t")).thenReturn(true);
        SchemaChangeManager schemaChangeManager = mock(SchemaChangeManager.class);
        RecordService recordService =
                new RecordService(new DorisOptions(config(null)), systemService);
        recordService.setSchemaChangeManager(schemaChangeManager);

        Schema row =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("name", Schema.OPTIONAL_STRING_SCHEMA)
                        .optional()
                        .build();
        Schema envelope =
                SchemaBuilder.struct()
                        .name("a.Envelope")
                        .field("before", row)
                        .field("after", row)
                        .field("op", Schema.STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(envelope)
                        .put("after", new Struct(row).put("id", 1).put("name", "x"))
                        .put("op", "c");

        recordService.processStructRecord(TestRecordBuffer.newSinkRecord("a", value, 1, envelope));

        verify(schemaChangeManager).addColumnDDL(eq("db1"), eq("t"), any());
    }

    @Test
    public void configuredDatabaseIsUnchanged() {
        DorisOptions options = new DorisOptions(config("db"));
        Assert.assertEquals("db", options.resolveDatabase("t"));
        Assert.assertEquals("t", options.resolveTable("t"));
    }
}

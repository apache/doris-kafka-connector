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

package org.apache.doris.kafka.connector.writer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.commons.lang3.StringUtils;
import org.apache.doris.kafka.connector.cfg.DorisOptions;
import org.apache.doris.kafka.connector.connection.ConnectionProvider;
import org.apache.doris.kafka.connector.converter.RecordService;
import org.apache.doris.kafka.connector.exception.ArgumentsException;
import org.apache.doris.kafka.connector.metrics.DorisConnectMonitor;
import org.apache.doris.kafka.connector.service.DorisSystemService;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public abstract class DorisWriter {
    private static final Logger LOG = LoggerFactory.getLogger(DorisWriter.class);
    protected static final ObjectMapper objectMapper = new ObjectMapper();
    protected String tableName;
    protected String dbName;
    protected final String tableIdentifier;
    protected List<String> fileNames;
    protected RecordBuffer buffer;
    protected final AtomicLong committedOffset; // loaded offset + 1
    protected final AtomicLong flushedOffset; // flushed offset
    protected final AtomicLong processedOffset; // processed offset
    protected final AtomicLong skipMinOffset; // skipMinOffset offset
    protected final AtomicLong skipMaxOffset; // skipMaxOffset offset
    protected long previousFlushTimeStamp;

    // make the initialization lazy
    private boolean hasInitialized = false;
    protected final AtomicLong offsetPersistedInDoris = new AtomicLong(-1);
    protected final ConnectionProvider connectionProvider;
    protected final DorisOptions dorisOptions;
    protected final String topic;
    protected final int partition;
    protected RecordService recordService;
    protected int taskId;
    protected final DorisConnectMonitor connectMonitor;

    public DorisWriter(
            String tableName,
            String topic,
            int partition,
            DorisOptions dorisOptions,
            ConnectionProvider connectionProvider,
            DorisSystemService dorisSystemService,
            DorisConnectMonitor connectMonitor) {
        this.topic = topic;
        this.partition = partition;
        this.tableName = tableName;
        if (StringUtils.isNotEmpty(dorisOptions.getDatabase())) {
            this.dbName = dorisOptions.getDatabase();
        } else if (tableName.contains(".")) {
            String[] dbTbl = tableName.split("\\.");
            this.dbName = dbTbl[0];
            this.tableName = dbTbl[1];
        } else {
            LOG.error("Error params database {}, table {}, topic {}", dbName, tableName, topic);
            throw new ArgumentsException("Failed to get database and table names");
        }

        this.tableIdentifier = dbName + "." + this.tableName;
        this.fileNames = new ArrayList<>();
        this.buffer = new RecordBuffer();
        this.processedOffset = new AtomicLong(-1);
        this.flushedOffset = new AtomicLong(-1);
        this.committedOffset = new AtomicLong(0);
        this.skipMinOffset = new AtomicLong(-1);
        this.skipMaxOffset = new AtomicLong(-1);
        this.previousFlushTimeStamp = System.currentTimeMillis();

        this.dorisOptions = dorisOptions;
        this.connectionProvider = connectionProvider;
        this.recordService =
                new RecordService(dorisOptions, dorisSystemService, dbName, this.tableName);
        this.connectMonitor = connectMonitor;
    }

    /** read offset from doris */
    public abstract void fetchOffset();

    public void insert(final SinkRecord record) {}

    protected void initRecord(final SinkRecord record) {
        // init offset
        if (!hasInitialized
                && DeliveryGuarantee.EXACTLY_ONCE.equals(dorisOptions.getDeliveryGuarantee())) {
            // This will only be called once at the beginning when an offset arrives for first time
            // after connector starts/rebalance
            LOG.info(
                    "read topic {} partition {} offset from doris",
                    record.topic(),
                    record.kafkaPartition());
            fetchOffset();
            this.hasInitialized = true;
        }
    }

    protected void insertRecord(final SinkRecord record) {
        // discard the record if the record offset is smaller or equal to server side offset.
        // a record at or below the buffer's last offset is already buffered (a failed flush
        // keeps its records in the buffer; Kafka Connect redelivers the failed put() batch),
        // so it must not be buffered a second time.
        if (record.kafkaOffset() > this.offsetPersistedInDoris.get()
                && record.kafkaOffset() > processedOffset.get()
                && (buffer.isEmpty() || record.kafkaOffset() > buffer.getLastOffset())) {

            if (skipMinOffset.get() != -1 || skipMaxOffset.get() != -1) {
                LOG.info(
                        "Skip partition {} offset {} to {}, cause these are smaller than processedOffset, offsetPersistedInDoris={}, processedOffset={}",
                        partition,
                        skipMinOffset.get(),
                        skipMaxOffset.get(),
                        offsetPersistedInDoris.get(),
                        processedOffset.get());
                skipMinOffset.set(-1);
                skipMaxOffset.set(-1);
            }

            SinkRecord dorisRecord = record;

            putBuffer(dorisRecord);
            if (buffer.getBufferSizeBytes() >= dorisOptions.getFileSize()
                    || (dorisOptions.getRecordNum() != 0
                            && buffer.getNumOfRecords() >= dorisOptions.getRecordNum())) {
                LOG.info(
                        "trigger flush by buffer size or count, partition: {}, buffer size: {}, num of records: {}",
                        partition,
                        buffer.getBufferSizeBytes(),
                        buffer.getNumOfRecords());
                // flush before replacing the buffer: if the flush fails and throws, the
                // records stay buffered and remain visible to the offset watermark, so they
                // cannot be acknowledged without being durably persisted
                flush(buffer);
                processedOffset.set(dorisRecord.kafkaOffset());
                this.buffer = new RecordBuffer();
            }
        } else {
            if (skipMinOffset.get() == -1) {
                skipMinOffset.set(record.kafkaOffset());
                skipMaxOffset.set(record.kafkaOffset());
            } else {
                skipMaxOffset.set(record.kafkaOffset());
            }
        }
    }

    protected void updateFlushedMetrics(final RecordBuffer buffer) {
        // compute metrics which will be exported to JMX for now.
        connectMonitor.updateBufferMetrics(buffer.getBufferSizeBytes(), buffer.getNumOfRecords());
        this.previousFlushTimeStamp = System.currentTimeMillis();
        // This is safe and atomic
        flushedOffset.updateAndGet((value) -> Math.max(buffer.getLastOffset() + 1, value));
        connectMonitor.resetMemoryUsage();
        connectMonitor.addAndGetLoadCount();
    }

    protected void putBuffer(SinkRecord record) {
        String processedRecord = recordService.getProcessedRecord(record);
        if (buffer.getBufferSizeBytes() == 0L) {
            buffer.setFirstOffset(record.kafkaOffset());
        }
        buffer.insert(processedRecord);
        buffer.setLastOffset(record.kafkaOffset());
        connectMonitor.addAndGetBuffMemoryUsage(
                processedRecord.getBytes(StandardCharsets.UTF_8).length);
    }

    public boolean shouldFlush() {
        return (System.currentTimeMillis() - this.previousFlushTimeStamp)
                >= (dorisOptions.getFlushTime() * 1000);
    }

    // for combine flush
    public void commitFlush() {
        flushBuffer();
    }

    public void flushBuffer() {
        if (buffer.isEmpty()) {
            return;
        }
        // flush before replacing the buffer: on failure the records stay buffered and the
        // offset watermark cannot pass them
        flush(buffer);
        this.buffer = new RecordBuffer();
    }

    public abstract void commit(int partition);

    public abstract long getOffset();

    public void close() {}

    protected void flush(final RecordBuffer buff) {
        if (buff == null || buff.isEmpty()) {
            return;
        }
        connectMonitor.addAndGetTotalSizeOfData(buff.getBufferSizeBytes());
        connectMonitor.addAndGetTotalNumberOfRecord(buff.getNumOfRecords());
    }

    @VisibleForTesting
    protected Long getOffsetPersistedInDoris() {
        return this.offsetPersistedInDoris.get();
    }

    protected RecordBuffer getBuffer() {
        return this.buffer;
    }

    /**
     * Whether this writer still holds records that have not been flushed to Doris yet.
     *
     * @return true if there are buffered records
     */
    public boolean hasBufferedRecords() {
        return this.buffer != null && !this.buffer.isEmpty();
    }

    /**
     * The first (smallest) Kafka offset currently buffered in this writer, i.e. the earliest offset
     * not yet flushed to Doris. Offsets at or above it must not be reported as committed.
     *
     * @return the first buffered offset, or -1 if nothing is buffered
     */
    public long getFirstBufferedOffset() {
        if (hasBufferedRecords()) {
            return this.buffer.getFirstOffset();
        }
        return -1L;
    }
}

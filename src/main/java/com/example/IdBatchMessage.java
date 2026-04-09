package com.example;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

public class IdBatchMessage {
    @JsonProperty("batch_id")
    private String batchId;

    @JsonProperty("timestamp")
    private long timestamp;

    @JsonProperty("ids")
    private List<String> ids;

    @JsonProperty("count")
    private int count;

    public IdBatchMessage() {}

    public IdBatchMessage(String batchId, List<String> ids) {
        this.batchId = batchId;
        this.timestamp = System.currentTimeMillis();
        this.ids = ids;
        this.count = ids.size();
    }

    public String getBatchId() { return batchId; }
    public void setBatchId(String batchId) { this.batchId = batchId; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public List<String> getIds() { return ids; }
    public void setIds(List<String> ids) { this.ids = ids; }

    public int getCount() { return count; }
    public void setCount(int count) { this.count = count; }
}
package com.cmp.tool.dto;

import java.io.Serializable;
import java.util.List;
import java.util.Map;

public class TaskConfig implements Serializable {
    private String taskNo;
    private String modelName;
    private String bizDate;
    private Map<String, SourceConfig> sources;
    private List<FieldMapping> compareFields;
    private String outputSummaryPath;
    private String outputDetailPath;
    private String outputStatsPath;
    private String outputDuplicateKeyPath;

    public String getTaskNo() { return taskNo; }
    public void setTaskNo(String taskNo) { this.taskNo = taskNo; }

    public String getModelName() { return modelName; }
    public void setModelName(String modelName) { this.modelName = modelName; }

    public String getBizDate() { return bizDate; }
    public void setBizDate(String bizDate) { this.bizDate = bizDate; }

    public Map<String, SourceConfig> getSources() { return sources; }
    public void setSources(Map<String, SourceConfig> sources) { this.sources = sources; }

    public List<FieldMapping> getCompareFields() { return compareFields; }
    public void setCompareFields(List<FieldMapping> compareFields) { this.compareFields = compareFields; }

    public String getOutputSummaryPath() { return outputSummaryPath; }
    public void setOutputSummaryPath(String outputSummaryPath) { this.outputSummaryPath = outputSummaryPath; }

    public String getOutputDetailPath() { return outputDetailPath; }
    public void setOutputDetailPath(String outputDetailPath) { this.outputDetailPath = outputDetailPath; }

    public String getOutputStatsPath() { return outputStatsPath; }
    public void setOutputStatsPath(String outputStatsPath) { this.outputStatsPath = outputStatsPath; }

    public String getOutputDuplicateKeyPath() { return outputDuplicateKeyPath; }
    public void setOutputDuplicateKeyPath(String outputDuplicateKeyPath) { this.outputDuplicateKeyPath = outputDuplicateKeyPath; }
}

package com.cmp.tool.dto;

import java.io.Serializable;
import java.util.List;

public class SourceConfig implements Serializable {
    private String path;
    private List<String> keyFields;

    public String getPath() { return path; }
    public void setPath(String path) { this.path = path; }

    public List<String> getKeyFields() { return keyFields; }
    public void setKeyFields(List<String> keyFields) { this.keyFields = keyFields; }
}

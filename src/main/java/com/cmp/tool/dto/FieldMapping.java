package com.cmp.tool.dto;

import java.io.Serializable;

public class FieldMapping implements Serializable {
    private String stdField;
    private String displayName;
    private String baseField;
    private String rpField;
    private String cmdbField;

    public String getStdField() { return stdField; }
    public void setStdField(String stdField) { this.stdField = stdField; }

    public String getDisplayName() { return displayName; }
    public void setDisplayName(String displayName) { this.displayName = displayName; }

    public String getBaseField() { return baseField; }
    public void setBaseField(String baseField) { this.baseField = baseField; }

    public String getRpField() { return rpField; }
    public void setRpField(String rpField) { this.rpField = rpField; }

    public String getCmdbField() { return cmdbField; }
    public void setCmdbField(String cmdbField) { this.cmdbField = cmdbField; }
}

package com.cmp.tool.dto;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class CompareOutput {
    private Dataset<Row> summaryDf;
    private Dataset<Row> detailDf;
    private Dataset<Row> statsDf;

    public Dataset<Row> getSummaryDf() { return summaryDf; }
    public void setSummaryDf(Dataset<Row> summaryDf) { this.summaryDf = summaryDf; }

    public Dataset<Row> getDetailDf() { return detailDf; }
    public void setDetailDf(Dataset<Row> detailDf) { this.detailDf = detailDf; }

    public Dataset<Row> getStatsDf() { return statsDf; }
    public void setStatsDf(Dataset<Row> statsDf) { this.statsDf = statsDf; }
}
